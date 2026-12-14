//! Crawl backend trait, options, and Parquet dataset runner.

use std::fmt;
use std::net::ToSocketAddrs;
use std::path::Path;
use std::time::Duration;

use crate::store::dataset::{
    ColType, Column, Dataset, DatasetSummary, DatasetWriter, HostProgress, Schema, Value,
    WriterOptions,
};
use crate::store::html::HtmlStore;
use crate::store::StoreError;

/// Default maximum number of pages fetched per host.
pub const DEFAULT_MAX_PAGES: usize = 5;

/// Default per-site crawl timeout in seconds.
pub const DEFAULT_TIMEOUT_SECS: u64 = 20;

/// Options controlling a single-site crawl.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CrawlOptions {
    /// Maximum number of pages to fetch per host.
    pub max_pages: usize,
    /// Per-site timeout in seconds.
    pub timeout_secs: u64,
}

impl Default for CrawlOptions {
    fn default() -> Self {
        Self {
            max_pages: DEFAULT_MAX_PAGES,
            timeout_secs: DEFAULT_TIMEOUT_SECS,
        }
    }
}

impl CrawlOptions {
    /// Create crawl options with the given page limit and timeout.
    pub fn new(max_pages: usize, timeout_secs: u64) -> Self {
        Self {
            max_pages,
            timeout_secs,
        }
    }

    /// Return whether robots.txt rules are respected (always true).
    pub fn respects_robots(&self) -> bool {
        true
    }
}

/// Single page captured during a site crawl.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedPage {
    /// URL that was fetched.
    pub url: String,
    /// HTTP status code returned, if any.
    pub http_status: Option<u16>,
    /// Raw HTML response bytes, if any.
    pub html: Option<Vec<u8>>,
    /// Page kind, such as `homepage` or `key_page`.
    pub kind: String,
}

/// Result of crawling a single host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SiteCapture {
    /// Host name that was crawled.
    pub host: String,
    /// Site outcome status: `ok`, `blocked`, `unreachable`, or `error`.
    pub status: String,
    /// Pages captured for this host.
    pub pages: Vec<CapturedPage>,
}

/// Errors returned by crawl backends and dataset collection.
#[derive(Debug)]
pub enum CrawlError {
    /// Crawl backend is not compiled or wired in this build.
    NotAvailable(String),
    /// Filesystem or network I/O error.
    Io(std::io::Error),
    /// Dataset or HTML store error.
    Store(StoreError),
    /// Invalid input or incomplete prerequisite dataset.
    Input(String),
    /// Transient local or resolver failure; caller should back off and retry (2026-12 studies).
    Transient(String),
}

impl fmt::Display for CrawlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CrawlError::NotAvailable(msg) => write!(f, "crawl not available: {msg}"),
            CrawlError::Io(e) => write!(f, "io error: {e}"),
            CrawlError::Store(e) => write!(f, "store error: {e}"),
            CrawlError::Input(msg) => write!(f, "input error: {msg}"),
            CrawlError::Transient(msg) => write!(f, "transient crawl error: {msg}"),
        }
    }
}

impl std::error::Error for CrawlError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CrawlError::Io(e) => Some(e),
            CrawlError::Store(e) => Some(e),
            CrawlError::NotAvailable(_) | CrawlError::Input(_) | CrawlError::Transient(_) => None,
        }
    }
}

impl From<std::io::Error> for CrawlError {
    fn from(err: std::io::Error) -> Self {
        CrawlError::Io(err)
    }
}

impl From<StoreError> for CrawlError {
    fn from(err: StoreError) -> Self {
        CrawlError::Store(err)
    }
}

/// Synchronous single-site crawl backend.
pub trait CrawlBackend: Send + Sync {
    /// Fetch pages for `host` using `opts`.
    fn fetch_site(&self, host: &str, opts: &CrawlOptions) -> Result<SiteCapture, CrawlError>;
}

/// Placeholder crawl backend used when ShoutingToad is not wired.
#[derive(Debug, Clone, Copy, Default)]
pub struct NullBackend;

impl CrawlBackend for NullBackend {
    fn fetch_site(&self, _host: &str, _opts: &CrawlOptions) -> Result<SiteCapture, CrawlError> {
        Err(CrawlError::NotAvailable(
            "build with --features shouting-toad".to_string(),
        ))
    }
}

/// Return the Parquet schema for the `crawl` dataset.
pub fn crawl_dataset_schema() -> Schema {
    Schema {
        columns: vec![
            col("host", ColType::Str, false),
            col("url", ColType::Str, false),
            col("kind", ColType::Str, false),
            col("http_status", ColType::Int, true),
            col("html_hash", ColType::Str, true),
            col("status", ColType::Str, false),
            col("checked_at", ColType::Int, false),
        ],
    }
}

/// Stream hosts from `frame_dir`, crawl each site sequentially in input order, and write `out_dir`.
///
/// Writes a variable number of rows per host, records completed input host counts in
/// `progress.json` after closing parts, and skips completed hosts on resume. Non-`NotAvailable`
/// backend errors write an `"error"` placeholder row and continue; `NotAvailable` aborts immediately.
pub fn run_crawl<B: CrawlBackend>(
    b: &B,
    frame_dir: &Path,
    out_dir: &Path,
    html_store_root: &Path,
    opts: &CrawlOptions,
    now: i64,
) -> Result<DatasetSummary, CrawlError> {
    run_crawl_with_writer_opts(
        b,
        frame_dir,
        out_dir,
        html_store_root,
        opts,
        now,
        WriterOptions::default(),
    )
}

const TRANSIENT_RETRY_DELAYS: [Duration; 5] = [
    Duration::from_secs(60),
    Duration::from_secs(120),
    Duration::from_secs(300),
    Duration::from_secs(600),
    Duration::from_secs(600),
];

fn default_canary_resolves() -> bool {
    "example.com:443"
        .to_socket_addrs()
        .is_ok_and(|mut it| it.next().is_some())
}

fn fetch_with_transient_retries<B: CrawlBackend>(
    b: &B,
    host: &str,
    opts: &CrawlOptions,
    delays: &[Duration],
    canary_wait: Duration,
    canary_ok: &mut impl FnMut() -> bool,
) -> Result<SiteCapture, CrawlError> {
    let mut attempt = 0usize;
    // Retries with the line up the whole time: past two, the fault is the site's own
    // (its name servers time out), so stop instead of spending half an hour on it.
    let mut line_up_streak = 0usize;
    loop {
        match b.fetch_site(host, opts) {
            Err(CrawlError::Transient(msg)) if attempt < delays.len() && line_up_streak < 2 => {
                let delay = delays[attempt];
                attempt += 1;
                eprintln!(
                    "crawl: transient error for {host} ({msg}), retry {attempt}/{} in {:?}",
                    delays.len(),
                    delay
                );
                if !delay.is_zero() {
                    std::thread::sleep(delay);
                }
                let mut waited = false;
                while !canary_ok() {
                    waited = true;
                    eprintln!(
                        "crawl: canary example.com did not resolve, waiting {:?}",
                        canary_wait
                    );
                    if !canary_wait.is_zero() {
                        std::thread::sleep(canary_wait);
                    }
                }
                line_up_streak = if waited { 0 } else { line_up_streak + 1 };
            }
            other => return other,
        }
    }
}

fn run_crawl_with_writer_opts<B: CrawlBackend>(
    b: &B,
    frame_dir: &Path,
    out_dir: &Path,
    html_store_root: &Path,
    opts: &CrawlOptions,
    now: i64,
    writer_opts: WriterOptions,
) -> Result<DatasetSummary, CrawlError> {
    run_crawl_with_retry_opts(
        b,
        frame_dir,
        out_dir,
        html_store_root,
        opts,
        now,
        writer_opts,
        &TRANSIENT_RETRY_DELAYS,
        Duration::from_secs(60),
        default_canary_resolves,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_crawl_with_retry_opts<B: CrawlBackend>(
    b: &B,
    frame_dir: &Path,
    out_dir: &Path,
    html_store_root: &Path,
    opts: &CrawlOptions,
    now: i64,
    writer_opts: WriterOptions,
    retry_delays: &[Duration],
    canary_wait: Duration,
    mut canary_ok: impl FnMut() -> bool,
) -> Result<DatasetSummary, CrawlError> {
    if out_dir.join("DONE").is_file() {
        let existing = Dataset::open(out_dir)?;
        if let Some(summary) = existing.summary()? {
            return Ok(summary);
        }
    }

    let frame_ds = Dataset::open(frame_dir)?;
    if !frame_ds.is_done() {
        return Err(CrawlError::Input(format!(
            "frame dataset at {} is not DONE",
            frame_dir.display()
        )));
    }

    let host_idx = frame_ds
        .schema()
        .columns
        .iter()
        .position(|c| c.name == "host")
        .ok_or_else(|| CrawlError::Input("frame dataset missing host column".to_string()))?;

    let html_store = HtmlStore::new(html_store_root);
    let mut writer = DatasetWriter::create(out_dir, crawl_dataset_schema(), writer_opts)?;
    let (mut progress, hosts_done) = HostProgress::load(out_dir, &writer)?;

    for (idx, row_res) in frame_ds.rows()?.enumerate() {
        let row = row_res?;
        let host_num = idx as u64;
        if host_num < hosts_done {
            continue;
        }
        let host = match row.get(host_idx) {
            Some(Value::Str(h)) => h.clone(),
            _ => {
                return Err(CrawlError::Input(
                    "frame dataset host column must be non-null string".to_string(),
                ));
            }
        };

        match fetch_with_transient_retries(
            b,
            &host,
            opts,
            retry_delays,
            canary_wait,
            &mut canary_ok,
        ) {
            Ok(capture) => {
                if capture.pages.is_empty() {
                    progress.before_host(&mut writer, host_num, 1)?;
                    append_placeholder_row(&mut writer, capture.host, capture.status, now)?;
                    progress.after_host(&mut writer, host_num, 1)?;
                    continue;
                }

                let page_count = capture.pages.len();
                progress.before_host(&mut writer, host_num, page_count)?;
                let site_host = capture.host;
                let site_status = capture.status;
                for page in capture.pages {
                    let html_hash = match page.html {
                        Some(bytes) => Value::Str(html_store.put(&bytes)?),
                        None => Value::Null,
                    };
                    let http_status = match page.http_status {
                        Some(code) => Value::Int(i64::from(code)),
                        None => Value::Null,
                    };
                    writer.append(vec![
                        Value::Str(site_host.clone()),
                        Value::Str(page.url),
                        Value::Str(page.kind),
                        http_status,
                        html_hash,
                        Value::Str(site_status.clone()),
                        Value::Int(now),
                    ])?;
                }
                progress.after_host(&mut writer, host_num, page_count)?;
            }
            Err(err @ CrawlError::NotAvailable(_)) => return Err(err),
            Err(CrawlError::Transient(_)) => {
                progress.before_host(&mut writer, host_num, 1)?;
                append_placeholder_row(&mut writer, host, "temp_fail".to_string(), now)?;
                progress.after_host(&mut writer, host_num, 1)?;
            }
            Err(_) => {
                progress.before_host(&mut writer, host_num, 1)?;
                append_placeholder_row(&mut writer, host, "error".to_string(), now)?;
                progress.after_host(&mut writer, host_num, 1)?;
            }
        }
    }

    let summary = writer.finish()?;
    progress.clear();
    Ok(summary)
}

fn append_placeholder_row(
    writer: &mut DatasetWriter,
    host: String,
    status: String,
    now: i64,
) -> Result<(), CrawlError> {
    writer.append(vec![
        Value::Str(host),
        Value::Str(String::new()),
        Value::Str("none".to_string()),
        Value::Null,
        Value::Null,
        Value::Str(status),
        Value::Int(now),
    ])?;
    Ok(())
}

fn col(name: &str, ty: ColType, nullable: bool) -> Column {
    Column {
        name: name.to_string(),
        ty,
        nullable,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tempfile::tempdir;

    use crate::frame::{write_frame, FrameEntry};
    use crate::store::dataset::{Dataset, DatasetWriter, Value, WriterOptions};

    use super::*;

    struct FakeBackend {
        sites: HashMap<String, SiteCapture>,
        calls: AtomicUsize,
    }

    impl FakeBackend {
        fn new(sites: HashMap<String, SiteCapture>) -> Self {
            Self {
                sites,
                calls: AtomicUsize::new(0),
            }
        }

        fn call_count(&self) -> usize {
            self.calls.load(Ordering::Relaxed)
        }
    }

    impl CrawlBackend for FakeBackend {
        fn fetch_site(&self, host: &str, _opts: &CrawlOptions) -> Result<SiteCapture, CrawlError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(self
                .sites
                .get(host)
                .cloned()
                .unwrap_or_else(|| SiteCapture {
                    host: host.to_string(),
                    status: "unreachable".to_string(),
                    pages: Vec::new(),
                }))
        }
    }

    fn make_frame(dir: &Path, hosts: &[&str]) {
        let entries = hosts
            .iter()
            .map(|h| {
                Ok(FrameEntry {
                    host: (*h).to_string(),
                    label: None,
                })
            })
            .collect::<Vec<_>>();
        write_frame(entries.into_iter(), dir, "test").unwrap();
    }

    #[test]
    fn crawl_options_always_respect_robots() {
        let default_opts = CrawlOptions::default();
        assert_eq!(default_opts.max_pages, 5);
        assert_eq!(default_opts.timeout_secs, 20);
        assert!(default_opts.respects_robots());

        let custom_opts = CrawlOptions::new(12, 45);
        assert_eq!(custom_opts.max_pages, 12);
        assert_eq!(custom_opts.timeout_secs, 45);
        assert!(custom_opts.respects_robots());
    }

    #[test]
    fn null_backend_returns_not_available() {
        let err = NullBackend
            .fetch_site("example.com", &CrawlOptions::default())
            .unwrap_err();
        assert!(matches!(err, CrawlError::NotAvailable(msg) if msg.contains("shouting-toad")));
    }

    #[test]
    fn run_crawl_writes_rows_dedups_html_and_skips_done() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let out_dir = dir.path().join("crawl");
        let html_root = dir.path().join("html");

        make_frame(&frame_dir, &["a.example", "b.example", "c.example"]);

        let shared_html = b"<html><body>shared</body></html>".to_vec();
        let mut sites = HashMap::new();
        sites.insert(
            "a.example".to_string(),
            SiteCapture {
                host: "a.example".to_string(),
                status: "ok".to_string(),
                pages: vec![
                    CapturedPage {
                        url: "https://a.example/".to_string(),
                        http_status: Some(200),
                        html: Some(shared_html.clone()),
                        kind: "homepage".to_string(),
                    },
                    CapturedPage {
                        url: "https://a.example/about".to_string(),
                        http_status: Some(200),
                        html: Some(shared_html.clone()),
                        kind: "key_page".to_string(),
                    },
                ],
            },
        );
        sites.insert(
            "b.example".to_string(),
            SiteCapture {
                host: "b.example".to_string(),
                status: "blocked".to_string(),
                pages: Vec::new(),
            },
        );
        sites.insert(
            "c.example".to_string(),
            SiteCapture {
                host: "c.example".to_string(),
                status: "error".to_string(),
                pages: vec![CapturedPage {
                    url: "https://c.example/".to_string(),
                    http_status: Some(503),
                    html: None,
                    kind: "homepage".to_string(),
                }],
            },
        );

        let backend = FakeBackend::new(sites);
        let opts = CrawlOptions::default();
        let summary = run_crawl(&backend, &frame_dir, &out_dir, &html_root, &opts, 1700).unwrap();
        assert_eq!(summary.rows, 4);
        assert_eq!(backend.call_count(), 3);
        assert!(out_dir.join("DONE").is_file());

        let ds = Dataset::open(&out_dir).unwrap();
        let rows: Vec<_> = ds.rows().unwrap().map(|r| r.unwrap()).collect();
        assert_eq!(rows.len(), 4);

        // First two rows share the same HTML blob.
        assert_eq!(rows[0][0], Value::Str("a.example".to_string()));
        assert_eq!(rows[0][1], Value::Str("https://a.example/".to_string()));
        assert_eq!(rows[0][2], Value::Str("homepage".to_string()));
        assert_eq!(rows[0][3], Value::Int(200));
        assert_eq!(rows[0][5], Value::Str("ok".to_string()));
        assert_eq!(rows[0][6], Value::Int(1700));
        assert_eq!(rows[0][4], rows[1][4]);

        let hash = match &rows[0][4] {
            Value::Str(h) => h.clone(),
            other => panic!("expected html_hash string, got {other:?}"),
        };
        let store = HtmlStore::new(&html_root);
        assert_eq!(store.get(&hash).unwrap(), shared_html);

        // Count total blob files in html_root: only 1 distinct blob stored.
        let shard_entries: Vec<_> = std::fs::read_dir(html_root.join(&hash[0..2]))
            .unwrap()
            .collect();
        assert_eq!(shard_entries.len(), 1);

        // Host with no pages gets a placeholder row.
        assert_eq!(rows[2][0], Value::Str("b.example".to_string()));
        assert_eq!(rows[2][1], Value::Str(String::new()));
        assert_eq!(rows[2][2], Value::Str("none".to_string()));
        assert_eq!(rows[2][3], Value::Null);
        assert_eq!(rows[2][4], Value::Null);
        assert_eq!(rows[2][5], Value::Str("blocked".to_string()));

        // Host with null HTML keeps null html_hash.
        assert_eq!(rows[3][0], Value::Str("c.example".to_string()));
        assert_eq!(rows[3][3], Value::Int(503));
        assert_eq!(rows[3][4], Value::Null);
        assert_eq!(rows[3][5], Value::Str("error".to_string()));

        // DONE rerun makes zero backend calls.
        let summary2 = run_crawl(&backend, &frame_dir, &out_dir, &html_root, &opts, 1800).unwrap();
        assert_eq!(summary2, summary);
        assert_eq!(backend.call_count(), 3);
    }

    #[test]
    fn run_crawl_errors_on_not_done_frame() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let out_dir = dir.path().join("crawl");
        let html_root = dir.path().join("html");

        let schema = Schema {
            columns: vec![col("host", ColType::Str, false)],
        };
        let mut writer =
            DatasetWriter::create(&frame_dir, schema, WriterOptions::default()).unwrap();
        writer
            .append(vec![Value::Str("a.example".to_string())])
            .unwrap();
        drop(writer);

        let backend = FakeBackend::new(HashMap::new());
        let err = run_crawl(
            &backend,
            &frame_dir,
            &out_dir,
            &html_root,
            &CrawlOptions::default(),
            1700,
        )
        .unwrap_err();
        assert!(matches!(err, CrawlError::Input(msg) if msg.contains("not DONE")));
    }

    struct FaultyCrawlBackend {
        sites: HashMap<String, SiteCapture>,
        errors: HashMap<String, fn() -> CrawlError>,
        crash_host: Option<String>,
        calls: AtomicUsize,
    }

    impl FaultyCrawlBackend {
        fn new(sites: HashMap<String, SiteCapture>) -> Self {
            Self {
                sites,
                errors: HashMap::new(),
                crash_host: None,
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl CrawlBackend for FaultyCrawlBackend {
        fn fetch_site(&self, host: &str, _opts: &CrawlOptions) -> Result<SiteCapture, CrawlError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.crash_host.as_deref() == Some(host) {
                panic!("simulated crawl crash on {host}");
            }
            if let Some(mk_err) = self.errors.get(host) {
                return Err(mk_err());
            }
            Ok(self
                .sites
                .get(host)
                .cloned()
                .unwrap_or_else(|| SiteCapture {
                    host: host.to_string(),
                    status: "unreachable".to_string(),
                    pages: Vec::new(),
                }))
        }
    }

    #[test]
    fn run_crawl_per_host_error_writes_placeholder_and_not_available_aborts() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let html_root = dir.path().join("html");
        make_frame(&frame_dir, &["a.example", "b.example", "c.example"]);

        let mut sites = HashMap::new();
        sites.insert(
            "a.example".to_string(),
            SiteCapture {
                host: "a.example".to_string(),
                status: "ok".to_string(),
                pages: vec![CapturedPage {
                    url: "https://a.example/".to_string(),
                    http_status: Some(200),
                    html: None,
                    kind: "homepage".to_string(),
                }],
            },
        );
        sites.insert(
            "c.example".to_string(),
            SiteCapture {
                host: "c.example".to_string(),
                status: "ok".to_string(),
                pages: vec![CapturedPage {
                    url: "https://c.example/".to_string(),
                    http_status: Some(200),
                    html: None,
                    kind: "homepage".to_string(),
                }],
            },
        );

        let mut backend = FaultyCrawlBackend::new(sites.clone());
        backend.errors.insert("b.example".to_string(), || {
            CrawlError::Io(std::io::Error::other("site error"))
        });

        let out_err_ok = dir.path().join("crawl_err_ok");
        let summary = run_crawl(
            &backend,
            &frame_dir,
            &out_err_ok,
            &html_root,
            &CrawlOptions::default(),
            1700,
        )
        .unwrap();
        assert_eq!(summary.rows, 3);
        assert_eq!(backend.calls.load(Ordering::SeqCst), 3);

        let rows: Vec<_> = Dataset::open(&out_err_ok)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows[0][0], Value::Str("a.example".to_string()));
        assert_eq!(rows[0][5], Value::Str("ok".to_string()));
        assert_eq!(rows[1][0], Value::Str("b.example".to_string()));
        assert_eq!(rows[1][1], Value::Str(String::new()));
        assert_eq!(rows[1][2], Value::Str("none".to_string()));
        assert_eq!(rows[1][3], Value::Null);
        assert_eq!(rows[1][4], Value::Null);
        assert_eq!(rows[1][5], Value::Str("error".to_string()));
        assert_eq!(rows[2][0], Value::Str("c.example".to_string()));
        assert_eq!(rows[2][5], Value::Str("ok".to_string()));

        // NotAvailable aborts immediately without processing c.example or marking DONE.
        let mut abort_backend = FaultyCrawlBackend::new(sites);
        abort_backend.errors.insert("b.example".to_string(), || {
            CrawlError::NotAvailable("missing".to_string())
        });
        let out_abort = dir.path().join("crawl_abort");
        let err = run_crawl(
            &abort_backend,
            &frame_dir,
            &out_abort,
            &html_root,
            &CrawlOptions::default(),
            1700,
        )
        .unwrap_err();
        assert!(matches!(err, CrawlError::NotAvailable(_)));
        assert_eq!(abort_backend.calls.load(Ordering::SeqCst), 2);
        assert!(!out_abort.join("DONE").exists());
    }

    #[test]
    fn run_crawl_resumes_after_crash_at_boundary_and_mid_part() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let html_root = dir.path().join("html");
        let expected_dir = dir.path().join("expected");
        let boundary_dir = dir.path().join("boundary");
        let mid_dir = dir.path().join("mid");

        let host_names: Vec<String> = (0..10).map(|i| format!("host-{i:02}.example")).collect();
        let host_refs: Vec<&str> = host_names.iter().map(String::as_str).collect();
        make_frame(&frame_dir, &host_refs);

        // 2 pages per host (except host-03 has 0 pages = 1 placeholder row, host-04 has 3 pages).
        let mut sites = HashMap::new();
        for (i, h) in host_names.iter().enumerate() {
            let pages = if i == 3 {
                Vec::new()
            } else {
                let n = if i == 4 { 3 } else { 2 };
                (0..n)
                    .map(|p| CapturedPage {
                        url: format!("https://{h}/p{p}"),
                        http_status: Some(200),
                        html: Some(format!("<html>{h}-{p}</html>").into_bytes()),
                        kind: if p == 0 { "homepage" } else { "key_page" }.to_string(),
                    })
                    .collect()
            };
            sites.insert(
                h.clone(),
                SiteCapture {
                    host: h.clone(),
                    status: if pages.is_empty() { "blocked" } else { "ok" }.to_string(),
                    pages,
                },
            );
        }

        let writer_opts = WriterOptions {
            batch_rows: 2,
            rows_per_file: 6,
        };
        let opts = CrawlOptions::default();

        let expected_backend = FaultyCrawlBackend::new(sites.clone());
        let expected_summary = run_crawl_with_writer_opts(
            &expected_backend,
            &frame_dir,
            &expected_dir,
            &html_root,
            &opts,
            1700,
            writer_opts,
        )
        .unwrap();
        let expected_rows: Vec<_> = Dataset::open(&expected_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();

        // Hosts 0..3 produce 2 + 2 + 2 = 6 rows, closing part 1 right before host-03.
        let mut boundary_crash = FaultyCrawlBackend::new(sites.clone());
        boundary_crash.crash_host = Some("host-03.example".to_string());
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_crawl_with_writer_opts(
                &boundary_crash,
                &frame_dir,
                &boundary_dir,
                &html_root,
                &opts,
                1700,
                writer_opts,
            )
        }));
        assert!(res.is_err());

        let resume_boundary = FaultyCrawlBackend::new(sites.clone());
        let boundary_summary = run_crawl_with_writer_opts(
            &resume_boundary,
            &frame_dir,
            &boundary_dir,
            &html_root,
            &opts,
            1700,
            writer_opts,
        )
        .unwrap();
        assert_eq!(boundary_summary, expected_summary);
        assert_eq!(resume_boundary.calls.load(Ordering::SeqCst), 7);
        let boundary_rows: Vec<_> = Dataset::open(&boundary_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(boundary_rows, expected_rows);

        // DONE rerun makes zero calls.
        let done_summary = run_crawl_with_writer_opts(
            &resume_boundary,
            &frame_dir,
            &boundary_dir,
            &html_root,
            &opts,
            1800,
            writer_opts,
        )
        .unwrap();
        assert_eq!(done_summary, expected_summary);
        assert_eq!(resume_boundary.calls.load(Ordering::SeqCst), 7);

        // Crash in the middle of part 2 (after host-03 and host-04 wrote 1 + 3 = 4 rows into part 2).
        let mut mid_crash = FaultyCrawlBackend::new(sites.clone());
        mid_crash.crash_host = Some("host-05.example".to_string());
        let res_mid = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_crawl_with_writer_opts(
                &mid_crash,
                &frame_dir,
                &mid_dir,
                &html_root,
                &opts,
                1700,
                writer_opts,
            )
        }));
        assert!(res_mid.is_err());

        let resume_mid = FaultyCrawlBackend::new(sites);
        let mid_summary = run_crawl_with_writer_opts(
            &resume_mid,
            &frame_dir,
            &mid_dir,
            &html_root,
            &opts,
            1700,
            writer_opts,
        )
        .unwrap();
        assert_eq!(mid_summary, expected_summary);
        assert_eq!(resume_mid.calls.load(Ordering::SeqCst), 7);
        let mid_rows: Vec<_> = Dataset::open(&mid_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(mid_rows, expected_rows);
    }

    struct TransientBackend {
        fail_times: usize,
        calls: AtomicUsize,
    }

    impl CrawlBackend for TransientBackend {
        fn fetch_site(&self, host: &str, _opts: &CrawlOptions) -> Result<SiteCapture, CrawlError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            if n < self.fail_times {
                Err(CrawlError::Transient("line down".to_string()))
            } else {
                Ok(SiteCapture {
                    host: host.to_string(),
                    status: "ok".to_string(),
                    pages: vec![CapturedPage {
                        url: format!("https://{host}/"),
                        http_status: Some(200),
                        html: Some(b"<html>ok</html>".to_vec()),
                        kind: "homepage".to_string(),
                    }],
                })
            }
        }
    }

    #[test]
    fn transient_then_ok_retries_and_writes_no_placeholder() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let out_dir = dir.path().join("crawl");
        let html_root = dir.path().join("html");
        write_frame(
            [Ok(FrameEntry {
                host: "flaky.example.com".to_string(),
                label: None,
            })]
            .into_iter(),
            &frame_dir,
            "test",
        )
        .unwrap();

        let backend = TransientBackend {
            fail_times: 2,
            calls: AtomicUsize::new(0),
        };
        let mut canary_checks = 0usize;
        let summary = super::run_crawl_with_retry_opts(
            &backend,
            &frame_dir,
            &out_dir,
            &html_root,
            &CrawlOptions::default(),
            100,
            WriterOptions::default(),
            &[Duration::ZERO; 5],
            Duration::ZERO,
            || {
                canary_checks += 1;
                canary_checks >= 2
            },
        )
        .unwrap();

        assert_eq!(summary.rows, 1);
        assert_eq!(backend.calls.load(Ordering::SeqCst), 3);
        let rows: Vec<_> = Dataset::open(&out_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][5], Value::Str("ok".to_string()));
    }

    #[test]
    fn always_transient_writes_temp_fail_placeholder() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let out_dir = dir.path().join("crawl");
        let html_root = dir.path().join("html");
        write_frame(
            [Ok(FrameEntry {
                host: "down.example.com".to_string(),
                label: None,
            })]
            .into_iter(),
            &frame_dir,
            "test",
        )
        .unwrap();

        let backend = TransientBackend {
            fail_times: 99,
            calls: AtomicUsize::new(0),
        };
        let summary = super::run_crawl_with_retry_opts(
            &backend,
            &frame_dir,
            &out_dir,
            &html_root,
            &CrawlOptions::default(),
            100,
            WriterOptions::default(),
            &[Duration::ZERO; 5],
            Duration::ZERO,
            || true,
        )
        .unwrap();

        assert_eq!(summary.rows, 1);
        // Line up throughout: two retries, then temp_fail.
        assert_eq!(backend.calls.load(Ordering::SeqCst), 3);
        let rows: Vec<_> = Dataset::open(&out_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][5], Value::Str("temp_fail".to_string()));
    }
}
