//! Historical archive backend trait and Parquet dataset runner.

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

/// Earliest supported archive year.
pub const MIN_HISTORY_YEAR: i32 = 1996;

/// Latest supported archive year.
pub const MAX_HISTORY_YEAR: i32 = 2100;

/// Single historical capture returned by a [`HistoryBackend`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Capture {
    /// Host name captured.
    pub host: String,
    /// Capture timestamp formatted as `YYYYMMDDhhmmss`.
    pub timestamp: String,
    /// Archived URL.
    pub url: String,
    /// Archive source, such as `wayback` or `common_crawl`.
    pub source: String,
    /// Raw HTML bytes, if available.
    pub html: Option<Vec<u8>>,
}

/// Errors returned by history backends and dataset collection.
#[derive(Debug)]
pub enum HistoryError {
    /// History backend is not compiled or wired in this build.
    NotAvailable(String),
    /// Filesystem or network I/O error.
    Io(std::io::Error),
    /// Dataset or HTML store error.
    Store(StoreError),
    /// Invalid input, year range, or incomplete prerequisite dataset.
    Input(String),
    /// Transient local or resolver failure; caller should back off and retry (2026-12 studies).
    Transient(String),
}

impl fmt::Display for HistoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HistoryError::NotAvailable(msg) => write!(f, "history not available: {msg}"),
            HistoryError::Io(e) => write!(f, "io error: {e}"),
            HistoryError::Store(e) => write!(f, "store error: {e}"),
            HistoryError::Input(msg) => write!(f, "input error: {msg}"),
            HistoryError::Transient(msg) => write!(f, "transient history error: {msg}"),
        }
    }
}

impl std::error::Error for HistoryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            HistoryError::Io(e) => Some(e),
            HistoryError::Store(e) => Some(e),
            HistoryError::NotAvailable(_) | HistoryError::Input(_) | HistoryError::Transient(_) => {
                None
            }
        }
    }
}

impl From<std::io::Error> for HistoryError {
    fn from(err: std::io::Error) -> Self {
        HistoryError::Io(err)
    }
}

impl From<StoreError> for HistoryError {
    fn from(err: StoreError) -> Self {
        HistoryError::Store(err)
    }
}

/// Backend for querying historical web archive captures.
pub trait HistoryBackend {
    /// Fetch captures for `host` between `from_year` and `to_year` inclusive.
    fn captures(
        &self,
        host: &str,
        from_year: i32,
        to_year: i32,
    ) -> Result<Vec<Capture>, HistoryError>;
}

/// Placeholder history backend used when ShoutingToad is not wired.
#[derive(Debug, Clone, Copy, Default)]
pub struct NullHistoryBackend;

impl HistoryBackend for NullHistoryBackend {
    fn captures(
        &self,
        _host: &str,
        _from_year: i32,
        _to_year: i32,
    ) -> Result<Vec<Capture>, HistoryError> {
        Err(HistoryError::NotAvailable(
            "build with --features shouting-toad".to_string(),
        ))
    }
}

/// Validate that `from_year` and `to_year` are within 1996..=2100 and ordered.
pub fn validate_year_range(from_year: i32, to_year: i32) -> Result<(), HistoryError> {
    if !(MIN_HISTORY_YEAR..=MAX_HISTORY_YEAR).contains(&from_year)
        || !(MIN_HISTORY_YEAR..=MAX_HISTORY_YEAR).contains(&to_year)
    {
        return Err(HistoryError::Input(format!(
            "years must be between {MIN_HISTORY_YEAR} and {MAX_HISTORY_YEAR}, got {from_year}..{to_year}"
        )));
    }
    if from_year > to_year {
        return Err(HistoryError::Input(format!(
            "from_year ({from_year}) must be less than or equal to to_year ({to_year})"
        )));
    }
    Ok(())
}

/// Return the Parquet schema for the `history` dataset.
pub fn history_dataset_schema() -> Schema {
    Schema {
        columns: vec![
            col("host", ColType::Str, false),
            col("timestamp", ColType::Str, false),
            col("url", ColType::Str, false),
            col("source", ColType::Str, false),
            col("html_hash", ColType::Str, true),
        ],
    }
}

/// Stream hosts from `frame_dir`, collect historical captures sequentially in input order, and write `out_dir`.
///
/// Writes a variable number of rows per host, records completed input host counts in
/// `progress.json` after closing parts, and skips completed hosts on resume. Non-`NotAvailable`
/// backend errors write an `"error"` placeholder row and continue; `NotAvailable` aborts immediately.
pub fn run_history<B: HistoryBackend>(
    b: &B,
    frame_dir: &Path,
    out_dir: &Path,
    html_store_root: &Path,
    from_year: i32,
    to_year: i32,
) -> Result<DatasetSummary, HistoryError> {
    run_history_with_writer_opts(
        b,
        frame_dir,
        out_dir,
        html_store_root,
        from_year,
        to_year,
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

fn captures_with_transient_retries<B: HistoryBackend>(
    b: &B,
    host: &str,
    from_year: i32,
    to_year: i32,
) -> Result<Vec<Capture>, HistoryError> {
    let mut attempt = 0usize;
    loop {
        match b.captures(host, from_year, to_year) {
            Err(HistoryError::Transient(msg)) if attempt < TRANSIENT_RETRY_DELAYS.len() => {
                let delay = TRANSIENT_RETRY_DELAYS[attempt];
                attempt += 1;
                eprintln!(
                    "history: transient error for {host} ({msg}), retry {attempt}/{} in {:?}",
                    TRANSIENT_RETRY_DELAYS.len(),
                    delay
                );
                std::thread::sleep(delay);
                while !"example.com:443"
                    .to_socket_addrs()
                    .is_ok_and(|mut it| it.next().is_some())
                {
                    std::thread::sleep(Duration::from_secs(60));
                }
            }
            other => return other,
        }
    }
}

fn run_history_with_writer_opts<B: HistoryBackend>(
    b: &B,
    frame_dir: &Path,
    out_dir: &Path,
    html_store_root: &Path,
    from_year: i32,
    to_year: i32,
    writer_opts: WriterOptions,
) -> Result<DatasetSummary, HistoryError> {
    validate_year_range(from_year, to_year)?;

    if out_dir.join("DONE").is_file() {
        let existing = Dataset::open(out_dir)?;
        if let Some(summary) = existing.summary()? {
            return Ok(summary);
        }
    }

    let frame_ds = Dataset::open(frame_dir)?;
    if !frame_ds.is_done() {
        return Err(HistoryError::Input(format!(
            "frame dataset at {} is not DONE",
            frame_dir.display()
        )));
    }

    let host_idx = frame_ds
        .schema()
        .columns
        .iter()
        .position(|c| c.name == "host")
        .ok_or_else(|| HistoryError::Input("frame dataset missing host column".to_string()))?;

    let html_store = HtmlStore::new(html_store_root);
    let mut writer = DatasetWriter::create(out_dir, history_dataset_schema(), writer_opts)?;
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
                return Err(HistoryError::Input(
                    "frame dataset host column must be non-null string".to_string(),
                ));
            }
        };

        match captures_with_transient_retries(b, &host, from_year, to_year) {
            Ok(captures) => {
                let cap_count = captures.len();
                progress.before_host(&mut writer, host_num, cap_count)?;
                for cap in captures {
                    let html_hash = match cap.html {
                        Some(bytes) => Value::Str(html_store.put(&bytes)?),
                        None => Value::Null,
                    };
                    writer.append(vec![
                        Value::Str(cap.host),
                        Value::Str(cap.timestamp),
                        Value::Str(cap.url),
                        Value::Str(cap.source),
                        html_hash,
                    ])?;
                }
                progress.after_host(&mut writer, host_num, cap_count)?;
            }
            Err(err @ HistoryError::NotAvailable(_)) => return Err(err),
            Err(HistoryError::Transient(_)) => {
                progress.before_host(&mut writer, host_num, 1)?;
                writer.append(vec![
                    Value::Str(host),
                    Value::Str(String::new()),
                    Value::Str(String::new()),
                    Value::Str("temp_fail".to_string()),
                    Value::Null,
                ])?;
                progress.after_host(&mut writer, host_num, 1)?;
            }
            Err(_) => {
                progress.before_host(&mut writer, host_num, 1)?;
                writer.append(vec![
                    Value::Str(host),
                    Value::Str(String::new()),
                    Value::Str(String::new()),
                    Value::Str("error".to_string()),
                    Value::Null,
                ])?;
                progress.after_host(&mut writer, host_num, 1)?;
            }
        }
    }

    let summary = writer.finish()?;
    progress.clear();
    Ok(summary)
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
    use crate::store::dataset::{Dataset, Value};

    use super::*;

    struct FakeHistoryBackend {
        captures: HashMap<String, Vec<Capture>>,
        calls: AtomicUsize,
    }

    impl FakeHistoryBackend {
        fn new(captures: HashMap<String, Vec<Capture>>) -> Self {
            Self {
                captures,
                calls: AtomicUsize::new(0),
            }
        }

        fn call_count(&self) -> usize {
            self.calls.load(Ordering::Relaxed)
        }
    }

    impl HistoryBackend for FakeHistoryBackend {
        fn captures(
            &self,
            host: &str,
            _from_year: i32,
            _to_year: i32,
        ) -> Result<Vec<Capture>, HistoryError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.captures.get(host).cloned().unwrap_or_default())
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
    fn null_history_backend_returns_not_available() {
        let err = NullHistoryBackend
            .captures("example.com", 2020, 2024)
            .unwrap_err();
        assert!(matches!(err, HistoryError::NotAvailable(msg) if msg.contains("shouting-toad")));
    }

    #[test]
    fn run_history_validates_year_range() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let out_dir = dir.path().join("history");
        let html_root = dir.path().join("html");
        let backend = FakeHistoryBackend::new(HashMap::new());

        assert!(matches!(
            run_history(&backend, &frame_dir, &out_dir, &html_root, 1995, 2020),
            Err(HistoryError::Input(_))
        ));
        assert!(matches!(
            run_history(&backend, &frame_dir, &out_dir, &html_root, 2020, 2101),
            Err(HistoryError::Input(_))
        ));
        assert!(matches!(
            run_history(&backend, &frame_dir, &out_dir, &html_root, 2024, 2020),
            Err(HistoryError::Input(_))
        ));
        assert_eq!(backend.call_count(), 0);
    }

    #[test]
    fn run_history_writes_rows_stores_blobs_and_skips_done() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let out_dir = dir.path().join("history");
        let html_root = dir.path().join("html");

        make_frame(&frame_dir, &["a.example", "b.example"]);

        let html = b"<html><body>archive</body></html>".to_vec();
        let mut captures = HashMap::new();
        captures.insert(
            "a.example".to_string(),
            vec![
                Capture {
                    host: "a.example".to_string(),
                    timestamp: "20200101120000".to_string(),
                    url: "https://a.example/".to_string(),
                    source: "wayback".to_string(),
                    html: Some(html.clone()),
                },
                Capture {
                    host: "a.example".to_string(),
                    timestamp: "20210615083000".to_string(),
                    url: "https://a.example/".to_string(),
                    source: "common_crawl".to_string(),
                    html: None,
                },
            ],
        );

        let backend = FakeHistoryBackend::new(captures);
        let summary = run_history(&backend, &frame_dir, &out_dir, &html_root, 2020, 2024).unwrap();
        assert_eq!(summary.rows, 2);
        assert_eq!(backend.call_count(), 2);
        assert!(out_dir.join("DONE").is_file());

        let ds = Dataset::open(&out_dir).unwrap();
        let rows: Vec<_> = ds.rows().unwrap().map(|r| r.unwrap()).collect();
        assert_eq!(rows.len(), 2);

        assert_eq!(rows[0][0], Value::Str("a.example".to_string()));
        assert_eq!(rows[0][1], Value::Str("20200101120000".to_string()));
        assert_eq!(rows[0][2], Value::Str("https://a.example/".to_string()));
        assert_eq!(rows[0][3], Value::Str("wayback".to_string()));

        let hash = match &rows[0][4] {
            Value::Str(h) => h.clone(),
            other => panic!("expected html_hash string, got {other:?}"),
        };
        assert_eq!(HtmlStore::new(&html_root).get(&hash).unwrap(), html);

        assert_eq!(rows[1][3], Value::Str("common_crawl".to_string()));
        assert_eq!(rows[1][4], Value::Null);

        let summary2 = run_history(&backend, &frame_dir, &out_dir, &html_root, 2020, 2024).unwrap();
        assert_eq!(summary2, summary);
        assert_eq!(backend.call_count(), 2);
    }

    struct FaultyHistoryBackend {
        captures: HashMap<String, Vec<Capture>>,
        errors: HashMap<String, fn() -> HistoryError>,
        crash_host: Option<String>,
        calls: AtomicUsize,
    }

    impl FaultyHistoryBackend {
        fn new(captures: HashMap<String, Vec<Capture>>) -> Self {
            Self {
                captures,
                errors: HashMap::new(),
                crash_host: None,
                calls: AtomicUsize::new(0),
            }
        }
    }

    impl HistoryBackend for FaultyHistoryBackend {
        fn captures(
            &self,
            host: &str,
            _from_year: i32,
            _to_year: i32,
        ) -> Result<Vec<Capture>, HistoryError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.crash_host.as_deref() == Some(host) {
                panic!("simulated history crash on {host}");
            }
            if let Some(mk_err) = self.errors.get(host) {
                return Err(mk_err());
            }
            Ok(self.captures.get(host).cloned().unwrap_or_default())
        }
    }

    #[test]
    fn run_history_per_host_error_writes_placeholder_and_not_available_aborts() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let html_root = dir.path().join("html");
        make_frame(&frame_dir, &["a.example", "b.example", "c.example"]);

        let mut captures = HashMap::new();
        captures.insert(
            "a.example".to_string(),
            vec![Capture {
                host: "a.example".to_string(),
                timestamp: "20200101000000".to_string(),
                url: "https://a.example/".to_string(),
                source: "wayback".to_string(),
                html: None,
            }],
        );
        captures.insert(
            "c.example".to_string(),
            vec![Capture {
                host: "c.example".to_string(),
                timestamp: "20210101000000".to_string(),
                url: "https://c.example/".to_string(),
                source: "common_crawl".to_string(),
                html: None,
            }],
        );

        let mut backend = FaultyHistoryBackend::new(captures.clone());
        backend.errors.insert("b.example".to_string(), || {
            HistoryError::Io(std::io::Error::other("archive timeout"))
        });

        let out_err_ok = dir.path().join("history_err_ok");
        let summary =
            run_history(&backend, &frame_dir, &out_err_ok, &html_root, 2020, 2024).unwrap();
        assert_eq!(summary.rows, 3);
        assert_eq!(backend.calls.load(Ordering::SeqCst), 3);

        let rows: Vec<_> = Dataset::open(&out_err_ok)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows[0][0], Value::Str("a.example".to_string()));
        assert_eq!(rows[1][0], Value::Str("b.example".to_string()));
        assert_eq!(rows[1][2], Value::Str(String::new()));
        assert_eq!(rows[1][3], Value::Str("error".to_string()));
        assert_eq!(rows[1][4], Value::Null);
        assert_eq!(rows[2][0], Value::Str("c.example".to_string()));

        let mut abort_backend = FaultyHistoryBackend::new(captures);
        abort_backend.errors.insert("b.example".to_string(), || {
            HistoryError::NotAvailable("missing".to_string())
        });
        let out_abort = dir.path().join("history_abort");
        let err = run_history(
            &abort_backend,
            &frame_dir,
            &out_abort,
            &html_root,
            2020,
            2024,
        )
        .unwrap_err();
        assert!(matches!(err, HistoryError::NotAvailable(_)));
        assert_eq!(abort_backend.calls.load(Ordering::SeqCst), 2);
        assert!(!out_abort.join("DONE").exists());
    }

    #[test]
    fn run_history_resumes_after_crash_at_boundary_and_mid_part() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("frame");
        let html_root = dir.path().join("html");
        let expected_dir = dir.path().join("expected");
        let boundary_dir = dir.path().join("boundary");
        let mid_dir = dir.path().join("mid");

        let host_names: Vec<String> = (0..10).map(|i| format!("host-{i:02}.example")).collect();
        let host_refs: Vec<&str> = host_names.iter().map(String::as_str).collect();
        make_frame(&frame_dir, &host_refs);

        // Hosts 0..2 produce 2 + 3 = 5 rows (closing part 1 right before host-02).
        // Host 3 has 0 captures, Host 4 has 2 captures, Host 5 has 2 captures, etc.
        let mut captures = HashMap::new();
        for (i, h) in host_names.iter().enumerate() {
            let count = match i {
                1 => 3,
                3 => 0,
                _ => 2,
            };
            let caps = (0..count)
                .map(|c| Capture {
                    host: h.clone(),
                    timestamp: format!("2022010100000{c}"),
                    url: format!("https://{h}/p{c}"),
                    source: "wayback".to_string(),
                    html: Some(format!("<html>{h}-{c}</html>").into_bytes()),
                })
                .collect();
            captures.insert(h.clone(), caps);
        }

        let writer_opts = WriterOptions {
            batch_rows: 2,
            rows_per_file: 5,
        };

        let expected_backend = FaultyHistoryBackend::new(captures.clone());
        let expected_summary = run_history_with_writer_opts(
            &expected_backend,
            &frame_dir,
            &expected_dir,
            &html_root,
            2020,
            2024,
            writer_opts,
        )
        .unwrap();
        let expected_rows: Vec<_> = Dataset::open(&expected_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();

        // Crash at part 1 boundary (right before host-02).
        let mut boundary_crash = FaultyHistoryBackend::new(captures.clone());
        boundary_crash.crash_host = Some("host-02.example".to_string());
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_history_with_writer_opts(
                &boundary_crash,
                &frame_dir,
                &boundary_dir,
                &html_root,
                2020,
                2024,
                writer_opts,
            )
        }));
        assert!(res.is_err());

        let resume_boundary = FaultyHistoryBackend::new(captures.clone());
        let boundary_summary = run_history_with_writer_opts(
            &resume_boundary,
            &frame_dir,
            &boundary_dir,
            &html_root,
            2020,
            2024,
            writer_opts,
        )
        .unwrap();
        assert_eq!(boundary_summary, expected_summary);
        assert_eq!(resume_boundary.calls.load(Ordering::SeqCst), 8);
        let boundary_rows: Vec<_> = Dataset::open(&boundary_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(boundary_rows, expected_rows);

        // DONE rerun makes zero backend calls.
        let done_summary = run_history_with_writer_opts(
            &resume_boundary,
            &frame_dir,
            &boundary_dir,
            &html_root,
            2020,
            2024,
            writer_opts,
        )
        .unwrap();
        assert_eq!(done_summary, expected_summary);
        assert_eq!(resume_boundary.calls.load(Ordering::SeqCst), 8);

        // Crash in the middle of part 2 (after host-02 wrote 2 rows into part 2 and host-03 wrote 0).
        let mut mid_crash = FaultyHistoryBackend::new(captures.clone());
        mid_crash.crash_host = Some("host-04.example".to_string());
        let res_mid = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_history_with_writer_opts(
                &mid_crash,
                &frame_dir,
                &mid_dir,
                &html_root,
                2020,
                2024,
                writer_opts,
            )
        }));
        assert!(res_mid.is_err());

        let resume_mid = FaultyHistoryBackend::new(captures);
        let mid_summary = run_history_with_writer_opts(
            &resume_mid,
            &frame_dir,
            &mid_dir,
            &html_root,
            2020,
            2024,
            writer_opts,
        )
        .unwrap();
        assert_eq!(mid_summary, expected_summary);
        assert_eq!(resume_mid.calls.load(Ordering::SeqCst), 8);
        let mid_rows: Vec<_> = Dataset::open(&mid_dir)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(mid_rows, expected_rows);
    }
}
