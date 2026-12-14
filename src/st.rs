//! Adapter that drives the built ShoutingToad binary for crawl and history.
//!
//! No library dependency and no change to ShoutingToad: each site runs in its own scratch folder,
//! the pages ShoutingToad saved (`--save-html` / `wayback download`) are read back from its
//! `index.csv`. Robots.txt is always obeyed (`--ignore-robots` is never passed).

use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

use flate2::read::GzDecoder;

use crate::crawl::{CapturedPage, CrawlBackend, CrawlError, CrawlOptions, SiteCapture};
use crate::history::{Capture, HistoryBackend, HistoryError};

/// Environment variable naming the ShoutingToad executable.
pub const BIN_ENV: &str = "SHOUTING_TOAD_BIN";

const NOT_FOUND: &str =
    "ShoutingToad binary not found: set SHOUTING_TOAD_BIN or put shouting-toad on PATH";

/// Locate the ShoutingToad executable: `SHOUTING_TOAD_BIN`, else `shouting-toad` on `PATH`.
pub fn find_binary() -> Option<PathBuf> {
    if let Some(p) = std::env::var_os(BIN_ENV) {
        return Some(PathBuf::from(p));
    }
    let name = if cfg!(windows) {
        "shouting-toad.exe"
    } else {
        "shouting-toad"
    };
    std::env::split_paths(&std::env::var_os("PATH")?)
        .map(|d| d.join(name))
        .find(|p| p.is_file())
}

/// Scratch folder removed on drop.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> io::Result<Self> {
        static N: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "nosyjackdaw-st-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        fs::create_dir_all(&dir)?;
        Ok(Self(dir))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Run `bin args` in `dir` with all output discarded; return its exit code.
fn run(bin: &Path, dir: &Path, args: &[&str]) -> io::Result<i32> {
    let status = Command::new(bin)
        .current_dir(dir)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()?;
    Ok(status.code().unwrap_or(-1))
}

fn valid_host(host: &str) -> bool {
    !host.is_empty()
        && !host.starts_with('-')
        && !host.contains(|c: char| c.is_whitespace() || c == '/' || c == '\\')
}

/// One `index.csv` row: (url, status, file, archive_timestamp).
type IndexRow = (String, Option<u16>, PathBuf, String);

/// Rows of a ShoutingToad `index.csv`.
fn read_index(dir: &Path) -> io::Result<Vec<IndexRow>> {
    let path = dir.join("index.csv");
    if !path.is_file() {
        return Ok(Vec::new());
    }
    let mut rdr = csv::ReaderBuilder::new()
        .flexible(true)
        .from_path(&path)
        .map_err(io::Error::other)?;
    let mut rows = Vec::new();
    for rec in rdr.records() {
        let rec = rec.map_err(io::Error::other)?;
        let (Some(url), Some(file)) = (rec.get(0), rec.get(7)) else {
            continue;
        };
        rows.push((
            url.to_string(),
            rec.get(2).and_then(|s| s.parse().ok()),
            dir.join(file),
            rec.get(8).unwrap_or("").to_string(),
        ));
    }
    Ok(rows)
}

/// Check ShoutingToad crawl output for crashes, empty batches, or all-temporary local errors (2026-12 studies).
fn check_crawl_output(
    exit_code: i32,
    pages_dir: &Path,
    out_dir: &Path,
    has_pages: bool,
) -> Result<(), CrawlError> {
    if exit_code != 0 {
        return Err(CrawlError::Transient(format!(
            "shouting-toad exited with status {exit_code}"
        )));
    }
    let internal_path = out_dir.join("internal.csv");
    if !internal_path.is_file() {
        if !has_pages {
            return Err(CrawlError::Transient(format!(
                "shouting-toad wrote no pages in {} and no internal.csv in {}",
                pages_dir.display(),
                out_dir.display()
            )));
        }
        return Ok(());
    }

    let mut rdr = csv::ReaderBuilder::new()
        .flexible(true)
        .from_path(&internal_path)
        .map_err(io::Error::other)?;
    let headers = rdr.headers().map_err(io::Error::other)?.clone();
    let err_idx = headers.iter().position(|h| h == "Error Class");
    let status_idx = headers.iter().position(|h| h == "Status");

    let mut row_count = 0usize;
    let mut local_err_count = 0usize;
    for rec in rdr.records() {
        let rec = rec.map_err(io::Error::other)?;
        row_count += 1;
        let err_class = err_idx.and_then(|i| rec.get(i)).unwrap_or("").trim();
        let status = status_idx.and_then(|i| rec.get(i)).unwrap_or("");
        if err_class == "dns_temporary"
            || status.contains("Temporary failure in name resolution")
            || status.contains("os error 22")
        {
            local_err_count += 1;
        }
    }

    if row_count == 0 && !has_pages {
        return Err(CrawlError::Transient(
            "shouting-toad wrote no pages and an empty internal.csv".to_string(),
        ));
    }
    if row_count > 0 && local_err_count == row_count {
        return Err(CrawlError::Transient(
            "all crawled rows failed with local/temporary DNS errors".to_string(),
        ));
    }
    Ok(())
}

/// Read a saved page, un-gzipping `.gz` files (the `--save-html` store).
fn read_page(path: &Path) -> io::Result<Vec<u8>> {
    let bytes = fs::read(path)?;
    if path.extension().is_some_and(|e| e == "gz") {
        let mut out = Vec::new();
        GzDecoder::new(&bytes[..]).read_to_end(&mut out)?;
        return Ok(out);
    }
    Ok(bytes)
}

/// Crawl backend that runs `shouting-toad list` on one site.
#[derive(Debug, Clone)]
pub struct StCrawl {
    bin: Option<PathBuf>,
    scheme: String,
}

impl StCrawl {
    /// Use the binary found by [`find_binary`]; sites are fetched over https.
    pub fn from_env() -> Self {
        Self {
            bin: find_binary(),
            scheme: "https".to_string(),
        }
    }

    /// Use an explicit binary.
    pub fn new(bin: PathBuf) -> Self {
        Self {
            bin: Some(bin),
            scheme: "https".to_string(),
        }
    }

    /// Fetch over `scheme` instead of https (local fixture servers use `http`).
    pub fn with_scheme(mut self, scheme: &str) -> Self {
        self.scheme = scheme.to_string();
        self
    }
}

impl CrawlBackend for StCrawl {
    fn fetch_site(&self, host: &str, opts: &CrawlOptions) -> Result<SiteCapture, CrawlError> {
        let bin = self
            .bin
            .as_deref()
            .ok_or_else(|| CrawlError::NotAvailable(NOT_FOUND.to_string()))?;
        if !valid_host(host) {
            return Err(CrawlError::Input(format!("invalid host: {host}")));
        }
        let scratch = Scratch::new()?;
        let dir = &scratch.0;
        fs::write(dir.join("urls.txt"), format!("{}://{host}/\n", self.scheme))?;

        let extra = opts.max_pages.saturating_sub(1).to_string();
        let timeout = opts.timeout_secs.to_string();
        let mut args = vec![
            "list",
            "urls.txt",
            "--save-html",
            "pages",
            "--out",
            "out",
            "--no-external",
            "--no-resources",
            "--no-sitemaps",
            "--no-ai-bots",
            "--no-tech",
            "--exports",
            "hosts,internal",
            "--quiet",
            "--threads",
            "2",
            "--timeout",
            &timeout,
        ];
        if opts.max_pages > 1 {
            args.extend(["--per-site-pages", &extra]);
        }
        let exit_code = match run(bin, dir, &args) {
            Ok(code) => code,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(CrawlError::NotAvailable(NOT_FOUND.to_string()))
            }
            Err(e) => return Err(e.into()),
        };

        let pages_dir = dir.join("pages");
        let out_dir = dir.join("out");
        let index_rows = read_index(&pages_dir)?;
        check_crawl_output(exit_code, &pages_dir, &out_dir, !index_rows.is_empty())?;

        let mut pages = Vec::new();
        for (i, (url, status, file, _)) in index_rows.into_iter().enumerate() {
            pages.push(CapturedPage {
                url,
                http_status: status,
                html: read_page(&file).ok(),
                kind: if i == 0 { "homepage" } else { "key_page" }.to_string(),
            });
        }
        let status = if pages.is_empty() {
            "unreachable"
        } else {
            "ok"
        };
        Ok(SiteCapture {
            host: host.to_string(),
            status: status.to_string(),
            pages,
        })
    }
}

/// History backend that runs `shouting-toad wayback download` once per year.
#[derive(Debug, Clone)]
pub struct StHistory {
    bin: Option<PathBuf>,
}

impl StHistory {
    /// Use the binary found by [`find_binary`].
    pub fn from_env() -> Self {
        Self { bin: find_binary() }
    }

    /// Use an explicit binary.
    pub fn new(bin: PathBuf) -> Self {
        Self { bin: Some(bin) }
    }
}

impl HistoryBackend for StHistory {
    fn captures(
        &self,
        host: &str,
        from_year: i32,
        to_year: i32,
    ) -> Result<Vec<Capture>, HistoryError> {
        let bin = self
            .bin
            .as_deref()
            .ok_or_else(|| HistoryError::NotAvailable(NOT_FOUND.to_string()))?;
        if !valid_host(host) {
            return Err(HistoryError::Input(format!("invalid host: {host}")));
        }
        let url = format!("https://{host}/");
        let mut out = Vec::new();
        // One request per year, the newest capture of the homepage in that year; the archive
        // reader is paced by ShoutingToad itself (one reader, 20 index requests a minute).
        for year in from_year..=to_year {
            let scratch = Scratch::new()?;
            let dir = &scratch.0;
            let (from, to) = (format!("{year}0101000000"), format!("{year}1231235959"));
            let args = [
                "wayback", "download", &url, "--exact", "--from", &from, "--to", &to, "--at", &to,
                "--limit", "1", "--dir", "dl", "--quiet",
            ];
            match run(bin, dir, &args) {
                Ok(4) => {
                    return Err(HistoryError::NotAvailable(
                        "archive.org rate limit reached; rerun later to resume".to_string(),
                    ))
                }
                Ok(code) if code != 0 => {
                    return Err(HistoryError::Transient(format!(
                        "shouting-toad wayback exited with status {code}"
                    )))
                }
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    return Err(HistoryError::NotAvailable(NOT_FOUND.to_string()))
                }
                Err(e) => return Err(e.into()),
            }
            for (original, _, file, ts) in read_index(&dir.join("dl"))? {
                out.push(Capture {
                    host: host.to_string(),
                    timestamp: ts,
                    url: original,
                    source: "wayback".to_string(),
                    html: read_page(&file).ok(),
                });
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn index_rows_and_gzip_pages_are_read() {
        let dir = std::env::temp_dir().join(format!("nj-st-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("ab")).unwrap();
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gz.write_all(b"<html>hi</html>").unwrap();
        fs::write(dir.join("ab/x.html.gz"), gz.finish().unwrap()).unwrap();
        fs::write(dir.join("raw.html"), b"<html>raw</html>").unwrap();
        fs::write(
            dir.join("index.csv"),
            "url,final_url,status,content_type,fetched_at,bytes,sha256,file,archive_timestamp\n\
             https://a.example/,https://a.example/,200,text/html,t,1,h,ab/x.html.gz,\n\
             https://a.example/old,https://a.example/old,200,text/html,t,1,h,raw.html,20230501000000\n",
        )
        .unwrap();
        let rows = read_index(&dir).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].1, Some(200));
        assert_eq!(read_page(&rows[0].2).unwrap(), b"<html>hi</html>");
        assert_eq!(rows[1].3, "20230501000000");
        assert_eq!(read_page(&rows[1].2).unwrap(), b"<html>raw</html>");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn missing_binary_is_not_available_and_bad_hosts_are_refused() {
        let c = StCrawl {
            bin: None,
            scheme: "https".into(),
        };
        let err = c
            .fetch_site("a.example", &CrawlOptions::default())
            .unwrap_err();
        assert!(matches!(err, CrawlError::NotAvailable(m) if m.contains("ShoutingToad")));
        let c = StCrawl::new(PathBuf::from("/nonexistent/shouting-toad"));
        assert!(matches!(
            c.fetch_site("-x", &CrawlOptions::default()),
            Err(CrawlError::Input(_))
        ));
        assert!(matches!(
            c.fetch_site("a.example", &CrawlOptions::default()),
            Err(CrawlError::NotAvailable(_))
        ));
        let h = StHistory::new(PathBuf::from("/nonexistent/shouting-toad"));
        assert!(matches!(
            h.captures("a.example", 2020, 2020),
            Err(HistoryError::NotAvailable(_))
        ));
    }

    #[test]
    fn empty_crawl_output_and_dns_temporary_internal_csv_are_transient() {
        let dir = tempfile::tempdir().unwrap();
        let pages_dir = dir.path().join("pages");
        let out_dir = dir.path().join("out");
        fs::create_dir_all(&pages_dir).unwrap();
        fs::create_dir_all(&out_dir).unwrap();

        assert!(matches!(
            check_crawl_output(0, &pages_dir, &out_dir, false),
            Err(CrawlError::Transient(_))
        ));
        assert!(matches!(
            check_crawl_output(1, &pages_dir, &out_dir, true),
            Err(CrawlError::Transient(_))
        ));

        fs::write(
            out_dir.join("internal.csv"),
            "Address,Status,Error Class\nhttps://a.example/,DNS error,dns_temporary\n",
        )
        .unwrap();
        assert!(matches!(
            check_crawl_output(0, &pages_dir, &out_dir, false),
            Err(CrawlError::Transient(_))
        ));

        fs::write(
            out_dir.join("internal.csv"),
            "Address,Status,Error Class\nhttps://a.example/,DNS error,dns_nxdomain\n",
        )
        .unwrap();
        assert!(check_crawl_output(0, &pages_dir, &out_dir, false).is_ok());
    }
}
