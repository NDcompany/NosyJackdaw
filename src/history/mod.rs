//! Historical archive backend trait and Parquet dataset runner.

use std::fmt;
use std::path::Path;

use crate::store::dataset::{
    ColType, Column, Dataset, DatasetSummary, DatasetWriter, Schema, Value, WriterOptions,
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
}

impl fmt::Display for HistoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HistoryError::NotAvailable(msg) => write!(f, "history not available: {msg}"),
            HistoryError::Io(e) => write!(f, "io error: {e}"),
            HistoryError::Store(e) => write!(f, "store error: {e}"),
            HistoryError::Input(msg) => write!(f, "input error: {msg}"),
        }
    }
}

impl std::error::Error for HistoryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            HistoryError::Io(e) => Some(e),
            HistoryError::Store(e) => Some(e),
            HistoryError::NotAvailable(_) | HistoryError::Input(_) => None,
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

/// Stream hosts from `frame_dir`, collect historical captures, and write `out_dir`.
pub fn run_history<B: HistoryBackend>(
    b: &B,
    frame_dir: &Path,
    out_dir: &Path,
    html_store_root: &Path,
    from_year: i32,
    to_year: i32,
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
    let mut writer =
        DatasetWriter::create(out_dir, history_dataset_schema(), WriterOptions::default())?;

    for row_res in frame_ds.rows()? {
        let row = row_res?;
        let host = match row.get(host_idx) {
            Some(Value::Str(h)) => h.clone(),
            _ => {
                return Err(HistoryError::Input(
                    "frame dataset host column must be non-null string".to_string(),
                ));
            }
        };

        for cap in b.captures(&host, from_year, to_year)? {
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
    }

    Ok(writer.finish()?)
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
}
