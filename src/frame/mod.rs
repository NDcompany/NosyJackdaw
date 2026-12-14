//! Target frame construction, normalization, classification, and storage.

pub mod classify;
pub mod list_api;
pub mod sources;

use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::path::{Path, PathBuf};

use self::classify::Rules;
use self::sources::{common_crawl_source, file_source, osm_source, past_results_source, FrameIter};
use crate::job::{FrameSource, Job};
use crate::store::dataset::{
    ColType, Column, DatasetSummary, DatasetWriter, Schema, Value, WriterOptions,
};
use crate::store::StoreError;

/// A single normalized host entry in a job's target frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameEntry {
    /// Normalized lowercase host name.
    pub host: String,
    /// Optional classification label assigned by frame rules.
    pub label: Option<String>,
}

/// Errors returned while building, classifying, or writing a target frame.
#[derive(Debug)]
pub enum FrameError {
    /// Filesystem or stream I/O error.
    Io(std::io::Error),
    /// Dataset storage error.
    Store(StoreError),
    /// Invalid or unreadable rules configuration.
    Rules(String),
    /// Invalid input source or frame data.
    Input(String),
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FrameError::Io(e) => write!(f, "io error: {e}"),
            FrameError::Store(e) => write!(f, "store error: {e}"),
            FrameError::Rules(msg) => write!(f, "rules error: {msg}"),
            FrameError::Input(msg) => write!(f, "input error: {msg}"),
        }
    }
}

impl std::error::Error for FrameError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            FrameError::Io(e) => Some(e),
            FrameError::Store(e) => Some(e),
            FrameError::Rules(_) | FrameError::Input(_) => None,
        }
    }
}

impl From<std::io::Error> for FrameError {
    fn from(err: std::io::Error) -> Self {
        FrameError::Io(err)
    }
}

impl From<StoreError> for FrameError {
    fn from(err: StoreError) -> Self {
        FrameError::Store(err)
    }
}

/// Normalize a bare host or URL into a lowercase host name without scheme, path, port, or trailing dot.
pub fn normalize_host(raw: &str) -> Option<String> {
    if raw.is_empty() || raw.bytes().any(|b| b.is_ascii_whitespace()) {
        return None;
    }

    let after_scheme = match raw.find("://") {
        Some(pos) => {
            let scheme = &raw[..pos];
            if scheme.is_empty() || scheme.contains(['/', '?', '#']) {
                return None;
            }
            &raw[pos + 3..]
        }
        None => raw,
    };

    let authority = match after_scheme.find(['/', '?', '#']) {
        Some(pos) => &after_scheme[..pos],
        None => after_scheme,
    };

    let host_port = match authority.rfind('@') {
        Some(pos) => &authority[pos + 1..],
        None => authority,
    };

    if host_port.starts_with('[') || host_port.contains(']') {
        return None;
    }

    let host_raw = match host_port.find(':') {
        Some(pos) => {
            let port = &host_port[pos + 1..];
            if port.contains(':') || !port.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            &host_port[..pos]
        }
        None => host_port,
    };

    let host_trimmed = host_raw.strip_suffix('.').unwrap_or(host_raw);
    let host = host_trimmed.to_lowercase();

    if host.is_empty() || !host.contains('.') {
        return None;
    }
    if host.split('.').any(|label| label.is_empty()) {
        return None;
    }
    if host.parse::<Ipv4Addr>().is_ok() || host.parse::<Ipv6Addr>().is_ok() {
        return None;
    }

    Some(host)
}

/// Return the standard Parquet schema for a frame dataset.
pub fn frame_schema() -> Schema {
    Schema {
        columns: vec![
            Column {
                name: "host".to_string(),
                ty: ColType::Str,
                nullable: false,
            },
            Column {
                name: "label".to_string(),
                ty: ColType::Str,
                nullable: true,
            },
            Column {
                name: "source".to_string(),
                ty: ColType::Str,
                nullable: false,
            },
        ],
    }
}

/// Stream frame entries into a Parquet dataset under `dir` with the given `source` name.
pub fn write_frame(
    entries: impl Iterator<Item = Result<FrameEntry, FrameError>>,
    dir: &Path,
    source: &str,
) -> Result<DatasetSummary, FrameError> {
    let mut writer = DatasetWriter::create(dir, frame_schema(), WriterOptions::default())?;
    for entry_res in entries {
        let entry = entry_res?;
        let label_val = match entry.label {
            Some(l) => Value::Str(l),
            None => Value::Null,
        };
        writer.append(vec![
            Value::Str(entry.host),
            label_val,
            Value::Str(source.to_string()),
        ])?;
    }
    Ok(writer.finish()?)
}

/// Build a streaming frame source iterator and source label for `job`.
pub fn build_frame_source(
    job: &Job,
    data_dir: &Path,
    graph: &[PathBuf],
    sample: Option<u32>,
) -> Result<(FrameIter, &'static str), FrameError> {
    match job.frame.source {
        FrameSource::File => {
            let path = job
                .frame
                .path
                .as_deref()
                .ok_or_else(|| FrameError::Input("missing frame.path".to_string()))?;
            let iter = file_source(Path::new(path), job.frame.limit, job.frame.label_column)?;
            Ok((iter, "file"))
        }
        FrameSource::PastResults => {
            let past_job = job
                .frame
                .job
                .as_deref()
                .ok_or_else(|| FrameError::Input("missing frame.job".to_string()))?;
            let iter = past_results_source(data_dir, past_job, job.frame.limit)?;
            Ok((iter, "past_results"))
        }
        FrameSource::CommonCrawl => {
            if graph.is_empty() {
                return Err(FrameError::Input(
                    "graph file is required when frame.source = \"common_crawl\"".to_string(),
                ));
            }
            let rules_path = job
                .frame
                .rules
                .as_deref()
                .ok_or_else(|| FrameError::Input("missing frame.rules".to_string()))?;
            let rules = Rules::load(rules_path)?;
            let iter = common_crawl_source(graph, rules, job.frame.limit, sample)?;
            Ok((iter, "common_crawl"))
        }
        FrameSource::Osm => {
            let areas = job
                .frame
                .areas
                .clone()
                .ok_or_else(|| FrameError::Input("missing frame.areas".to_string()))?;
            let select = job
                .frame
                .select
                .clone()
                .ok_or_else(|| FrameError::Input("missing frame.select".to_string()))?;
            let job_dir = data_dir.join(&job.id);
            let iter = osm_source(
                &job_dir,
                areas,
                select,
                job.frame.endpoints.clone(),
                job.frame.min_interval_secs,
                job.frame.max_split_depth,
                job.frame.limit,
            )?;
            Ok((iter, "osm"))
        }
        FrameSource::ListApi => {
            let f = &job.frame;
            let need = |v: &Option<String>, k: &str| {
                v.clone()
                    .ok_or_else(|| FrameError::Input(format!("missing frame.{k}")))
            };
            let range = list_api::parse_range(f.range.as_deref().unwrap_or_default())
                .map_err(FrameError::Input)?;
            let cfg = list_api::ListApi {
                url: need(&f.url, "url")?,
                range,
                per_page: f.per_page.unwrap_or(100),
                max_page: f.max_page.unwrap_or(u64::MAX),
                items: f.items.clone().unwrap_or_else(|| "/".to_string()),
                url_field: need(&f.url_field, "url_field")?,
                label_field: f.label_field.clone(),
                min_interval: std::time::Duration::from_secs(f.min_interval_secs.unwrap_or(1)),
            };
            let iter = list_api::list_api_source(&data_dir.join(&job.id), cfg)?;
            let iter: FrameIter = match f.limit {
                Some(n) => Box::new(iter.take(n as usize)),
                None => iter,
            };
            Ok((iter, "list_api"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_host_handles_urls_and_rejects_invalid() {
        assert_eq!(
            normalize_host("https://Example.com:8080/a?b").as_deref(),
            Some("example.com")
        );
        assert_eq!(
            normalize_host("https://user:pw@Example.com/").as_deref(),
            Some("example.com")
        );
        assert_eq!(
            normalize_host("www.Example.COM.").as_deref(),
            Some("www.example.com")
        );
        assert_eq!(
            normalize_host("sub.domain.co.uk:443").as_deref(),
            Some("sub.domain.co.uk")
        );

        assert_eq!(normalize_host(""), None);
        assert_eq!(normalize_host("example .com"), None);
        assert_eq!(normalize_host("localhost"), None);
        assert_eq!(normalize_host("127.0.0.1"), None);
        assert_eq!(normalize_host("http://192.168.1.1:8080/"), None);
        assert_eq!(normalize_host("[::1]"), None);
        assert_eq!(normalize_host("http://[::1]:8080/"), None);
        assert_eq!(normalize_host("2001:db8::1"), None);
        assert_eq!(normalize_host("example..com"), None);
        assert_eq!(normalize_host(".example.com"), None);
    }
}
