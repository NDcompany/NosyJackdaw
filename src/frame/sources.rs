//! Streaming frame sources for file lists, past results, and Common Crawl web graphs.

use std::collections::hash_map::DefaultHasher;
use std::collections::HashSet;
use std::fs::File;
use std::hash::{Hash, Hasher};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

use flate2::read::MultiGzDecoder;
use rayon::prelude::*;
use sha2::{Digest, Sha256};

use super::classify::Rules;
use super::{normalize_host, FrameEntry, FrameError};
use crate::store::dataset::{Dataset, Value};

const CC_CHUNK_SIZE: usize = 100_000;

/// Boxed streaming iterator over frame entries.
pub type FrameIter = Box<dyn Iterator<Item = Result<FrameEntry, FrameError>>>;

/// Stream normalized, deduplicated hosts from a text file (silently skipping invalid lines).
pub fn file_source(path: &Path, limit: Option<u64>) -> Result<FrameIter, FrameError> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    Ok(Box::new(FileSourceIter {
        reader,
        line_buf: String::new(),
        seen: HashSet::new(),
        limit,
        yielded: 0,
        done: false,
    }))
}

struct FileSourceIter {
    reader: BufReader<File>,
    line_buf: String,
    seen: HashSet<u64>,
    limit: Option<u64>,
    yielded: u64,
    done: bool,
}

impl Iterator for FileSourceIter {
    type Item = Result<FrameEntry, FrameError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        if let Some(max) = self.limit {
            if self.yielded >= max {
                self.done = true;
                return None;
            }
        }

        loop {
            self.line_buf.clear();
            match self.reader.read_line(&mut self.line_buf) {
                Ok(0) => {
                    self.done = true;
                    return None;
                }
                Ok(_) => {
                    let trimmed = self.line_buf.trim();
                    if trimmed.is_empty() || trimmed.starts_with('#') {
                        continue;
                    }
                    let Some(host) = normalize_host(trimmed) else {
                        continue;
                    };
                    let mut hasher = DefaultHasher::new();
                    host.hash(&mut hasher);
                    if !self.seen.insert(hasher.finish()) {
                        continue;
                    }
                    self.yielded += 1;
                    return Some(Ok(FrameEntry { host, label: None }));
                }
                Err(err) => {
                    self.done = true;
                    return Some(Err(FrameError::Io(err)));
                }
            }
        }
    }
}

/// Stream host and label entries from a completed frame dataset of a past job.
pub fn past_results_source(
    data_dir: &Path,
    job_id: &str,
    limit: Option<u64>,
) -> Result<FrameIter, FrameError> {
    let frame_dir = data_dir.join(job_id).join("frame");
    let ds = Dataset::open(&frame_dir)?;
    if !ds.is_done() {
        return Err(FrameError::Input(format!(
            "frame dataset for job '{job_id}' is not done"
        )));
    }

    let cols = &ds.schema().columns;
    let host_idx = cols
        .iter()
        .position(|c| c.name == "host")
        .ok_or_else(|| FrameError::Input("past frame dataset missing 'host' column".to_string()))?;
    let label_idx = cols.iter().position(|c| c.name == "label").ok_or_else(|| {
        FrameError::Input("past frame dataset missing 'label' column".to_string())
    })?;

    let rows = ds.rows()?;
    let mapped = rows.map(move |row_res| {
        let mut row = row_res?;
        let host = match std::mem::replace(&mut row[host_idx], Value::Null) {
            Value::Str(s) => s,
            other => {
                return Err(FrameError::Input(format!(
                    "expected string in 'host' column, found {other:?}"
                )));
            }
        };
        let label = match std::mem::replace(&mut row[label_idx], Value::Null) {
            Value::Str(s) => Some(s),
            Value::Null => None,
            other => {
                return Err(FrameError::Input(format!(
                    "expected string or null in 'label' column, found {other:?}"
                )));
            }
        };
        Ok(FrameEntry { host, label })
    });

    match limit {
        Some(max) => Ok(Box::new(mapped.take(max as usize))),
        None => Ok(Box::new(mapped)),
    }
}

/// Stream and classify hosts from one or more Common Crawl web-graph vertex files.
pub fn common_crawl_source(
    graph_files: &[PathBuf],
    rules: Rules,
    limit: Option<u64>,
    sample: Option<u32>,
) -> Result<FrameIter, FrameError> {
    if graph_files.is_empty() {
        return Err(FrameError::Input(
            "at least one graph file is required".to_string(),
        ));
    }
    if sample == Some(0) {
        return Err(FrameError::Input(
            "sample must be greater than 0".to_string(),
        ));
    }

    Ok(Box::new(CommonCrawlIter {
        files: graph_files.to_vec(),
        next_file_idx: 0,
        reader: None,
        line_buf: String::new(),
        chunk: Vec::with_capacity(CC_CHUNK_SIZE),
        pending: Vec::new(),
        pending_idx: 0,
        rules,
        limit,
        yielded: 0,
        sample,
        done: false,
    }))
}

struct CommonCrawlIter {
    files: Vec<PathBuf>,
    next_file_idx: usize,
    reader: Option<Box<dyn BufRead>>,
    line_buf: String,
    chunk: Vec<String>,
    pending: Vec<FrameEntry>,
    pending_idx: usize,
    rules: Rules,
    limit: Option<u64>,
    yielded: u64,
    sample: Option<u32>,
    done: bool,
}

impl CommonCrawlIter {
    fn open_next_file(&mut self) -> Result<bool, FrameError> {
        if self.next_file_idx >= self.files.len() {
            return Ok(false);
        }
        let path = &self.files[self.next_file_idx];
        self.next_file_idx += 1;

        let file = File::open(path)?;
        let is_gz = path.extension().and_then(|s| s.to_str()) == Some("gz");
        let reader: Box<dyn BufRead> = if is_gz {
            Box::new(BufReader::new(MultiGzDecoder::new(BufReader::new(file))))
        } else {
            Box::new(BufReader::new(file))
        };
        self.reader = Some(reader);
        Ok(true)
    }

    fn fill_next_chunk(&mut self) -> Result<bool, FrameError> {
        self.chunk.clear();
        self.pending.clear();
        self.pending_idx = 0;

        while self.chunk.len() < CC_CHUNK_SIZE {
            if self.reader.is_none() && !self.open_next_file()? {
                break;
            }
            let Some(reader) = self.reader.as_mut() else {
                break;
            };

            self.line_buf.clear();
            let read = reader.read_line(&mut self.line_buf)?;
            if read == 0 {
                self.reader = None;
                continue;
            }

            if let Some(rev_host) = extract_reversed_host(&self.line_buf) {
                self.chunk.push(rev_host.to_string());
            }
        }

        if self.chunk.is_empty() {
            return Ok(false);
        }

        let rules = &self.rules;
        let sample = self.sample;
        self.pending = self
            .chunk
            .par_iter()
            .filter_map(|rev_host| classify_reversed_host(rev_host, rules, sample))
            .collect();
        self.chunk.clear();

        Ok(true)
    }
}

impl Iterator for CommonCrawlIter {
    type Item = Result<FrameEntry, FrameError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        if let Some(max) = self.limit {
            if self.yielded >= max {
                self.done = true;
                return None;
            }
        }

        loop {
            if self.pending_idx < self.pending.len() {
                let entry = self.pending[self.pending_idx].clone();
                self.pending_idx += 1;
                self.yielded += 1;
                return Some(Ok(entry));
            }

            match self.fill_next_chunk() {
                Ok(true) => continue,
                Ok(false) => {
                    self.done = true;
                    return None;
                }
                Err(err) => {
                    self.done = true;
                    return Some(Err(err));
                }
            }
        }
    }
}

fn extract_reversed_host(line: &str) -> Option<&str> {
    let mut parts = line.trim_end_matches(['\r', '\n']).split('\t');
    let id = parts.next()?;
    if id.is_empty() {
        return None;
    }
    let rev_host = parts.next()?.trim();
    if rev_host.is_empty() {
        return None;
    }
    Some(rev_host)
}

fn classify_reversed_host(
    rev_host: &str,
    rules: &Rules,
    sample: Option<u32>,
) -> Option<FrameEntry> {
    let mut unreversed = String::with_capacity(rev_host.len());
    for (idx, label) in rev_host.split('.').rev().enumerate() {
        if idx > 0 {
            unreversed.push('.');
        }
        unreversed.push_str(label);
    }

    let host = normalize_host(&unreversed)?;

    if let Some(n) = sample {
        if n > 1 && !hash64(&host).is_multiple_of(n as u64) {
            return None;
        }
    }

    let label = rules.classify(&host)?;
    Some(FrameEntry { host, label })
}

fn hash64(host: &str) -> u64 {
    let digest = Sha256::digest(host.as_bytes());
    u64::from_be_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ])
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::write::GzEncoder;
    use flate2::Compression;
    use tempfile::tempdir;

    use super::*;
    use crate::frame::write_frame;

    #[test]
    fn file_source_filters_comments_blanks_dupes_bad_and_applies_limit() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("hosts.txt");
        let content = "\
# comment line
   
https://Example.com:8080/path
example.com
not_a_host
127.0.0.1
www.example.com.
sub.example.com
";
        std::fs::write(&path, content).unwrap();

        let all: Vec<FrameEntry> = file_source(&path, None)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            all,
            vec![
                FrameEntry {
                    host: "example.com".to_string(),
                    label: None
                },
                FrameEntry {
                    host: "www.example.com".to_string(),
                    label: None
                },
                FrameEntry {
                    host: "sub.example.com".to_string(),
                    label: None
                },
            ]
        );

        let limited: Vec<FrameEntry> = file_source(&path, Some(2))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(limited.len(), 2);
    }

    #[test]
    fn past_results_source_round_trips_and_rejects_not_done() {
        let dir = tempdir().unwrap();
        let frame_dir = dir.path().join("old-job").join("frame");
        let entries = vec![
            Ok(FrameEntry {
                host: "alpha.com".to_string(),
                label: Some("shop".to_string()),
            }),
            Ok(FrameEntry {
                host: "beta.org".to_string(),
                label: None,
            }),
        ];
        write_frame(entries.into_iter(), &frame_dir, "file").unwrap();

        let read_back: Vec<FrameEntry> = past_results_source(dir.path(), "old-job", None)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(
            read_back,
            vec![
                FrameEntry {
                    host: "alpha.com".to_string(),
                    label: Some("shop".to_string()),
                },
                FrameEntry {
                    host: "beta.org".to_string(),
                    label: None,
                },
            ]
        );

        let incomplete_dir = dir.path().join("wip-job").join("frame");
        let _writer = crate::store::dataset::DatasetWriter::create(
            &incomplete_dir,
            crate::frame::frame_schema(),
            crate::store::dataset::WriterOptions::default(),
        )
        .unwrap();
        let err = match past_results_source(dir.path(), "wip-job", None) {
            Ok(_) => panic!("expected not-done dataset to error"),
            Err(e) => e,
        };
        assert!(matches!(err, FrameError::Input(_)));
    }

    fn write_gz_graph(path: &Path, lines: &[String]) {
        let file = File::create(path).unwrap();
        let mut gz = GzEncoder::new(file, Compression::fast());
        for line in lines {
            writeln!(gz, "{line}").unwrap();
        }
        gz.finish().unwrap();
    }

    #[test]
    fn common_crawl_source_classifies_orders_and_samples() {
        let dir = tempdir().unwrap();
        let gz_path = dir.path().join("vertices.txt.gz");
        let lines = vec![
            "1\tcom.mycafe\textra".to_string(),
            "2\tcom.mycafe.cdn".to_string(),
            "3\tcom.bakeryshop".to_string(),
            "4\torg.mycafe".to_string(),
            "malformed_no_tab".to_string(),
            "5\tcom.blogspot.mycafe".to_string(),
            "6\tin.dinerplace".to_string(),
        ];
        write_gz_graph(&gz_path, &lines);

        let rules_toml = r#"
[filter]
tlds = ["com", "in"]
min_labels = 2
exclude = ["^cdn\\.", "\\.blogspot\\."]

[[rule]]
label = "restaurant"
patterns = ["cafe", "diner"]

[[rule]]
label = "food"
patterns = ["cafe", "bakery"]
"#;
        let rules = Rules::from_toml(rules_toml).unwrap();
        let out: Vec<FrameEntry> =
            common_crawl_source(std::slice::from_ref(&gz_path), rules, None, Some(1))
                .unwrap()
                .map(|r| r.unwrap())
                .collect();

        assert_eq!(
            out,
            vec![
                FrameEntry {
                    host: "mycafe.com".to_string(),
                    label: Some("restaurant".to_string()),
                },
                FrameEntry {
                    host: "bakeryshop.com".to_string(),
                    label: Some("food".to_string()),
                },
                FrameEntry {
                    host: "dinerplace.in".to_string(),
                    label: Some("restaurant".to_string()),
                },
            ]
        );

        let filter_only = Rules::from_toml("[filter]\ntlds = [\"in\"]\n").unwrap();
        let out_no_rules: Vec<FrameEntry> =
            common_crawl_source(&[gz_path], filter_only, None, None)
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
        assert_eq!(
            out_no_rules,
            vec![FrameEntry {
                host: "dinerplace.in".to_string(),
                label: None,
            }]
        );
    }

    #[test]
    fn common_crawl_sampling_is_stable_and_proportional() {
        let dir = tempdir().unwrap();
        let txt_path = dir.path().join("vertices.txt");
        let mut f = File::create(&txt_path).unwrap();
        for i in 0..10_000 {
            writeln!(f, "{i}\tcom.site-{i}").unwrap();
        }
        drop(f);

        let r1 = Rules::from_toml("").unwrap();
        let run1: Vec<FrameEntry> =
            common_crawl_source(std::slice::from_ref(&txt_path), r1, None, Some(10))
                .unwrap()
                .map(|r| r.unwrap())
                .collect();

        let r2 = Rules::from_toml("").unwrap();
        let run2: Vec<FrameEntry> = common_crawl_source(&[txt_path], r2, None, Some(10))
            .unwrap()
            .map(|r| r.unwrap())
            .collect();

        assert_eq!(run1, run2);
        assert!(
            (500..=1500).contains(&run1.len()),
            "expected roughly 1000 sampled hosts, got {}",
            run1.len()
        );
    }

    #[test]
    fn common_crawl_parallel_classification_preserves_order() {
        let dir = tempdir().unwrap();
        let txt_path = dir.path().join("ordered.txt");
        let mut f = File::create(&txt_path).unwrap();
        let total = 2_500;
        for i in 0..total {
            writeln!(f, "{i}\tcom.h{i:05}").unwrap();
        }
        drop(f);

        let rules = Rules::from_toml("").unwrap();
        let out: Vec<FrameEntry> = common_crawl_source(&[txt_path], rules, None, None)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();

        assert_eq!(out.len(), total);
        for (i, entry) in out.iter().enumerate() {
            assert_eq!(entry.host, format!("h{i:05}.com"));
        }
    }
}
