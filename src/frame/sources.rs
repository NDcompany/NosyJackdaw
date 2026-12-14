//! Streaming frame sources for file lists, past results, and Common Crawl web graphs.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::hash::{Hash, Hasher};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use flate2::read::MultiGzDecoder;
use rayon::prelude::*;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::classify::Rules;
use super::{normalize_host, FrameEntry, FrameError};
use crate::net::{Http, HttpResponse};
use crate::store::dataset::{Dataset, Value};

const CC_CHUNK_SIZE: usize = 100_000;

/// Boxed streaming iterator over frame entries.
pub type FrameIter = Box<dyn Iterator<Item = Result<FrameEntry, FrameError>>>;

/// Stream normalized, deduplicated hosts from a text file (silently skipping invalid lines). The
/// host is the first tab-separated column; with `label_column` (from 1) that column is the label.
pub fn file_source(
    path: &Path,
    limit: Option<u64>,
    label_column: Option<usize>,
) -> Result<FrameIter, FrameError> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    Ok(Box::new(FileSourceIter {
        reader,
        line_buf: String::new(),
        seen: HashSet::new(),
        limit,
        label_column,
        yielded: 0,
        done: false,
    }))
}

struct FileSourceIter {
    reader: BufReader<File>,
    line_buf: String,
    seen: HashSet<u64>,
    limit: Option<u64>,
    label_column: Option<usize>,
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
                    let Some(host) = trimmed
                        .split('\t')
                        .next()
                        .and_then(|h| normalize_host(h.trim()))
                    else {
                        continue;
                    };
                    let label = self
                        .label_column
                        .and_then(|c| trimmed.split('\t').nth(c.saturating_sub(1)))
                        .map(str::trim)
                        .filter(|l| !l.is_empty())
                        .map(str::to_string);
                    let mut hasher = DefaultHasher::new();
                    host.hash(&mut hasher);
                    if !self.seen.insert(hasher.finish()) {
                        continue;
                    }
                    self.yielded += 1;
                    return Some(Ok(FrameEntry { host, label }));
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

const DEFAULT_OVERPASS_ENDPOINT: &str = "https://overpass-api.de/api/interpreter";
const DEFAULT_OSM_INTERVAL_SECS: u64 = 10;
const DEFAULT_OSM_MAX_SPLIT_DEPTH: u32 = 4;
const OSM_MAX_TRANSIENT_FAILURES: u32 = 12;

/// Sleep hook for Overpass pacing and retry backoff (injectable for tests).
pub type SleepFn = fn(Duration);

#[derive(Debug, Clone, Copy)]
struct Bbox {
    south: f64,
    west: f64,
    north: f64,
    east: f64,
}

impl Bbox {
    fn quarters(self) -> [Bbox; 4] {
        let mid_lat = (self.south + self.north) / 2.0;
        let mid_lon = (self.west + self.east) / 2.0;
        [
            Bbox {
                south: self.south,
                west: self.west,
                north: mid_lat,
                east: mid_lon,
            },
            Bbox {
                south: self.south,
                west: mid_lon,
                north: mid_lat,
                east: self.east,
            },
            Bbox {
                south: mid_lat,
                west: self.west,
                north: self.north,
                east: mid_lon,
            },
            Bbox {
                south: mid_lat,
                west: mid_lon,
                north: self.north,
                east: self.east,
            },
        ]
    }

    fn format_overpass(self) -> String {
        format!(
            "({},{},{},{})",
            self.south, self.west, self.north, self.east
        )
    }
}

#[derive(Debug, Deserialize)]
struct OverpassResponse {
    #[serde(default)]
    elements: Vec<OverpassElement>,
}

#[derive(Debug, Deserialize)]
struct OverpassElement {
    #[serde(default)]
    tags: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default)]
    bounds: Option<OverpassBounds>,
}

#[derive(Debug, Deserialize)]
struct OverpassBounds {
    minlat: f64,
    minlon: f64,
    maxlat: f64,
    maxlon: f64,
}

#[derive(Debug, Clone)]
struct OsmTask {
    area_label: String,
    key: String,
    val: String,
    bbox: Option<Bbox>,
    depth: u32,
}

/// Stream normalized, deduplicated hosts from OpenStreetMap via the Overpass API.
///
/// Learned on the 2026-12 CBD study: transient network/server errors (connect, timeout, temporary
/// DNS, HTTP 429/502/503) retry with `min(900, 60 * try)` second backoff across endpoints up to
/// 12 times before skipping; "too big" responses (HTTP 504 or a 200 JSON `remark` containing
/// "runtime error") fetch the area bounding box once and split into four quarters recursively up to
/// `max_split_depth`. Every successful response is cached by query hash under `osm-cache/`.
pub fn osm_source(
    job_dir: &Path,
    areas: Vec<String>,
    select: String,
    endpoints: Option<Vec<String>>,
    min_interval_secs: Option<u64>,
    max_split_depth: Option<u32>,
    limit: Option<u64>,
) -> Result<FrameIter, FrameError> {
    osm_source_with_sleep(
        job_dir,
        areas,
        select,
        endpoints,
        min_interval_secs,
        max_split_depth,
        limit,
        std::thread::sleep,
    )
}

#[allow(clippy::too_many_arguments)]
fn osm_source_with_sleep(
    job_dir: &Path,
    areas: Vec<String>,
    select: String,
    endpoints: Option<Vec<String>>,
    min_interval_secs: Option<u64>,
    max_split_depth: Option<u32>,
    limit: Option<u64>,
    sleep_fn: SleepFn,
) -> Result<FrameIter, FrameError> {
    if areas.is_empty() {
        return Err(FrameError::Input(
            "at least one OSM area is required".to_string(),
        ));
    }

    let mut tasks = VecDeque::new();
    for area in areas {
        let Some((k, v)) = area.split_once('=') else {
            return Err(FrameError::Input(format!(
                "invalid OSM area '{area}', expected key=value"
            )));
        };
        let key = k.trim().to_string();
        let val = v.trim().to_string();
        if key.is_empty() || val.is_empty() {
            return Err(FrameError::Input(format!(
                "invalid OSM area '{area}', expected non-empty key=value"
            )));
        }
        tasks.push_back(OsmTask {
            area_label: area,
            key,
            val,
            bbox: None,
            depth: 0,
        });
    }

    let endpoints = match endpoints {
        Some(eps) if !eps.is_empty() => eps,
        _ => vec![DEFAULT_OVERPASS_ENDPOINT.to_string()],
    };
    let min_interval = Duration::from_secs(min_interval_secs.unwrap_or(DEFAULT_OSM_INTERVAL_SECS));
    let max_split_depth = max_split_depth.unwrap_or(DEFAULT_OSM_MAX_SPLIT_DEPTH);
    let cache_dir = job_dir.join("osm-cache");
    let skipped_path = job_dir.join("osm-skipped.txt");
    let http = Http::new(
        "NosyJackdaw/0.1 (+https://github.com/NDcompany/NosyJackdaw)",
        Duration::from_secs(15),
        Duration::from_secs(210),
    );

    Ok(Box::new(OsmSourceIter {
        http,
        select: select.trim().trim_end_matches(';').to_string(),
        endpoints,
        endpoint_idx: 0,
        min_interval,
        last_request: None,
        max_split_depth,
        cache_dir,
        skipped_path,
        sleep_fn,
        tasks,
        pending: VecDeque::new(),
        seen_hosts: HashSet::new(),
        limit,
        yielded: 0,
        done: false,
    }))
}

struct OsmSourceIter {
    http: Http,
    select: String,
    endpoints: Vec<String>,
    endpoint_idx: usize,
    min_interval: Duration,
    last_request: Option<Instant>,
    max_split_depth: u32,
    cache_dir: PathBuf,
    skipped_path: PathBuf,
    sleep_fn: SleepFn,
    tasks: VecDeque<OsmTask>,
    pending: VecDeque<FrameEntry>,
    seen_hosts: HashSet<String>,
    limit: Option<u64>,
    yielded: u64,
    done: bool,
}

enum QueryOutcome {
    Ok(Vec<u8>),
    TooBig(String),
    Skipped(String),
}

impl OsmSourceIter {
    fn pace(&mut self) {
        if self.min_interval.is_zero() {
            return;
        }
        if let Some(last) = self.last_request {
            let elapsed = last.elapsed();
            if elapsed < self.min_interval {
                (self.sleep_fn)(self.min_interval - elapsed);
            }
        }
    }

    fn cache_path(&self, query: &str) -> PathBuf {
        let digest = Sha256::digest(query.as_bytes());
        let mut hex = String::with_capacity(16);
        for b in &digest[..8] {
            hex.push_str(&format!("{b:02x}"));
        }
        self.cache_dir.join(format!("{hex}.json"))
    }

    fn run_query_cached(&mut self, query: &str) -> Result<QueryOutcome, FrameError> {
        let cache_file = self.cache_path(query);
        if cache_file.is_file() {
            let bytes = fs::read(&cache_file)?;
            return Ok(QueryOutcome::Ok(bytes));
        }

        let mut transient_failures: u32 = 0;
        loop {
            self.pace();
            let endpoint = self.endpoints[self.endpoint_idx].clone();
            let result = self.http.post_form(&endpoint, &[("data", query)]);
            self.last_request = Some(Instant::now());

            match result {
                Ok(HttpResponse {
                    status: 200, body, ..
                }) => {
                    if let Some(remark) = extract_runtime_remark(&body) {
                        return Ok(QueryOutcome::TooBig(remark));
                    }
                    fs::create_dir_all(&self.cache_dir)?;
                    fs::write(&cache_file, &body)?;
                    return Ok(QueryOutcome::Ok(body));
                }
                Ok(HttpResponse { status: 504, .. }) => {
                    return Ok(QueryOutcome::TooBig("http 504".to_string()));
                }
                Ok(HttpResponse {
                    status: status @ (429 | 502 | 503),
                    ..
                }) => {
                    transient_failures += 1;
                    if transient_failures >= OSM_MAX_TRANSIENT_FAILURES {
                        return Ok(QueryOutcome::Skipped(format!(
                            "http {status} after {transient_failures} attempts"
                        )));
                    }
                    self.backoff_and_rotate(transient_failures);
                }
                Ok(HttpResponse { status, .. }) => {
                    return Ok(QueryOutcome::Skipped(format!("http {status}")));
                }
                Err(err) if err.is_transient() => {
                    transient_failures += 1;
                    if transient_failures >= OSM_MAX_TRANSIENT_FAILURES {
                        return Ok(QueryOutcome::Skipped(format!(
                            "{err} after {transient_failures} attempts"
                        )));
                    }
                    self.backoff_and_rotate(transient_failures);
                }
                Err(err) => {
                    return Ok(QueryOutcome::Skipped(err.to_string()));
                }
            }
        }
    }

    fn backoff_and_rotate(&mut self, attempt: u32) {
        let secs = u64::from(attempt).saturating_mul(60).min(900);
        (self.sleep_fn)(Duration::from_secs(secs));
        self.endpoint_idx = (self.endpoint_idx + 1) % self.endpoints.len();
    }

    fn record_skipped(
        &self,
        area: &str,
        bbox: Option<Bbox>,
        reason: &str,
    ) -> Result<(), FrameError> {
        if let Some(parent) = self.skipped_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.skipped_path)?;
        match bbox {
            Some(b) => writeln!(f, "{area}\t{}\t{reason}", b.format_overpass())?,
            None => writeln!(f, "{area}\t-\t{reason}")?,
        }
        Ok(())
    }

    fn fetch_area_bbox(
        &mut self,
        key: &str,
        val: &str,
    ) -> Result<Result<Bbox, String>, FrameError> {
        let query = format!("[out:json];rel[\"{key}\"=\"{val}\"];out bb;");
        match self.run_query_cached(&query)? {
            QueryOutcome::Ok(bytes) => {
                let parsed: OverpassResponse = serde_json::from_slice(&bytes)
                    .map_err(|e| FrameError::Input(format!("invalid Overpass bbox JSON: {e}")))?;
                let mut combined: Option<Bbox> = None;
                for elem in parsed.elements {
                    if let Some(b) = elem.bounds {
                        combined = Some(match combined {
                            None => Bbox {
                                south: b.minlat,
                                west: b.minlon,
                                north: b.maxlat,
                                east: b.maxlon,
                            },
                            Some(cur) => Bbox {
                                south: cur.south.min(b.minlat),
                                west: cur.west.min(b.minlon),
                                north: cur.north.max(b.maxlat),
                                east: cur.east.max(b.maxlon),
                            },
                        });
                    }
                }
                match combined {
                    Some(b) => Ok(Ok(b)),
                    None => Ok(Err(
                        "missing bounding box in Overpass relation response".to_string()
                    )),
                }
            }
            QueryOutcome::TooBig(reason) | QueryOutcome::Skipped(reason) => {
                Ok(Err(format!("bbox lookup failed: {reason}")))
            }
        }
    }

    fn build_select_query(&self, task: &OsmTask) -> String {
        let bbox_suffix = match task.bbox {
            Some(b) => b.format_overpass(),
            None => String::new(),
        };
        format!(
            "[out:json][timeout:180];area[\"{}\"=\"{}\"]->.a;{}{};out tags;",
            task.key, task.val, self.select, bbox_suffix
        )
    }

    fn fill_next(&mut self) -> Result<bool, FrameError> {
        while let Some(task) = self.tasks.pop_front() {
            let query = self.build_select_query(&task);
            match self.run_query_cached(&query)? {
                QueryOutcome::Ok(bytes) => {
                    let parsed: OverpassResponse = serde_json::from_slice(&bytes)
                        .map_err(|e| FrameError::Input(format!("invalid Overpass JSON: {e}")))?;
                    for elem in parsed.elements {
                        let Some(tags) = elem.tags else {
                            continue;
                        };
                        let Some(host) = extract_osm_host(&tags) else {
                            continue;
                        };
                        if is_dropped_social_host(&host) {
                            continue;
                        }
                        if self.seen_hosts.insert(host.clone()) {
                            self.pending.push_back(FrameEntry {
                                host,
                                label: Some(task.area_label.clone()),
                            });
                        }
                    }
                    if !self.pending.is_empty() {
                        return Ok(true);
                    }
                }
                QueryOutcome::TooBig(reason) => {
                    if task.depth == 0 {
                        match self.fetch_area_bbox(&task.key, &task.val)? {
                            Ok(bbox) => {
                                if self.max_split_depth == 0 {
                                    self.record_skipped(&task.area_label, Some(bbox), &reason)?;
                                } else {
                                    for q in bbox.quarters().into_iter().rev() {
                                        self.tasks.push_front(OsmTask {
                                            area_label: task.area_label.clone(),
                                            key: task.key.clone(),
                                            val: task.val.clone(),
                                            bbox: Some(q),
                                            depth: 1,
                                        });
                                    }
                                }
                            }
                            Err(bbox_err) => {
                                self.record_skipped(&task.area_label, None, &bbox_err)?;
                            }
                        }
                    } else if task.depth < self.max_split_depth {
                        if let Some(bbox) = task.bbox {
                            for q in bbox.quarters().into_iter().rev() {
                                self.tasks.push_front(OsmTask {
                                    area_label: task.area_label.clone(),
                                    key: task.key.clone(),
                                    val: task.val.clone(),
                                    bbox: Some(q),
                                    depth: task.depth + 1,
                                });
                            }
                        }
                    } else {
                        self.record_skipped(
                            &task.area_label,
                            task.bbox,
                            &format!("{reason} at max split depth {}", self.max_split_depth),
                        )?;
                    }
                }
                QueryOutcome::Skipped(reason) => {
                    self.record_skipped(&task.area_label, task.bbox, &reason)?;
                }
            }
        }
        Ok(false)
    }
}

impl Iterator for OsmSourceIter {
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
            if let Some(entry) = self.pending.pop_front() {
                self.yielded += 1;
                return Some(Ok(entry));
            }

            match self.fill_next() {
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

fn extract_runtime_remark(body: &[u8]) -> Option<String> {
    #[derive(Deserialize)]
    struct RemarkOnly {
        #[serde(default)]
        remark: Option<String>,
    }
    let parsed: RemarkOnly = serde_json::from_slice(body).ok()?;
    let remark = parsed.remark?;
    if remark.to_lowercase().contains("runtime error") {
        Some(remark)
    } else {
        None
    }
}

fn extract_osm_host(tags: &serde_json::Map<String, serde_json::Value>) -> Option<String> {
    for key in ["website", "contact:website", "url"] {
        let Some(val) = tags.get(key).and_then(|v| v.as_str()) else {
            continue;
        };
        let Some(first) = val.split(';').map(str::trim).find(|s| !s.is_empty()) else {
            continue;
        };
        let candidate = if first.contains("://") {
            first.to_string()
        } else {
            format!("https://{first}")
        };
        if let Some(host) = normalize_host(&candidate) {
            return Some(host);
        }
    }
    None
}

fn is_dropped_social_host(host: &str) -> bool {
    const EXACT_OR_SUBDOMAIN: &[&str] = &["x.com", "linktr.ee", "goo.gl", "wa.me", "t.me"];
    const BRAND_LABELS: &[&str] = &[
        "facebook",
        "instagram",
        "twitter",
        "tiktok",
        "youtube",
        "google",
        "whatsapp",
        "yelp",
        "tripadvisor",
        "amazon",
        "etsy",
        "ebay",
        "pinterest",
        "linkedin",
        "wikipedia",
    ];

    if EXACT_OR_SUBDOMAIN
        .iter()
        .any(|d| host == *d || host.ends_with(&format!(".{d}")))
    {
        return true;
    }

    host.split('.').any(|label| BRAND_LABELS.contains(&label))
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

        let all: Vec<FrameEntry> = file_source(&path, None, None)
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

        let limited: Vec<FrameEntry> = file_source(&path, Some(2), None)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(limited.len(), 2);

        std::fs::write(&path, "a.com\tFR\tspa,dentist\nb.com\tNL\nc.com\tUS\t \n").unwrap();
        let labels: Vec<(String, Option<String>)> = file_source(&path, None, Some(3))
            .unwrap()
            .map(|r| r.map(|e| (e.host, e.label)).unwrap())
            .collect();
        assert_eq!(
            labels,
            vec![
                ("a.com".into(), Some("spa,dentist".into())),
                ("b.com".into(), None),
                ("c.com".into(), None),
            ]
        );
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

    fn no_sleep(_: Duration) {}

    fn form_data_param(body: &str) -> String {
        for pair in body.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                if k == "data" {
                    return percent_decode(v);
                }
            }
        }
        String::new()
    }

    fn percent_decode(s: &str) -> String {
        let bytes = s.as_bytes();
        let mut out = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            match bytes[i] {
                b'+' => {
                    out.push(b' ');
                    i += 1;
                }
                b'%' if i + 2 < bytes.len() => {
                    let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                    if let Ok(val) = u8::from_str_radix(hex, 16) {
                        out.push(val);
                        i += 3;
                    } else {
                        out.push(bytes[i]);
                        i += 1;
                    }
                }
                b => {
                    out.push(b);
                    i += 1;
                }
            }
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    fn spawn_overpass_mock<F>(handler: F) -> (String, std::thread::JoinHandle<()>)
    where
        F: Fn(usize, &str) -> Option<(u16, String)> + Send + 'static,
    {
        let server = tiny_http::Server::http("127.0.0.1:0").expect("start overpass mock");
        let addr = server.server_addr().to_ip().expect("mock addr");
        let url = format!("http://{addr}/api/interpreter");
        let handle = std::thread::spawn(move || {
            let mut idx = 0usize;
            while let Ok(mut req) = server.recv() {
                let mut body = String::new();
                let _ = req.as_reader().read_to_string(&mut body);
                let query = form_data_param(&body);
                match handler(idx, &query) {
                    Some((status, resp_body)) => {
                        let resp = tiny_http::Response::from_string(resp_body)
                            .with_status_code(tiny_http::StatusCode(status));
                        let _ = req.respond(resp);
                    }
                    None => {
                        drop(req);
                    }
                }
                idx += 1;
            }
        });
        (url, handle)
    }

    #[test]
    fn osm_area_extracts_hosts_drops_social_and_splits_semicolons() {
        let dir = tempdir().unwrap();
        let (url, _handle) = spawn_overpass_mock(|_idx, _query| {
            let json = r#"{
                "elements": [
                    {"tags": {"website": "https://shop1.example.com/home; https://shop2.example.com"}},
                    {"tags": {"contact:website": "shop3.example.org/cbd"}},
                    {"tags": {"url": "https://www.facebook.com/myshop"}},
                    {"tags": {"website": "https://x.com/myshop"}},
                    {"tags": {"website": "https://linktr.ee/myshop"}},
                    {"tags": {"website": "https://SHOP1.example.com/other"}}
                ]
            }"#;
            Some((200, json.to_string()))
        });

        let entries: Vec<FrameEntry> = osm_source_with_sleep(
            dir.path(),
            vec!["ISO3166-1=GB".to_string()],
            "nwr(area.a)[\"shop\"=\"cbd\"]".to_string(),
            Some(vec![url]),
            Some(0),
            Some(4),
            None,
            no_sleep,
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();

        assert_eq!(
            entries,
            vec![
                FrameEntry {
                    host: "shop1.example.com".to_string(),
                    label: Some("ISO3166-1=GB".to_string()),
                },
                FrameEntry {
                    host: "shop3.example.org".to_string(),
                    label: Some("ISO3166-1=GB".to_string()),
                },
            ]
        );
    }

    #[test]
    fn osm_504_splits_bbox_into_quarters_recursively_and_dedups() {
        let dir = tempdir().unwrap();
        let (url, _handle) = spawn_overpass_mock(|_idx, query| {
            if query.contains("out bb;") {
                return Some((
                    200,
                    r#"{"elements":[{"bounds":{"minlat":0.0,"minlon":0.0,"maxlat":4.0,"maxlon":4.0}}]}"#
                        .to_string(),
                ));
            }
            if query.contains("(0,0,2,2)") {
                return Some((504, "timeout".to_string()));
            }
            if query.contains("(0,0,1,1)") {
                return Some((
                    200,
                    r#"{"elements":[{"tags":{"website":"https://sub1.example.com"}},{"tags":{"website":"https://shared.example.com"}}]}"#
                        .to_string(),
                ));
            }
            if query.contains("(2,2,4,4)") {
                return Some((
                    200,
                    r#"{"elements":[{"tags":{"website":"https://shared.example.com"}},{"tags":{"website":"https://ne.example.com"}}]}"#
                        .to_string(),
                ));
            }
            if query.contains("(") && query.contains(",") {
                return Some((200, r#"{"elements":[]}"#.to_string()));
            }
            Some((504, "timeout".to_string()))
        });

        let entries: Vec<FrameEntry> = osm_source_with_sleep(
            dir.path(),
            vec!["ISO3166-1=GB".to_string()],
            "nwr(area.a)[\"shop\"=\"cbd\"]".to_string(),
            Some(vec![url]),
            Some(0),
            Some(4),
            None,
            no_sleep,
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();

        let hosts: Vec<String> = entries.into_iter().map(|e| e.host).collect();
        assert_eq!(
            hosts,
            vec!["sub1.example.com", "shared.example.com", "ne.example.com",]
        );
    }

    #[test]
    fn osm_transient_failures_retry_and_skip_after_12() {
        use std::io::Read as _;
        use std::net::TcpListener;

        let dir = tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind raw mock");
        let addr = listener.local_addr().expect("raw mock addr");
        let url_ok = format!("http://{addr}/api/interpreter");
        let _h1 = std::thread::spawn(move || {
            // Spare accepts: a reset can make the client connect again before the 200.
            for idx in 0..10 {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                if idx == 1 {
                    drop(stream);
                    continue;
                }
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf);
                let resp = if idx == 0 {
                    "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\nConnection: close\r\n\r\nbusy".to_string()
                } else {
                    let body =
                        r#"{"elements":[{"tags":{"website":"https://recovered.example.com"}}]}"#;
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                };
                let _ = stream.write_all(resp.as_bytes());
            }
        });

        let entries: Vec<FrameEntry> = osm_source_with_sleep(
            dir.path(),
            vec!["ISO3166-1=GB".to_string()],
            "nwr(area.a)[\"shop\"=\"cbd\"]".to_string(),
            Some(vec![url_ok]),
            Some(0),
            Some(4),
            None,
            no_sleep,
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].host, "recovered.example.com");

        let dir_skip = tempdir().unwrap();
        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count_clone = std::sync::Arc::clone(&call_count);
        let (url_fail, _h2) = spawn_overpass_mock(move |_idx, _query| {
            count_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Some((503, "always busy".to_string()))
        });

        let skipped_entries: Vec<FrameEntry> = osm_source_with_sleep(
            dir_skip.path(),
            vec!["ISO3166-1=FR".to_string()],
            "nwr(area.a)[\"shop\"=\"cbd\"]".to_string(),
            Some(vec![url_fail]),
            Some(0),
            Some(4),
            None,
            no_sleep,
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
        assert!(skipped_entries.is_empty());
        assert_eq!(call_count.load(std::sync::atomic::Ordering::SeqCst), 12);

        let skipped_txt = fs::read_to_string(dir_skip.path().join("osm-skipped.txt")).unwrap();
        assert!(skipped_txt.contains("ISO3166-1=FR"));
        assert!(skipped_txt.contains("http 503"));
    }

    #[test]
    fn osm_rerun_uses_cache_without_requests() {
        let dir = tempdir().unwrap();
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits_clone = std::sync::Arc::clone(&hits);
        let (url, _handle) = spawn_overpass_mock(move |_idx, _query| {
            hits_clone.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Some((
                200,
                r#"{"elements":[{"tags":{"website":"https://cached.example.com"}}]}"#.to_string(),
            ))
        });

        let first: Vec<FrameEntry> = osm_source_with_sleep(
            dir.path(),
            vec!["ISO3166-1=GB".to_string()],
            "nwr(area.a)[\"shop\"=\"cbd\"]".to_string(),
            Some(vec![url.clone()]),
            Some(0),
            Some(4),
            None,
            no_sleep,
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
        assert_eq!(first.len(), 1);
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);

        let second: Vec<FrameEntry> = osm_source_with_sleep(
            dir.path(),
            vec!["ISO3166-1=GB".to_string()],
            "nwr(area.a)[\"shop\"=\"cbd\"]".to_string(),
            Some(vec![url]),
            Some(0),
            Some(4),
            None,
            no_sleep,
        )
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
        assert_eq!(second, first);
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
}
