//! List API frame source: page through a package or repository API that caps how much one query
//! may list, splitting the query's range in half until each part fits under the cap. Learned on
//! the 2026-12 ScriptXeno studies (ecosyste.ms serves `page` only up to 100; search APIs stop at
//! 1,000 results).

use std::collections::{HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use flate2::write::GzEncoder;
use sha2::{Digest, Sha256};

use super::sources::{FrameIter, SleepFn};
use super::{normalize_host, FrameEntry, FrameError};
use crate::net::{Http, HttpResponse};

const MAX_TRIES: u32 = 12;

/// One end of a range: a day (days since 1970-01-01) or an integer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bound {
    /// A date, `YYYY-MM-DD` in the job file.
    Day(i64),
    /// A plain integer.
    Int(i64),
}

impl Bound {
    /// Parse `YYYY-MM-DD` as a day, anything else as an integer.
    pub fn parse(s: &str) -> Option<Self> {
        let s = s.trim();
        let p: Vec<&str> = s.split('-').collect();
        if p.len() == 3 && p[0].len() == 4 && p[1].len() == 2 && p[2].len() == 2 {
            let n = |x: &str| x.parse::<i64>().ok();
            let (y, m, d) = (n(p[0])?, n(p[1])?, n(p[2])?);
            if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
                return None;
            }
            return Some(Self::Day(crate::queue::sched::days_from_civil(y, m, d)));
        }
        s.parse().ok().map(Self::Int)
    }

    fn value(self) -> i64 {
        match self {
            Self::Day(v) | Self::Int(v) => v,
        }
    }

    fn with(self, v: i64) -> Self {
        match self {
            Self::Day(_) => Self::Day(v),
            Self::Int(_) => Self::Int(v),
        }
    }

    /// The text put into the URL.
    pub fn show(self) -> String {
        match self {
            Self::Int(v) => v.to_string(),
            Self::Day(z) => {
                // civil_from_days (H. Hinnant)
                let z = z + 719_468;
                let era = z.div_euclid(146_097);
                let doe = z.rem_euclid(146_097);
                let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
                let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
                let mp = (5 * doy + 2) / 153;
                let d = doy - (153 * mp + 2) / 5 + 1;
                let m = if mp < 10 { mp + 3 } else { mp - 9 };
                let y = yoe + era * 400 + i64::from(m <= 2);
                format!("{y:04}-{m:02}-{d:02}")
            }
        }
    }
}

/// Parse a job's `range`: two values of the same kind with the first below the second.
pub fn parse_range(range: &[String]) -> Result<(Bound, Bound), String> {
    let [lo, hi] = range else {
        return Err("frame.range must hold two values".to_string());
    };
    match (Bound::parse(lo), Bound::parse(hi)) {
        (Some(a @ Bound::Day(_)), Some(b @ Bound::Day(_)))
        | (Some(a @ Bound::Int(_)), Some(b @ Bound::Int(_)))
            if a.value() < b.value() =>
        {
            Ok((a, b))
        }
        _ => Err(
            "frame.range must be two dates (YYYY-MM-DD) or two integers, the first lower"
                .to_string(),
        ),
    }
}

/// Halves of a range: `[lo, mid]` and `[mid + 1, hi]`, or `None` when it is one day or value.
fn halves(lo: Bound, hi: Bound) -> Option<((Bound, Bound), (Bound, Bound))> {
    let (a, b) = (lo.value(), hi.value());
    if a >= b {
        return None;
    }
    let mid = a + (b - a) / 2;
    Some(((lo, lo.with(mid)), (lo.with(mid + 1), hi)))
}

/// Settings of a list API source, from the job's `[frame]`.
#[derive(Debug, Clone)]
pub struct ListApi {
    /// URL with `{lo}`, `{hi}` (or `{hi_next}`, the day or value after `hi`, for APIs whose upper
    /// bound is exclusive, such as `created_before`), `{page}` and optionally `{per_page}`.
    pub url: String,
    /// Range searched, both ends included.
    pub range: (Bound, Bound),
    /// Items per page asked for.
    pub per_page: u64,
    /// Last page number the API serves.
    pub max_page: u64,
    /// JSON pointer to the item array in each answer (`/` for the answer itself).
    pub items: String,
    /// JSON pointer, inside an item, to the URL or host.
    pub url_field: String,
    /// Optional JSON pointer to a label.
    pub label_field: Option<String>,
    /// Pause between requests.
    pub min_interval: Duration,
}

/// Stream frame entries from a list API, caching answers under `job_dir`.
pub fn list_api_source(job_dir: &Path, cfg: ListApi) -> Result<FrameIter, FrameError> {
    list_api_source_with_sleep(job_dir, cfg, std::thread::sleep)
}

pub(super) fn list_api_source_with_sleep(
    job_dir: &Path,
    cfg: ListApi,
    sleep: SleepFn,
) -> Result<FrameIter, FrameError> {
    fs::create_dir_all(job_dir)?;
    let items = File::create(job_dir.join("list-api-items.ndjson.gz"))?;
    let capped = job_dir.join("list-api-capped.txt");
    if capped.exists() {
        fs::remove_file(&capped)?;
    }
    Ok(Box::new(ListApiIter {
        http: Http::new(
            "NosyJackdaw/0.1 (+https://github.com/NDcompany/NosyJackdaw)",
            Duration::from_secs(15),
            Duration::from_secs(120),
        ),
        stack: vec![cfg.range],
        cfg,
        sleep,
        last: None,
        out: VecDeque::new(),
        seen: HashSet::new(),
        items: Some(GzEncoder::new(
            BufWriter::new(items),
            flate2::Compression::default(),
        )),
        capped,
        cache_dir: job_dir.join("list-api-cache"),
    }))
}

struct ListApiIter {
    cfg: ListApi,
    http: Http,
    sleep: SleepFn,
    last: Option<Instant>,
    stack: Vec<(Bound, Bound)>,
    out: VecDeque<FrameEntry>,
    seen: HashSet<String>,
    items: Option<GzEncoder<BufWriter<File>>>,
    capped: PathBuf,
    cache_dir: PathBuf,
}

impl ListApiIter {
    fn get(&mut self, url: &str) -> Result<Vec<u8>, FrameError> {
        let hex: String = Sha256::digest(url.as_bytes())[..8]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let cache = self.cache_dir.join(format!("{hex}.json"));
        if cache.is_file() {
            return Ok(fs::read(cache)?);
        }
        for attempt in 1..=MAX_TRIES {
            if let Some(last) = self.last {
                if let Some(wait) = self.cfg.min_interval.checked_sub(last.elapsed()) {
                    (self.sleep)(wait);
                }
            }
            let res = self.http.get(url);
            self.last = Some(Instant::now());
            let why = match res {
                Ok(HttpResponse {
                    status: 200, body, ..
                }) => {
                    fs::create_dir_all(&self.cache_dir)?;
                    fs::write(&cache, &body)?;
                    return Ok(body);
                }
                Ok(HttpResponse {
                    status: s @ (429 | 502 | 503 | 504),
                    ..
                }) => format!("http {s}"),
                Ok(HttpResponse { status, .. }) => {
                    return Err(FrameError::Input(format!("{url}: http {status}")))
                }
                Err(e) if e.is_transient() => e.to_string(),
                Err(e) => return Err(FrameError::Input(format!("{url}: {e}"))),
            };
            if attempt == MAX_TRIES {
                return Err(FrameError::Input(format!(
                    "{url}: {why} after {MAX_TRIES} tries (rerun to resume: answers so far are cached)"
                )));
            }
            (self.sleep)(
                Duration::from_secs(60 * u64::from(attempt)).min(Duration::from_secs(900)),
            );
        }
        unreachable!("the loop returns on its last try")
    }

    /// Fetch one range; a full last page splits it and pushes the halves instead.
    fn range(&mut self, lo: Bound, hi: Bound) -> Result<(), FrameError> {
        let mut got = Vec::new();
        for page in 1..=self.cfg.max_page {
            let url = self
                .cfg
                .url
                .replace("{lo}", &lo.show())
                .replace("{hi_next}", &hi.with(hi.value() + 1).show())
                .replace("{hi}", &hi.show())
                .replace("{page}", &page.to_string())
                .replace("{per_page}", &self.cfg.per_page.to_string());
            let body = self.get(&url)?;
            let v: serde_json::Value = serde_json::from_slice(&body)
                .map_err(|e| FrameError::Input(format!("{url}: {e}")))?;
            let ptr = if self.cfg.items == "/" {
                ""
            } else {
                &self.cfg.items
            };
            let Some(serde_json::Value::Array(list)) = v.pointer(ptr).cloned() else {
                return Err(FrameError::Input(format!(
                    "{url}: no item array at {}",
                    self.cfg.items
                )));
            };
            let n = list.len() as u64;
            got.extend(list);
            if n < self.cfg.per_page {
                break;
            }
            if page == self.cfg.max_page {
                if let Some((a, b)) = halves(lo, hi) {
                    self.stack.push(b);
                    self.stack.push(a);
                    return Ok(());
                }
                let mut f = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&self.capped)?;
                writeln!(f, "{}\t{}\tkept {} items", lo.show(), hi.show(), got.len())?;
            }
        }
        for item in got {
            if let Some(w) = self.items.as_mut() {
                writeln!(w, "{item}")?;
            }
            let field = |p: &str| match item.pointer(p) {
                Some(serde_json::Value::String(s)) => Some(s.trim().to_string()),
                Some(serde_json::Value::Null) | None => None,
                Some(other) => Some(other.to_string()),
            };
            let Some(host) = field(&self.cfg.url_field).and_then(|u| normalize_host(&u)) else {
                continue;
            };
            if self.seen.insert(host.clone()) {
                let label = self.cfg.label_field.as_deref().and_then(field);
                self.out.push_back(FrameEntry { host, label });
            }
        }
        Ok(())
    }
}

impl Iterator for ListApiIter {
    type Item = Result<FrameEntry, FrameError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(e) = self.out.pop_front() {
                return Some(Ok(e));
            }
            let Some((lo, hi)) = self.stack.pop() else {
                let w = self.items.take()?;
                return w
                    .finish()
                    .and_then(|mut b| b.flush())
                    .err()
                    .map(|e| Err(e.into()));
            };
            if let Err(e) = self.range(lo, hi) {
                self.stack.clear();
                self.items = None;
                return Some(Err(e));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    fn no_sleep(_: Duration) {}

    fn arg(url: &str, k: &str) -> i64 {
        url.split(['?', '&'])
            .find_map(|p| p.strip_prefix(&format!("{k}=")))
            .unwrap()
            .parse()
            .unwrap()
    }

    /// Items 0..10 plus four more at value 7; two per page, two pages at most.
    fn mock() -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_ip().unwrap();
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let h = hits.clone();
        std::thread::spawn(move || {
            let mut data: Vec<(i64, String)> = (0..10)
                .map(|v| (v, format!("https://h{v}.example.com/")))
                .collect();
            data.extend((0..4).map(|i| (7, format!("dup{i}.example.com"))));
            data.sort();
            while let Ok(req) = server.recv() {
                h.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let u = req.url().to_string();
                let (lo, hi, page, per) = (
                    arg(&u, "lo"),
                    arg(&u, "hi"),
                    arg(&u, "page"),
                    arg(&u, "per"),
                );
                let rows: Vec<String> = data
                    .iter()
                    .filter(|(v, _)| (lo..=hi).contains(v))
                    .skip(((page - 1) * per) as usize)
                    .take(per as usize)
                    .map(|(v, home)| format!(r#"{{"v":{v},"homepage":"{home}","name":"n{v}"}}"#))
                    .collect();
                let _ = req.respond(tiny_http::Response::from_string(format!(
                    r#"{{"items":[{}]}}"#,
                    rows.join(",")
                )));
            }
        });
        (
            format!("http://{addr}/list?lo={{lo}}&hi={{hi}}&page={{page}}&per={{per_page}}"),
            hits,
        )
    }

    fn cfg(url: &str) -> ListApi {
        ListApi {
            url: url.to_string(),
            range: parse_range(&["0".into(), "9".into()]).unwrap(),
            per_page: 2,
            max_page: 2,
            items: "/items".into(),
            url_field: "/homepage".into(),
            label_field: Some("/name".into()),
            min_interval: Duration::ZERO,
        }
    }

    #[test]
    fn splits_full_ranges_caps_unsplittable_ones_and_caches() {
        let dir = tempfile::tempdir().unwrap();
        let (url, hits) = mock();
        let run = || {
            list_api_source_with_sleep(dir.path(), cfg(&url), no_sleep)
                .unwrap()
                .map(|r| r.unwrap())
                .collect::<Vec<_>>()
        };
        let got = run();
        let hosts: HashSet<String> = got.iter().map(|e| e.host.clone()).collect();
        // Value 7 has five items and two pages of two: its range cannot split, so four are kept
        // (the four dup hosts sort first) and h7 is lost, as the capped list says.
        assert_eq!(hosts.len(), 13);
        assert!(hosts.contains("h0.example.com") && hosts.contains("h9.example.com"));
        assert!(!hosts.contains("h7.example.com"));
        assert_eq!(got[0].label.as_deref(), Some("n0"));
        let capped = fs::read_to_string(dir.path().join("list-api-capped.txt")).unwrap();
        assert_eq!(capped.trim(), "7\t7\tkept 4 items");
        let mut text = String::new();
        flate2::read::GzDecoder::new(
            File::open(dir.path().join("list-api-items.ndjson.gz")).unwrap(),
        )
        .read_to_string(&mut text)
        .unwrap();
        assert_eq!(text.lines().count(), 13);

        let before = hits.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(run().len(), got.len());
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), before);
    }

    #[test]
    fn date_ranges_parse_split_and_print() {
        let (lo, hi) = parse_range(&["2026-01-01".into(), "2026-01-04".into()]).unwrap();
        let ((a, b), (c, d)) = halves(lo, hi).unwrap();
        assert_eq!(
            [a, b, c, d].map(Bound::show),
            ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"]
        );
        assert_eq!(Bound::parse("2024-02-29").unwrap().show(), "2024-02-29");
        assert!(halves(lo, lo).is_none());
        assert!(parse_range(&["2026-01-01".into(), "5".into()]).is_err());
        assert!(parse_range(&["9".into(), "5".into()]).is_err());
    }
}
