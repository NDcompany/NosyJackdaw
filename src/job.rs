//! Job definition parsing and validation.

use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};

/// A complete NosyJackdaw research job definition.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Job {
    /// Unique kebab-case identifier for the job.
    pub id: String,
    /// Person or organization responsible for the job.
    pub owner: String,
    /// Research question this job answers.
    pub question: String,
    /// Resource profile for scheduling limits.
    pub resource_class: ResourceClass,
    /// Whether this job is permitted to use Common Crawl data.
    pub uses_common_crawl: bool,
    /// Number of days to retain job outputs, from 1 to 3650.
    pub retention_days: u32,
    /// Ordered pipeline stages to execute, starting with `frame`.
    pub stages: Vec<Stage>,
    /// Checks to run during the job.
    pub checks: Vec<String>,
    /// Input frame configuration.
    pub frame: Frame,
    /// Job schedule configuration.
    pub schedule: Schedule,
    /// Output directory and formats.
    pub output: Output,
    /// Optional human gate: stages from `before` on wait until `file` exists.
    #[serde(default)]
    pub gate: Option<Gate>,
}

/// A human sign-off the job waits for, such as a precision hand check (`handcheck score` writes
/// the file once every class passes). Until the file exists, `job run` stops before `before`,
/// exits with code 3 and the queue reports the job as waiting on a human.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Gate {
    /// File whose existence opens the gate, relative to the data directory or absolute.
    pub file: String,
    /// First stage that needs the gate open.
    pub before: Stage,
}

/// Resource consumption class of a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceClass {
    /// Lightweight job that may run daily.
    Light,
    /// Heavy job restricted to weekly or less frequent schedules.
    Heavy,
}

/// Pipeline stages supported by NosyJackdaw.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    /// Build the target domain frame.
    Frame,
    /// Fetch and inspect homepages.
    Homepage,
    /// Fetch and inspect key pages.
    KeyPages,
    /// Query DNS records.
    Dns,
    /// Inspect TLS certificates and configuration.
    Tls,
    /// Query historical Common Crawl data.
    History,
    /// Run analysis over collected data.
    Analyze,
    /// Render final reports.
    Report,
}

/// Input frame source configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Frame {
    /// Where the frame domains come from.
    pub source: FrameSource,
    /// Path to a domain list file when `source = "file"`.
    pub path: Option<String>,
    /// Past job ID when `source = "past_results"`.
    pub job: Option<String>,
    /// Path to Common Crawl selection rules when `source = "common_crawl"`.
    pub rules: Option<String>,
    /// OSM boundary area filters (`key=value`) when `source = "osm"`.
    pub areas: Option<Vec<String>>,
    /// Overpass QL selection statement containing `(area.a)` when `source = "osm"`.
    pub select: Option<String>,
    /// Optional Overpass API endpoint URLs when `source = "osm"`.
    pub endpoints: Option<Vec<String>>,
    /// Minimum interval in seconds between Overpass requests when `source = "osm"`.
    pub min_interval_secs: Option<u64>,
    /// Maximum quadtree split depth when an Overpass area query times out.
    pub max_split_depth: Option<u32>,
    /// Optional maximum number of targets to include.
    pub limit: Option<u64>,
    /// With `source = "file"`: lines are tab-separated, the host is column 1 and the label
    /// (candidate classes, comma-separated) is this column, counted from 1.
    pub label_column: Option<usize>,
    /// List API URL with `{lo}`, `{hi}`, `{page}` and optional `{per_page}` when `source = "list_api"`.
    pub url: Option<String>,
    /// Range searched by a list API: two dates (YYYY-MM-DD) or two integers.
    pub range: Option<Vec<String>>,
    /// Items per page asked of a list API (default 100).
    pub per_page: Option<u64>,
    /// Last page number a list API serves; a full last page splits the range in half.
    pub max_page: Option<u64>,
    /// JSON pointer to the item array of a list API answer (default `/`, the answer itself).
    pub items: Option<String>,
    /// JSON pointer, inside a list API item, to the URL or host that becomes the frame host.
    pub url_field: Option<String>,
    /// Optional JSON pointer, inside a list API item, to its label.
    pub label_field: Option<String>,
}

/// Supported sources for building a job's domain frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FrameSource {
    /// Read domains from a local file.
    File,
    /// Reuse domains from a previous job's results.
    PastResults,
    /// Select domains from Common Crawl using rules.
    CommonCrawl,
    /// Query OpenStreetMap via Overpass API.
    Osm,
    /// Page through a list API, splitting its range under the API's result cap.
    ListApi,
}

/// Schedule configuration for a job.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    /// How often the job runs.
    pub every: ScheduleEvery,
    /// Optional start date in YYYY-MM-DD format.
    pub start: Option<String>,
}

/// Supported recurrence intervals for a job schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleEvery {
    /// Run only when invoked manually.
    Manual,
    /// Run once per day.
    Daily,
    /// Run once per week.
    Weekly,
    /// Run once per month.
    Monthly,
    /// Run once per quarter.
    Quarterly,
}

/// Output configuration for a job.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Output {
    /// Relative output directory path.
    pub dir: String,
    /// Output formats to produce.
    pub formats: Vec<OutputFormat>,
}

/// Supported output file formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputFormat {
    /// Apache Parquet dataset.
    Parquet,
    /// Comma-separated values.
    Csv,
    /// HTML report.
    Html,
    /// Plain text summary.
    Text,
}

/// Errors returned when loading or parsing a job file.
#[derive(Debug)]
pub enum JobError {
    /// Reading the job file from disk failed.
    Io(std::io::Error),
    /// Parsing the TOML content failed.
    Parse(toml::de::Error),
}

impl fmt::Display for JobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JobError::Io(err) => write!(f, "failed to read job file: {err}"),
            JobError::Parse(err) => write!(f, "invalid TOML: {err}"),
        }
    }
}

impl std::error::Error for JobError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            JobError::Io(err) => Some(err),
            JobError::Parse(err) => Some(err),
        }
    }
}

impl From<std::io::Error> for JobError {
    fn from(err: std::io::Error) -> Self {
        JobError::Io(err)
    }
}

impl From<toml::de::Error> for JobError {
    fn from(err: toml::de::Error) -> Self {
        JobError::Parse(err)
    }
}

impl Job {
    /// Parse a job definition from a TOML string.
    pub fn from_toml(input: &str) -> Result<Self, JobError> {
        Ok(toml::from_str(input)?)
    }

    /// Load and parse a job definition from a file path.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, JobError> {
        let content = fs::read_to_string(path)?;
        Self::from_toml(&content)
    }

    /// Validate all fields and cross-field rules, returning all error messages.
    pub fn validate(&self) -> Vec<String> {
        let mut errors = Vec::new();

        if !is_kebab_id(&self.id) {
            errors.push(
                "id must be kebab-case (1 to 64 a-z, 0-9, '-', no leading/trailing '-')"
                    .to_string(),
            );
        }

        if self.owner.trim().is_empty() {
            errors.push("owner must not be empty".to_string());
        }

        if self.question.trim().is_empty() {
            errors.push("question must be non-empty".to_string());
        }

        if !(1..=3650).contains(&self.retention_days) {
            errors.push("retention_days must be between 1 and 3650".to_string());
        }

        self.validate_stages(&mut errors);
        self.validate_checks(&mut errors);
        self.validate_frame(&mut errors);
        self.validate_schedule(&mut errors);
        self.validate_output(&mut errors);

        errors
    }

    fn validate_stages(&self, errors: &mut Vec<String>) {
        if self.stages.is_empty() {
            errors.push("stages must not be empty".to_string());
            return;
        }

        if self.stages[0] != Stage::Frame {
            errors.push("stages must start with \"frame\"".to_string());
        }

        let mut seen = HashSet::new();
        for stage in &self.stages {
            if !seen.insert(*stage) {
                errors.push(format!("duplicate stage: {stage:?}"));
            }
        }

        if self.stages.contains(&Stage::History) && !self.uses_common_crawl {
            errors.push("stage \"history\" requires uses_common_crawl = true".to_string());
        }

        if let Some(gate) = &self.gate {
            if gate.before == Stage::Frame || !self.stages.contains(&gate.before) {
                errors
                    .push("gate.before must name a stage of this job other than frame".to_string());
            }
            if gate.file.trim().is_empty() {
                errors.push("gate.file must not be empty".to_string());
            }
        }
    }

    fn validate_checks(&self, errors: &mut Vec<String>) {
        if self.checks.is_empty() {
            errors.push("checks must not be empty".to_string());
            return;
        }

        let mut seen = HashSet::new();
        for check in &self.checks {
            if !is_kebab_id(check) {
                errors.push(format!("invalid check id '{check}': must be kebab-case"));
            }
            if !seen.insert(check.as_str()) {
                errors.push(format!("duplicate check: '{check}'"));
            }
        }
    }

    fn validate_frame(&self, errors: &mut Vec<String>) {
        match self.frame.source {
            FrameSource::File => {
                if self
                    .frame
                    .path
                    .as_deref()
                    .is_none_or(|p| p.trim().is_empty())
                {
                    errors.push("frame.path is required when frame.source = \"file\"".to_string());
                }
                if self.frame.job.is_some() {
                    errors
                        .push("frame.job must be absent when frame.source = \"file\"".to_string());
                }
                if self.frame.rules.is_some() {
                    errors.push(
                        "frame.rules must be absent when frame.source = \"file\"".to_string(),
                    );
                }
                self.reject_osm_fields("file", errors);
                if self.frame.label_column == Some(0) {
                    errors.push("frame.label_column counts from 1".to_string());
                }
            }
            FrameSource::PastResults => {
                match self.frame.job.as_deref() {
                    None => errors.push(
                        "frame.job is required when frame.source = \"past_results\"".to_string(),
                    ),
                    Some(job_id) if !is_kebab_id(job_id) => errors.push(format!(
                        "frame.job '{job_id}' must be a valid kebab-case job id"
                    )),
                    Some(_) => {}
                }
                if self.frame.path.is_some() {
                    errors.push(
                        "frame.path must be absent when frame.source = \"past_results\""
                            .to_string(),
                    );
                }
                if self.frame.rules.is_some() {
                    errors.push(
                        "frame.rules must be absent when frame.source = \"past_results\""
                            .to_string(),
                    );
                }
                self.reject_osm_fields("past_results", errors);
                if self.frame.label_column.is_some() {
                    errors.push(
                        "frame.label_column must be absent when frame.source = \"past_results\""
                            .to_string(),
                    );
                }
            }
            FrameSource::CommonCrawl => {
                if self
                    .frame
                    .rules
                    .as_deref()
                    .is_none_or(|r| r.trim().is_empty())
                {
                    errors.push(
                        "frame.rules is required when frame.source = \"common_crawl\"".to_string(),
                    );
                }
                if self.frame.path.is_some() {
                    errors.push(
                        "frame.path must be absent when frame.source = \"common_crawl\""
                            .to_string(),
                    );
                }
                if self.frame.job.is_some() {
                    errors.push(
                        "frame.job must be absent when frame.source = \"common_crawl\"".to_string(),
                    );
                }
                self.reject_osm_fields("common_crawl", errors);
                if self.frame.label_column.is_some() {
                    errors.push(
                        "frame.label_column must be absent when frame.source = \"common_crawl\""
                            .to_string(),
                    );
                }
                if !self.uses_common_crawl {
                    errors.push(
                        "frame.source = \"common_crawl\" requires uses_common_crawl = true"
                            .to_string(),
                    );
                }
            }
            FrameSource::ListApi => {
                match self.frame.url.as_deref() {
                    Some(u) if u.contains("{lo}") && u.contains("{hi") && u.contains("{page}") => {}
                    _ => errors.push(
                        "frame.url must hold {lo}, {hi} (or {hi_next}) and {page} when frame.source = \"list_api\""
                            .to_string(),
                    ),
                }
                if let Err(e) = crate::frame::list_api::parse_range(
                    self.frame.range.as_deref().unwrap_or_default(),
                ) {
                    errors.push(e);
                }
                if self.frame.url_field.is_none() {
                    errors.push(
                        "frame.url_field is required when frame.source = \"list_api\"".to_string(),
                    );
                }
                if self.frame.per_page == Some(0) || self.frame.max_page == Some(0) {
                    errors.push("frame.per_page and frame.max_page must be at least 1".to_string());
                }
            }
            FrameSource::Osm => {
                match self.frame.areas.as_deref() {
                    None | Some([]) => errors.push(
                        "frame.areas is required and must be non-empty when frame.source = \"osm\""
                            .to_string(),
                    ),
                    Some(areas) => {
                        for area in areas {
                            let valid = area
                                .split_once('=')
                                .is_some_and(|(k, v)| !k.trim().is_empty() && !v.trim().is_empty());
                            if !valid {
                                errors.push(format!(
                                    "frame.areas entry '{area}' must be a non-empty key=value"
                                ));
                            }
                        }
                    }
                }
                match self.frame.select.as_deref() {
                    None => errors
                        .push("frame.select is required when frame.source = \"osm\"".to_string()),
                    Some(sel) if sel.trim().is_empty() => errors.push(
                        "frame.select must not be empty when frame.source = \"osm\"".to_string(),
                    ),
                    Some(sel) if !sel.contains("(area.a)") => errors.push(
                        "frame.select must contain \"(area.a)\" when frame.source = \"osm\""
                            .to_string(),
                    ),
                    Some(_) => {}
                }
                if let Some(endpoints) = self.frame.endpoints.as_deref() {
                    if endpoints.is_empty() || endpoints.iter().any(|e| e.trim().is_empty()) {
                        errors.push(
                            "frame.endpoints must be non-empty and contain non-empty URLs"
                                .to_string(),
                        );
                    }
                }
                if self.frame.path.is_some() {
                    errors
                        .push("frame.path must be absent when frame.source = \"osm\"".to_string());
                }
                if self.frame.job.is_some() {
                    errors.push("frame.job must be absent when frame.source = \"osm\"".to_string());
                }
                if self.frame.rules.is_some() {
                    errors
                        .push("frame.rules must be absent when frame.source = \"osm\"".to_string());
                }
            }
        }

        if self.frame.limit == Some(0) {
            errors.push("frame.limit must be greater than 0".to_string());
        }
    }

    fn reject_osm_fields(&self, source_name: &str, errors: &mut Vec<String>) {
        if self.frame.areas.is_some() {
            errors.push(format!(
                "frame.areas must be absent when frame.source = \"{source_name}\""
            ));
        }
        if self.frame.select.is_some() {
            errors.push(format!(
                "frame.select must be absent when frame.source = \"{source_name}\""
            ));
        }
        if self.frame.endpoints.is_some() {
            errors.push(format!(
                "frame.endpoints must be absent when frame.source = \"{source_name}\""
            ));
        }
        if self.frame.min_interval_secs.is_some() {
            errors.push(format!(
                "frame.min_interval_secs must be absent when frame.source = \"{source_name}\""
            ));
        }
        if self.frame.max_split_depth.is_some() {
            errors.push(format!(
                "frame.max_split_depth must be absent when frame.source = \"{source_name}\""
            ));
        }
    }

    fn validate_schedule(&self, errors: &mut Vec<String>) {
        if self.resource_class == ResourceClass::Heavy
            && self.schedule.every == ScheduleEvery::Daily
        {
            errors.push("heavy jobs may run at most weekly".to_string());
        }

        if let Some(start) = &self.schedule.start {
            if !is_valid_date(start) {
                errors.push(format!(
                    "schedule.start '{start}' must be a valid YYYY-MM-DD date"
                ));
            }
        }
    }

    fn validate_output(&self, errors: &mut Vec<String>) {
        if !is_safe_relative_dir(&self.output.dir) {
            errors.push(
                "output.dir must be a non-empty relative path without '..', leading '/', '\\', or drive letter"
                    .to_string(),
            );
        }

        if self.output.formats.is_empty() {
            errors.push("output.formats must not be empty".to_string());
            return;
        }

        let mut seen = HashSet::new();
        for format in &self.output.formats {
            if !seen.insert(*format) {
                errors.push(format!("duplicate output format: {format:?}"));
            }
        }
    }
}

fn is_kebab_id(s: &str) -> bool {
    let len = s.len();
    if !(1..=64).contains(&len) {
        return false;
    }
    if s.starts_with('-') || s.ends_with('-') {
        return false;
    }
    s.bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn is_safe_relative_dir(s: &str) -> bool {
    if s.trim().is_empty() {
        return false;
    }
    if s.starts_with('/') || s.starts_with('\\') {
        return false;
    }
    let bytes = s.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return false;
    }
    !s.split(['/', '\\']).any(|part| part == "..")
}

fn is_valid_date(s: &str) -> bool {
    if !s.is_ascii() || s.len() != 10 {
        return false;
    }
    let b = s.as_bytes();
    if b[4] != b'-' || b[7] != b'-' {
        return false;
    }
    for (idx, byte) in b.iter().enumerate() {
        if idx != 4 && idx != 7 && !byte.is_ascii_digit() {
            return false;
        }
    }

    let Ok(year) = s[0..4].parse::<u32>() else {
        return false;
    };
    let Ok(month) = s[5..7].parse::<u32>() else {
        return false;
    };
    let Ok(day) = s[8..10].parse::<u32>() else {
        return false;
    };

    if !(1..=12).contains(&month) || day == 0 {
        return false;
    }

    let is_leap = (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400);
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap => 29,
        2 => 28,
        _ => return false,
    };

    day <= max_day
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kebab_id_validation() {
        assert!(is_kebab_id("email-security-2026-12"));
        assert!(is_kebab_id("a"));
        assert!(!is_kebab_id(""));
        assert!(!is_kebab_id("-leading"));
        assert!(!is_kebab_id("trailing-"));
        assert!(!is_kebab_id("UpperCase"));
        assert!(!is_kebab_id("under_score"));
        assert!(!is_kebab_id(&"a".repeat(65)));
    }

    #[test]
    fn date_validation() {
        assert!(is_valid_date("2027-03-01"));
        assert!(is_valid_date("2028-02-29"));
        assert!(!is_valid_date("2027-02-29"));
        assert!(!is_valid_date("2027-02-30"));
        assert!(!is_valid_date("2027-13-01"));
        assert!(!is_valid_date("2027-00-10"));
        assert!(!is_valid_date("2027-01-00"));
        assert!(!is_valid_date("2027/03/01"));
        assert!(!is_valid_date("+027-03-01"));
        assert!(!is_valid_date("２０２７-０３-０１"));
    }

    #[test]
    fn osm_frame_validation() {
        let base_toml = r#"
id = "osm-test"
owner = "tester"
question = "Which shops exist?"
resource_class = "light"
uses_common_crawl = false
retention_days = 30
stages = ["frame"]
checks = ["ok"]

[schedule]
every = "manual"

[output]
dir = "out"
formats = ["parquet"]
"#;

        let valid = format!(
            "{base_toml}\n[frame]\nsource = \"osm\"\nareas = [\"ISO3166-1=GB\"]\nselect = 'nwr(area.a)[\"shop\"=\"cbd\"]'\n"
        );
        let job = Job::from_toml(&valid).expect("valid osm toml");
        assert!(job.validate().is_empty(), "{:?}", job.validate());

        let missing_select =
            format!("{base_toml}\n[frame]\nsource = \"osm\"\nareas = [\"ISO3166-1=GB\"]\n");
        let job = Job::from_toml(&missing_select).expect("parse missing select");
        let errs = job.validate();
        assert!(
            errs.iter().any(|e| e.contains("frame.select is required")),
            "{errs:?}"
        );

        let bad_select = format!(
            "{base_toml}\n[frame]\nsource = \"osm\"\nareas = [\"ISO3166-1=GB\"]\nselect = 'nwr[\"shop\"=\"cbd\"]'\n"
        );
        let job = Job::from_toml(&bad_select).expect("parse bad select");
        let errs = job.validate();
        assert!(errs.iter().any(|e| e.contains("(area.a)")), "{errs:?}");

        let areas_on_file = format!(
            "{base_toml}\n[frame]\nsource = \"file\"\npath = \"domains.txt\"\nareas = [\"ISO3166-1=GB\"]\n"
        );
        let job = Job::from_toml(&areas_on_file).expect("parse areas on file");
        let errs = job.validate();
        assert!(
            errs.iter()
                .any(|e| e.contains("frame.areas must be absent")),
            "{errs:?}"
        );
    }
}
