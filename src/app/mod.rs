//! Desktop application state, configuration, and backend actions.

#[cfg(feature = "gui")]
pub mod ui;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value as JsonValue};

use crate::analyze::study::is_kebab_id;
use crate::classify::{run_classify, run_classify_st, Rules};
use crate::handcheck::{
    apply as handcheck_apply, classes_in, draw as handcheck_draw, judged_hosts, listed_sites,
    score as handcheck_score, ClassScore,
};
use crate::job::{Job, ResourceClass, Schedule, ScheduleEvery, Stage};
use crate::mcp::tools::call_tool;
use crate::mcp::McpContext;
use crate::queue::sched::{load_state_file, read_running};
use crate::store::dataset::{Dataset, Value};
use crate::wave::{is_wave, stage_dir};

const MAX_CELL_CHARS: usize = 200;

/// Configured directories for jobs, queue state, datasets, templates, and reports.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppPaths {
    /// Directory containing job TOML files.
    pub jobs_dir: PathBuf,
    /// Directory containing queue state, requests, controls, and logs.
    pub state_dir: PathBuf,
    /// Base directory where job datasets and outputs are stored.
    pub data_dir: PathBuf,
    /// Directory containing job template TOML files.
    pub templates_dir: PathBuf,
    /// Directory containing report specification TOML files.
    pub reports_dir: PathBuf,
}

impl Default for AppPaths {
    fn default() -> Self {
        Self::default_with_home(&user_home_dir())
    }
}

impl AppPaths {
    /// Build default paths under `<home>/NosyJackdaw`.
    pub fn default_with_home(home: &Path) -> Self {
        let base = home.join("NosyJackdaw");
        Self {
            jobs_dir: base.join("jobs"),
            state_dir: base.join("state"),
            data_dir: base.join("data"),
            templates_dir: base.join("templates"),
            reports_dir: base.join("reports"),
        }
    }

    /// Return the `<config_dir>/nosyjackdaw/app.json` configuration file path.
    pub fn config_file(config_dir: &Path) -> PathBuf {
        config_dir.join("nosyjackdaw").join("app.json")
    }

    /// Load paths from `<config_dir>/nosyjackdaw/app.json`, falling back to defaults.
    pub fn load_from(config_dir: &Path) -> Self {
        let path = Self::config_file(config_dir);
        let Ok(raw) = fs::read_to_string(&path) else {
            return Self::default();
        };
        serde_json::from_str(&raw).unwrap_or_default()
    }

    /// Save paths to `<config_dir>/nosyjackdaw/app.json`.
    pub fn save_to(&self, config_dir: &Path) -> Result<(), String> {
        let path = Self::config_file(config_dir);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .map_err(|err| format!("failed to create {}: {err}", parent.display()))?;
        }
        let json = serde_json::to_string_pretty(self)
            .map_err(|err| format!("failed to serialize app config: {err}"))?;
        let tmp = path.with_extension("json.tmp");
        fs::write(&tmp, json).map_err(|err| format!("failed to write {}: {err}", tmp.display()))?;
        fs::rename(&tmp, &path)
            .map_err(|err| format!("failed to save {}: {err}", path.display()))?;
        Ok(())
    }

    /// Load paths from the platform user configuration directory.
    pub fn load_default() -> Self {
        match default_config_dir() {
            Some(dir) => Self::load_from(&dir),
            None => Self::default(),
        }
    }

    /// Save paths to the platform user configuration directory.
    pub fn save_default(&self) -> Result<(), String> {
        let dir = default_config_dir()
            .ok_or_else(|| "could not determine user configuration directory".to_string())?;
        self.save_to(&dir)
    }

    /// Override configured folders from `NOSYJACKDAW_*_DIR` environment variables when set.
    pub fn with_env_overrides(mut self) -> Self {
        let apply = |var: &str, target: &mut PathBuf| {
            if let Some(val) = env::var_os(var).filter(|v| !v.is_empty()) {
                *target = PathBuf::from(val);
            }
        };
        apply("NOSYJACKDAW_JOBS_DIR", &mut self.jobs_dir);
        apply("NOSYJACKDAW_STATE_DIR", &mut self.state_dir);
        apply("NOSYJACKDAW_DATA_DIR", &mut self.data_dir);
        apply("NOSYJACKDAW_TEMPLATES_DIR", &mut self.templates_dir);
        apply("NOSYJACKDAW_REPORTS_DIR", &mut self.reports_dir);
        self
    }

    /// Convert these paths into an [`McpContext`] for backend tool calls.
    pub fn to_mcp_context(&self) -> McpContext {
        McpContext {
            jobs_dir: self.jobs_dir.clone(),
            state_dir: self.state_dir.clone(),
            data_dir: self.data_dir.clone(),
            templates_dir: self.templates_dir.clone(),
            reports_dir: self.reports_dir.clone(),
        }
    }
}

/// Live run state of a currently executing job from `running.json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunState {
    /// Unix timestamp in seconds when this run started.
    pub started_at: u64,
    /// Whether the job is currently paused.
    pub paused: bool,
    /// Whether the job was paused manually rather than by thermal limits.
    pub manual_paused: bool,
}

/// Gate metadata displayed in the Jobs tab.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateInfo {
    /// Gate file path relative to the data directory or absolute.
    pub file: String,
    /// Stage name that waits for the gate file.
    pub before: String,
}

/// Combined job definition, validation, queue state, and live run status for display.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRow {
    /// Job identifier, or file stem if the job file could not be parsed.
    pub id: String,
    /// Research question from the job definition.
    pub question: String,
    /// Resource consumption class label (`"light"`, `"heavy"`, or empty).
    pub resource_class: String,
    /// Schedule cadence summary string.
    pub schedule: String,
    /// True when the job file parsed and passed validation.
    pub valid: bool,
    /// Parse or validation error messages.
    pub messages: Vec<String>,
    /// Live run status if the job is currently running.
    pub running: Option<RunState>,
    /// Whether the most recent completed run succeeded.
    pub last_ok: Option<bool>,
    /// Unix timestamp in seconds when the last run finished.
    pub last_finished: Option<u64>,
    /// Human-gate waiting message from `queue-state.json`, if set.
    pub waiting: Option<String>,
    /// Optional human gate configured on the job.
    pub gate: Option<GateInfo>,
}

/// Dataset binding passed to [`run_query`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetBinding {
    /// SQL view name bound in DuckDB.
    pub name: String,
    /// Kebab-case job identifier.
    pub job: String,
    /// Dataset stage (`frame`, `dns`, `tls`, or `crawl`).
    pub stage: String,
}

/// Tabular SQL query result returned by [`run_query`].
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct QueryResult {
    /// Column names in result order.
    pub columns: Vec<String>,
    /// Result rows as JSON cell values.
    pub rows: Vec<Vec<JsonValue>>,
    /// True when the query produced more rows than `max_rows`.
    pub truncated: bool,
}

/// Load job files, queue state, and `running.json` in one pass without panicking on broken files.
pub fn load_rows(paths: &AppPaths) -> Vec<JobRow> {
    let state = load_state_file(&paths.state_dir).unwrap_or_default();
    let running_list = read_running(&paths.state_dir).unwrap_or_default();
    let running_map: HashMap<String, RunState> = running_list
        .into_iter()
        .map(|r| {
            (
                r.id,
                RunState {
                    started_at: r.started_at,
                    paused: r.paused,
                    manual_paused: r.manual_paused,
                },
            )
        })
        .collect();

    let Ok(entries) = fs::read_dir(&paths.jobs_dir) else {
        return Vec::new();
    };
    let mut toml_paths: Vec<PathBuf> = entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("toml") && p.is_file())
        .collect();
    toml_paths.sort();

    let mut rows = Vec::with_capacity(toml_paths.len());
    for path in toml_paths {
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("unknown")
            .to_string();

        match Job::load(&path) {
            Ok(job) => {
                let messages = job.validate();
                let valid = messages.is_empty();
                let st = state.get(&job.id);
                let running = running_map.get(&job.id).cloned();
                let gate = job.gate.as_ref().map(|g| GateInfo {
                    file: g.file.clone(),
                    before: stage_name(g.before).to_string(),
                });
                rows.push(JobRow {
                    id: job.id.clone(),
                    question: job.question.clone(),
                    resource_class: format_resource_class(job.resource_class),
                    schedule: format_schedule(&job.schedule),
                    valid,
                    messages,
                    running,
                    last_ok: st.and_then(|s| s.last_ok),
                    last_finished: st.and_then(|s| s.last_finished),
                    waiting: st.and_then(|s| s.waiting.clone()),
                    gate,
                });
            }
            Err(err) => {
                let st = state.get(&stem);
                let running = running_map.get(&stem).cloned();
                rows.push(JobRow {
                    id: stem,
                    question: String::new(),
                    resource_class: String::new(),
                    schedule: String::new(),
                    valid: false,
                    messages: vec![err.to_string()],
                    running,
                    last_ok: st.and_then(|s| s.last_ok),
                    last_finished: st.and_then(|s| s.last_finished),
                    waiting: st.and_then(|s| s.waiting.clone()),
                    gate: None,
                });
            }
        }
    }

    rows
}

/// Queue a valid job to start on the next scheduler tick.
pub fn start(paths: &AppPaths, id: &str) -> Result<String, String> {
    call_mcp(paths, "start_job", json!({ "id": id }))?;
    Ok(format!("Queued start for {id}"))
}

/// Request the scheduler to pause a running job.
pub fn pause(paths: &AppPaths, id: &str) -> Result<String, String> {
    call_mcp(paths, "pause_job", json!({ "id": id }))?;
    Ok(format!("Requested pause for {id}"))
}

/// Request the scheduler to resume a paused job.
pub fn resume(paths: &AppPaths, id: &str) -> Result<String, String> {
    call_mcp(paths, "resume_job", json!({ "id": id }))?;
    Ok(format!("Requested resume for {id}"))
}

/// Request the scheduler to stop a running job.
pub fn stop(paths: &AppPaths, id: &str) -> Result<String, String> {
    call_mcp(paths, "stop_job", json!({ "id": id }))?;
    Ok(format!("Requested stop for {id}"))
}

/// Read the trailing `lines` lines of a job log file.
pub fn tail(paths: &AppPaths, id: &str, lines: usize) -> Result<String, String> {
    let val = call_mcp(paths, "tail_log", json!({ "id": id, "lines": lines }))?;
    let line_list = val
        .get("lines")
        .and_then(JsonValue::as_array)
        .ok_or_else(|| "unexpected response from tail_log".to_string())?;
    let mut out = Vec::with_capacity(line_list.len());
    for item in line_list {
        out.push(item.as_str().unwrap_or_default());
    }
    Ok(out.join("\n"))
}

/// Run a read-only SQL query through the locked-down MCP `sql_query` path.
pub fn run_query(
    paths: &AppPaths,
    sql: &str,
    datasets: &[DatasetBinding],
    max_rows: usize,
) -> Result<QueryResult, String> {
    let val = call_mcp(
        paths,
        "sql_query",
        json!({
            "sql": sql,
            "datasets": datasets,
            "max_rows": max_rows,
        }),
    )?;
    serde_json::from_value(val).map_err(|err| format!("unexpected query response: {err}"))
}

/// Build report outputs for `job` and `spec`, returning the generated `summary.txt` text.
pub fn build_report(paths: &AppPaths, job: &str, spec: &str) -> Result<String, String> {
    let val = call_mcp(paths, "report", json!({ "job": job, "spec": spec }))?;
    let summary = val
        .get("summary")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| "unexpected response from report".to_string())?;
    Ok(summary.to_string())
}

/// List report specification stems in `paths.reports_dir`.
pub fn list_report_specs(paths: &AppPaths) -> Vec<String> {
    let Ok(entries) = fs::read_dir(&paths.reports_dir) else {
        return Vec::new();
    };
    let mut toml_paths: Vec<PathBuf> = entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("toml") && p.is_file())
        .collect();
    toml_paths.sort();
    toml_paths
        .into_iter()
        .filter_map(|p| p.file_stem().and_then(|s| s.to_str()).map(str::to_string))
        .collect()
}

/// Build the safe report output folder path for a validated job ID.
pub fn report_dir(paths: &AppPaths, job: &str) -> Result<PathBuf, String> {
    if !is_kebab_id(job) {
        return Err(format!("invalid job id '{job}': must be kebab-case"));
    }
    Ok(paths.data_dir.join(job).join("report"))
}

/// Open an existing directory in the platform file manager without blocking.
pub fn open_folder(dir: &Path) -> Result<(), String> {
    if !dir.is_dir() {
        return Err(format!("folder does not exist: {}", dir.display()));
    }
    #[cfg(target_os = "windows")]
    let mut cmd = Command::new("explorer");
    #[cfg(target_os = "macos")]
    let mut cmd = Command::new("open");
    #[cfg(all(unix, not(target_os = "macos")))]
    let mut cmd = Command::new("xdg-open");

    cmd.arg(dir)
        .spawn()
        .map_err(|err| format!("failed to open {}: {err}", dir.display()))?;
    Ok(())
}

/// Format a JSON result cell for table display, cutting long values at 200 characters.
pub fn format_cell(value: &JsonValue) -> String {
    let text = match value {
        JsonValue::Null => String::new(),
        JsonValue::Bool(b) => b.to_string(),
        JsonValue::Number(n) => n.to_string(),
        JsonValue::String(s) => s.clone(),
        JsonValue::Array(_) | JsonValue::Object(_) => {
            serde_json::to_string(value).unwrap_or_default()
        }
    };
    truncate_chars(&text, MAX_CELL_CHARS)
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let keep = max_chars.saturating_sub(3);
    let mut out: String = s.chars().take(keep).collect();
    out.push_str("...");
    out
}

/// Completion state of a job stage dataset on disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageProgress {
    /// Dataset directory or `schema.json` does not exist yet.
    Missing,
    /// Dataset has parts written without a `DONE` marker yet.
    InProgress,
    /// Dataset has a `DONE` marker.
    Done,
}

/// Metadata summary for one stage of a selected job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageDetail {
    /// Stage name (`frame`, `dns`, `tls`, `crawl`, etc.).
    pub stage: String,
    /// Dataset directory path inspected.
    pub path: PathBuf,
    /// Row count from `DONE` or part metadata.
    pub rows: Option<u64>,
    /// Part file count from `DONE` or directory listing.
    pub parts: Option<u32>,
    /// Completion state.
    pub progress: StageProgress,
}

/// Gate file status for a selected job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateDetail {
    /// Configured gate file string.
    pub file: String,
    /// Whether the gate file currently exists on disk.
    pub present: bool,
    /// Stage blocked until the gate file exists.
    pub before: String,
}

/// Detailed live status for a selected job in the Jobs tab.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobDetail {
    /// Selected job identifier.
    pub job_id: String,
    /// Progress of each configured stage.
    pub stages: Vec<StageDetail>,
    /// Gate status if the job defines `[gate]`.
    pub gate: Option<GateDetail>,
    /// Latest dated wave directory (`YYYY-MM-DD`) if present.
    pub latest_wave: Option<String>,
    /// Trailing lines of the job log.
    pub log_tail: String,
}

/// Bounded summary of a job's frame dataset for the Frames tab.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameOverview {
    /// Total rows streamed from the frame dataset.
    pub total_rows: u64,
    /// Whether the `DONE` marker is present.
    pub done: bool,
    /// First 200 `(host, label)` rows.
    pub sample_rows: Vec<(String, String)>,
    /// Top 50 `(label, count)` pairs sorted by count descending.
    pub label_counts: Vec<(String, u64)>,
    /// True if more than 10,000 distinct labels were encountered.
    pub more_labels: bool,
}

/// Outcome of scoring hand-check CSVs on the Classify tab.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandcheckScoreReport {
    /// Per-class scores.
    pub scores: Vec<ClassScore>,
    /// Path of the gate file if all classes passed and `[gate]` is configured.
    pub gate_written: Option<PathBuf>,
    /// Whether the job has `[gate]` configured.
    pub gate_configured: bool,
}

const FRAME_SAMPLE_LIMIT: usize = 200;
const FRAME_LABEL_CAP: usize = 10_000;
const FRAME_TOP_LABELS: usize = 50;

/// Load stage metadata, gate presence, latest wave, and trailing log lines for `job_id`.
pub fn load_job_detail(paths: &AppPaths, job_id: &str) -> Result<JobDetail, String> {
    if !is_kebab_id(job_id) {
        return Err(format!("invalid job id '{job_id}': must be kebab-case"));
    }
    let job_path = paths.jobs_dir.join(format!("{job_id}.toml"));
    let job = Job::load(&job_path).map_err(|err| format!("{}: {err}", job_path.display()))?;
    let latest_wave = find_latest_wave(&paths.data_dir, &job.id);

    // Dataset folders: the crawl stages write `crawl`; analyze and report are not datasets.
    let mut names: Vec<&str> = Vec::new();
    for stage in &job.stages {
        let name = match stage {
            Stage::Homepage | Stage::KeyPages => "crawl",
            Stage::Analyze | Stage::Report => continue,
            other => stage_name(*other),
        };
        if !names.contains(&name) {
            names.push(name);
        }
    }
    let mut stages = Vec::with_capacity(names.len() + 2);
    for name in names.into_iter().chain(["classify", "confirmed"]) {
        let direct = paths.data_dir.join(&job.id).join(name);
        let waved = latest_wave.as_ref().filter(|_| name != "frame").map(|w| {
            paths
                .data_dir
                .join(&job.id)
                .join("waves")
                .join(w)
                .join(name)
        });
        let ds_dir = match waved {
            Some(w) if w.join("schema.json").is_file() || !direct.join("schema.json").is_file() => {
                w
            }
            _ => direct,
        };
        // classify and confirmed are listed only once they exist.
        if matches!(name, "classify" | "confirmed") && !ds_dir.join("schema.json").is_file() {
            continue;
        }

        let (rows, parts, progress) = if ds_dir.join("schema.json").is_file() {
            let ds = Dataset::open(&ds_dir).map_err(|err| err.to_string())?;
            let (r, p, done) = ds.progress().map_err(|err| err.to_string())?;
            let prog = if done {
                StageProgress::Done
            } else {
                StageProgress::InProgress
            };
            (Some(r), Some(p), prog)
        } else {
            (None, None, StageProgress::Missing)
        };

        stages.push(StageDetail {
            stage: name.to_string(),
            path: ds_dir,
            rows,
            parts,
            progress,
        });
    }

    let gate = job.gate.as_ref().map(|g| GateDetail {
        file: g.file.clone(),
        present: paths.data_dir.join(&g.file).is_file(),
        before: stage_name(g.before).to_string(),
    });
    let log_tail = tail(paths, &job.id, 20).unwrap_or_default();

    Ok(JobDetail {
        job_id: job.id,
        stages,
        gate,
        latest_wave,
        log_tail,
    })
}

/// Stream `<data>/<job>/frame` once to collect row count, done state, 200 sample rows, and top 50 label counts.
pub fn load_frame_overview(paths: &AppPaths, job_id: &str) -> Result<FrameOverview, String> {
    if !is_kebab_id(job_id) {
        return Err(format!("invalid job id '{job_id}': must be kebab-case"));
    }
    let frame_dir = paths.data_dir.join(job_id).join("frame");
    let ds = Dataset::open(&frame_dir).map_err(|err| err.to_string())?;
    let done = ds.is_done();

    let mut total_rows = 0u64;
    let mut sample_rows = Vec::new();
    let mut counts: HashMap<String, u64> = HashMap::new();
    let mut more_labels = false;

    for row in ds.rows().map_err(|err| err.to_string())? {
        let row = row.map_err(|err| err.to_string())?;
        total_rows += 1;
        let host = match row.first() {
            Some(Value::Str(h)) => h.clone(),
            _ => String::new(),
        };
        let label = match row.get(1) {
            Some(Value::Str(l)) => l.clone(),
            _ => String::new(),
        };
        if sample_rows.len() < FRAME_SAMPLE_LIMIT {
            sample_rows.push((host, label.clone()));
        }
        let key = if label.is_empty() {
            "(unlabelled)".to_string()
        } else {
            label
        };
        if let Some(c) = counts.get_mut(&key) {
            *c += 1;
        } else if counts.len() < FRAME_LABEL_CAP {
            counts.insert(key, 1);
        } else {
            more_labels = true;
        }
    }

    let mut label_counts: Vec<(String, u64)> = counts.into_iter().collect();
    label_counts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    label_counts.truncate(FRAME_TOP_LABELS);

    Ok(FrameOverview {
        total_rows,
        done,
        sample_rows,
        label_counts,
        more_labels,
    })
}

/// Class name and row count pairs, largest first.
pub type ClassCounts = Vec<(String, u64)>;
/// Rows, parts and class counts of a finished classify run.
pub type ClassifyRun = (u64, u32, ClassCounts);

/// Stream confirmed class counts from `<job>/classify`.
pub fn load_classify_counts(paths: &AppPaths, job_id: &str) -> Result<ClassCounts, String> {
    if !is_kebab_id(job_id) {
        return Err(format!("invalid job id '{job_id}': must be kebab-case"));
    }
    let classify_dir = resolve_stage_dir(paths, job_id, "classify")?;
    if !classify_dir.join("schema.json").is_file() {
        return Ok(Vec::new());
    }
    let ds = Dataset::open(&classify_dir).map_err(|err| err.to_string())?;
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    for row in ds.rows().map_err(|err| err.to_string())? {
        let row = row.map_err(|err| err.to_string())?;
        if let Some(Value::Str(class)) = row.get(2) {
            *counts.entry(class.clone()).or_default() += 1;
        }
    }
    let mut out: Vec<(String, u64)> = counts.into_iter().collect();
    out.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    Ok(out)
}

/// Run `classify` (or `classify --from-shoutingtoad` when `st_files` is non-empty) and return `(rows, parts, class_counts)`.
pub fn run_classify_job(
    paths: &AppPaths,
    job_id: &str,
    rules_path: &Path,
    st_files: &[PathBuf],
) -> Result<ClassifyRun, String> {
    let job = load_valid_job(paths, job_id)?;
    let rules =
        Rules::load(rules_path).map_err(|err| format!("{}: {err}", rules_path.display()))?;
    let frame = paths.data_dir.join(&job.id).join("frame");
    let out = stage_dir(&paths.data_dir, &job, "classify");
    let summary = if st_files.is_empty() {
        run_classify(
            &rules,
            &frame,
            &stage_dir(&paths.data_dir, &job, "crawl"),
            &paths.data_dir.join("html"),
            &out,
        )
    } else {
        let files: Vec<&Path> = st_files.iter().map(PathBuf::as_path).collect();
        run_classify_st(&rules, &frame, &files, &out)
    }
    .map_err(|err| err.to_string())?;
    let counts = load_classify_counts(paths, job_id)?;
    Ok((summary.rows, summary.parts, counts))
}

/// Draw a hand-check CSV from `<job>/classify`.
#[allow(clippy::too_many_arguments)]
pub fn run_handcheck_draw(
    paths: &AppPaths,
    job_id: &str,
    n: usize,
    seed: u64,
    exclude_csvs: &[PathBuf],
    exclude_lists: &[PathBuf],
    full_classes: &str,
    out: &Path,
) -> Result<usize, String> {
    let job = load_valid_job(paths, job_id)?;
    let files: Vec<&Path> = exclude_csvs.iter().map(PathBuf::as_path).collect();
    let lists: Vec<&Path> = exclude_lists.iter().map(PathBuf::as_path).collect();
    let full: HashSet<String> = full_classes
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    let mut judged = judged_hosts(&files)?;
    judged.extend(listed_sites(&lists)?);
    handcheck_draw(
        &stage_dir(&paths.data_dir, &job, "classify"),
        n,
        seed,
        &judged,
        &full,
        out,
    )
}

/// Score hand-check CSVs against `<job>/classify` and write the job's gate file when all classes pass.
pub fn run_handcheck_score(
    paths: &AppPaths,
    job_id: &str,
    checks: &[PathBuf],
    pass: usize,
    of: usize,
) -> Result<HandcheckScoreReport, String> {
    let job = load_valid_job(paths, job_id)?;
    let files: Vec<&Path> = checks.iter().map(PathBuf::as_path).collect();
    let classes = classes_in(&stage_dir(&paths.data_dir, &job, "classify"))?;
    let scores = handcheck_score(&classes, &files, pass, of)?;

    let mut summary = String::new();
    for s in &scores {
        let verdict = if s.passed() {
            "pass"
        } else if s.judged < s.drawn || s.drawn == 0 {
            "open"
        } else {
            "FAIL"
        };
        summary += &format!(
            "{}\t{}/{} judged\t{} correct (need {})\t{verdict}\n",
            s.class, s.judged, s.drawn, s.correct, s.needed
        );
    }

    let open = scores.iter().filter(|s| !s.passed()).count();
    let gate_written = if open == 0 {
        if let Some(gate) = &job.gate {
            let file = paths.data_dir.join(&gate.file);
            if let Some(parent) = file.parent() {
                fs::create_dir_all(parent).map_err(|err| format!("{}: {err}", parent.display()))?;
            }
            fs::write(&file, &summary).map_err(|err| format!("{}: {err}", file.display()))?;
            Some(file)
        } else {
            None
        }
    } else {
        None
    };

    Ok(HandcheckScoreReport {
        scores,
        gate_written,
        gate_configured: job.gate.is_some(),
    })
}

/// Apply hand-check verdicts to `<job>/classify` and write `<job>/confirmed`.
pub fn run_handcheck_apply(
    paths: &AppPaths,
    job_id: &str,
    verdicts: &[PathBuf],
) -> Result<(u64, u64), String> {
    let job = load_valid_job(paths, job_id)?;
    let files: Vec<&Path> = verdicts.iter().map(PathBuf::as_path).collect();
    handcheck_apply(
        &stage_dir(&paths.data_dir, &job, "classify"),
        &files,
        &stage_dir(&paths.data_dir, &job, "confirmed"),
    )
}

/// Return available dataset stages for the Query tab binding dropdown.
pub fn available_query_stages(paths: &AppPaths, job_id: &str, current: &str) -> Vec<String> {
    let mut stages = vec![
        "frame".to_string(),
        "dns".to_string(),
        "tls".to_string(),
        "crawl".to_string(),
    ];
    for extra in ["classify", "confirmed"] {
        if current == extra || stage_exists(paths, job_id, extra) {
            stages.push(extra.to_string());
        }
    }
    stages
}

fn stage_exists(paths: &AppPaths, job_id: &str, stage: &str) -> bool {
    if !is_kebab_id(job_id) {
        return false;
    }
    if paths.data_dir.join(job_id).join(stage).is_dir() {
        return true;
    }
    if let Some(wave) = find_latest_wave(&paths.data_dir, job_id) {
        return paths
            .data_dir
            .join(job_id)
            .join("waves")
            .join(wave)
            .join(stage)
            .is_dir();
    }
    false
}

fn load_valid_job(paths: &AppPaths, job_id: &str) -> Result<Job, String> {
    if !is_kebab_id(job_id) {
        return Err(format!("invalid job id '{job_id}': must be kebab-case"));
    }
    let job_path = paths.jobs_dir.join(format!("{job_id}.toml"));
    let job = Job::load(&job_path).map_err(|err| format!("{}: {err}", job_path.display()))?;
    let errs = job.validate();
    if !errs.is_empty() {
        return Err(format!("invalid job '{job_id}': {}", errs.join("; ")));
    }
    Ok(job)
}

fn resolve_stage_dir(paths: &AppPaths, job_id: &str, stage: &str) -> Result<PathBuf, String> {
    let job_path = paths.jobs_dir.join(format!("{job_id}.toml"));
    if let Ok(job) = Job::load(&job_path) {
        return Ok(stage_dir(&paths.data_dir, &job, stage));
    }
    Ok(paths.data_dir.join(job_id).join(stage))
}

fn find_latest_wave(data_dir: &Path, job_id: &str) -> Option<String> {
    let waves_dir = data_dir.join(job_id).join("waves");
    let entries = fs::read_dir(waves_dir).ok()?;
    entries
        .flatten()
        .filter(|e| e.path().is_dir())
        .filter_map(|e| e.file_name().to_str().map(str::to_string))
        .filter(|name| is_wave(name))
        .max()
}

fn stage_name(stage: Stage) -> &'static str {
    match stage {
        Stage::Frame => "frame",
        Stage::Homepage => "homepage",
        Stage::KeyPages => "key_pages",
        Stage::Dns => "dns",
        Stage::Tls => "tls",
        Stage::History => "history",
        Stage::Analyze => "analyze",
        Stage::Report => "report",
    }
}

fn call_mcp(paths: &AppPaths, name: &str, args: JsonValue) -> Result<JsonValue, String> {
    let ctx = paths.to_mcp_context();
    let res = call_tool(&ctx, name, args).ok_or_else(|| format!("unknown tool '{name}'"))??;
    serde_json::from_str(&res).map_err(|err| format!("invalid JSON from {name}: {err}"))
}

fn format_resource_class(class: ResourceClass) -> String {
    match class {
        ResourceClass::Light => "light".to_string(),
        ResourceClass::Heavy => "heavy".to_string(),
    }
}

fn format_schedule(sched: &Schedule) -> String {
    let every = match sched.every {
        ScheduleEvery::Manual => "manual",
        ScheduleEvery::Daily => "daily",
        ScheduleEvery::Weekly => "weekly",
        ScheduleEvery::Monthly => "monthly",
        ScheduleEvery::Quarterly => "quarterly",
    };
    match &sched.start {
        Some(start) => format!("{every} (from {start})"),
        None => every.to_string(),
    }
}

fn default_config_dir() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        env::var_os("APPDATA")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    }
    #[cfg(not(windows))]
    {
        env::var_os("XDG_CONFIG_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                env::var_os("HOME")
                    .filter(|v| !v.is_empty())
                    .map(|h| PathBuf::from(h).join(".config"))
            })
    }
}

fn user_home_dir() -> PathBuf {
    #[cfg(windows)]
    {
        if let Some(home) = env::var_os("USERPROFILE").filter(|v| !v.is_empty()) {
            return PathBuf::from(home);
        }
        if let (Some(drive), Some(path)) = (env::var_os("HOMEDRIVE"), env::var_os("HOMEPATH")) {
            let mut combined = PathBuf::from(drive);
            combined.push(path);
            return combined;
        }
    }
    if let Some(home) = env::var_os("HOME").filter(|v| !v.is_empty()) {
        return PathBuf::from(home);
    }
    PathBuf::from(".")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use tempfile::TempDir;

    use super::*;
    use crate::queue::sched::{JobState, RunningInfo};
    use crate::store::dataset::{ColType, Column, DatasetWriter, Schema, Value, WriterOptions};

    fn temp_paths(dir: &Path) -> AppPaths {
        let paths = AppPaths {
            jobs_dir: dir.join("jobs"),
            state_dir: dir.join("state"),
            data_dir: dir.join("data"),
            templates_dir: dir.join("templates"),
            reports_dir: dir.join("reports"),
        };
        for d in [
            &paths.jobs_dir,
            &paths.state_dir,
            &paths.data_dir,
            &paths.templates_dir,
            &paths.reports_dir,
        ] {
            fs::create_dir_all(d).unwrap();
        }
        paths
    }

    fn write_sample_job(path: &Path, id: &str, hosts_path: &Path) {
        let hosts = hosts_path.to_string_lossy().replace('\\', "/");
        fs::write(
            path,
            format!(
                r#"id = "{id}"
owner = "N&D Co."
question = "Sample question?"
resource_class = "light"
uses_common_crawl = false
retention_days = 30
stages = ["frame", "dns"]
checks = ["spf"]

[frame]
source = "file"
path = "{hosts}"

[schedule]
every = "manual"

[output]
dir = "results/{id}"
formats = ["parquet"]
"#
            ),
        )
        .unwrap();
    }

    fn write_dns_dataset(dir: &Path, rows: &[(&str, i64)]) {
        let schema = Schema {
            columns: vec![
                Column {
                    name: "host".to_string(),
                    ty: ColType::Str,
                    nullable: false,
                },
                Column {
                    name: "score".to_string(),
                    ty: ColType::Int,
                    nullable: false,
                },
            ],
        };
        let mut writer = DatasetWriter::create(dir, schema, WriterOptions::default()).unwrap();
        for (host, score) in rows {
            writer
                .append(vec![Value::Str((*host).to_string()), Value::Int(*score)])
                .unwrap();
        }
        writer.finish().unwrap();
    }

    #[test]
    fn app_paths_round_trip_and_corrupt_defaults() {
        let dir = TempDir::new().unwrap();
        let config_dir = dir.path().join("cfg");

        // Missing config returns defaults.
        assert_eq!(AppPaths::load_from(&config_dir), AppPaths::default());

        let custom = temp_paths(&dir.path().join("workspace"));
        custom.save_to(&config_dir).unwrap();
        assert!(AppPaths::config_file(&config_dir).is_file());
        assert_eq!(AppPaths::load_from(&config_dir), custom);

        // Corrupt config returns defaults.
        fs::write(AppPaths::config_file(&config_dir), "{not valid json").unwrap();
        assert_eq!(AppPaths::load_from(&config_dir), AppPaths::default());
    }

    #[test]
    fn load_rows_handles_valid_invalid_state_and_garbage() {
        let dir = TempDir::new().unwrap();
        let paths = temp_paths(dir.path());
        let hosts = dir.path().join("hosts.txt");
        fs::write(&hosts, "example.com\n").unwrap();

        write_sample_job(
            &paths.jobs_dir.join("alpha-study.toml"),
            "alpha-study",
            &hosts,
        );
        fs::write(
            paths.jobs_dir.join("broken-study.toml"),
            "not = valid = toml",
        )
        .unwrap();

        let mut state = BTreeMap::new();
        state.insert(
            "alpha-study".to_string(),
            JobState {
                last_started: Some(100),
                last_finished: Some(200),
                last_ok: Some(true),
                waiting: None,
            },
        );
        fs::write(
            paths.state_dir.join("queue-state.json"),
            serde_json::to_string(&state).unwrap(),
        )
        .unwrap();

        let running = vec![RunningInfo {
            id: "alpha-study".to_string(),
            started_at: 250,
            paused: true,
            manual_paused: true,
            class: ResourceClass::Light,
        }];
        fs::write(
            paths.state_dir.join("running.json"),
            serde_json::to_string(&running).unwrap(),
        )
        .unwrap();

        let rows = load_rows(&paths);
        assert_eq!(rows.len(), 2);

        let alpha = rows.iter().find(|r| r.id == "alpha-study").unwrap();
        assert!(alpha.valid);
        assert!(alpha.messages.is_empty());
        assert_eq!(alpha.question, "Sample question?");
        assert_eq!(alpha.resource_class, "light");
        assert_eq!(alpha.schedule, "manual");
        assert_eq!(alpha.last_ok, Some(true));
        assert_eq!(alpha.last_finished, Some(200));
        assert_eq!(
            alpha.running,
            Some(RunState {
                started_at: 250,
                paused: true,
                manual_paused: true,
            })
        );

        let broken = rows.iter().find(|r| r.id == "broken-study").unwrap();
        assert!(!broken.valid);
        assert!(!broken.messages.is_empty());
        assert!(broken.running.is_none());

        // Garbage state and running files must not panic.
        fs::write(paths.state_dir.join("queue-state.json"), "<<<garbage>>>").unwrap();
        fs::write(paths.state_dir.join("running.json"), "<<<garbage>>>").unwrap();
        let rows_after_garbage = load_rows(&paths);
        assert_eq!(rows_after_garbage.len(), 2);
        let alpha_garbage = rows_after_garbage
            .iter()
            .find(|r| r.id == "alpha-study")
            .unwrap();
        assert!(alpha_garbage.valid);
        assert!(alpha_garbage.running.is_none());
        assert_eq!(alpha_garbage.last_ok, None);
    }

    #[test]
    fn start_pause_resume_stop_match_mcp_and_reject_bad_ids() {
        let app_dir = TempDir::new().unwrap();
        let app_paths = temp_paths(app_dir.path());
        let app_hosts = app_dir.path().join("hosts.txt");
        fs::write(&app_hosts, "example.com\n").unwrap();
        write_sample_job(
            &app_paths.jobs_dir.join("study-one.toml"),
            "study-one",
            &app_hosts,
        );

        let mcp_dir = TempDir::new().unwrap();
        let mcp_paths = temp_paths(mcp_dir.path());
        let mcp_hosts = mcp_dir.path().join("hosts.txt");
        fs::write(&mcp_hosts, "example.com\n").unwrap();
        write_sample_job(
            &mcp_paths.jobs_dir.join("study-one.toml"),
            "study-one",
            &mcp_hosts,
        );
        let mcp_ctx = mcp_paths.to_mcp_context();

        start(&app_paths, "study-one").unwrap();
        call_tool(&mcp_ctx, "start_job", json!({ "id": "study-one" }))
            .unwrap()
            .unwrap();
        assert_eq!(
            fs::read_to_string(app_paths.state_dir.join("requests.txt")).unwrap(),
            fs::read_to_string(mcp_paths.state_dir.join("requests.txt")).unwrap()
        );
        assert_eq!(
            fs::read_to_string(app_paths.state_dir.join("requests.txt")).unwrap(),
            "study-one\n"
        );

        pause(&app_paths, "study-one").unwrap();
        resume(&app_paths, "study-one").unwrap();
        stop(&app_paths, "study-one").unwrap();
        call_tool(&mcp_ctx, "pause_job", json!({ "id": "study-one" }))
            .unwrap()
            .unwrap();
        call_tool(&mcp_ctx, "resume_job", json!({ "id": "study-one" }))
            .unwrap()
            .unwrap();
        call_tool(&mcp_ctx, "stop_job", json!({ "id": "study-one" }))
            .unwrap()
            .unwrap();

        assert_eq!(
            fs::read_to_string(app_paths.state_dir.join("controls.txt")).unwrap(),
            fs::read_to_string(mcp_paths.state_dir.join("controls.txt")).unwrap()
        );
        assert_eq!(
            fs::read_to_string(app_paths.state_dir.join("controls.txt")).unwrap(),
            "pause study-one\nresume study-one\nstop study-one\n"
        );

        assert!(start(&app_paths, "../bad").is_err());
        assert!(start(&app_paths, "missing-job").is_err());
        assert!(pause(&app_paths, "Bad_Id").is_err());
        assert!(resume(&app_paths, "").is_err());
        assert!(stop(&app_paths, "bad/id").is_err());
    }

    #[test]
    fn run_query_works_and_enforces_lockdown() {
        let dir = TempDir::new().unwrap();
        let paths = temp_paths(dir.path());
        let ds_dir = paths.data_dir.join("study-one").join("dns");
        write_dns_dataset(&ds_dir, &[("a.example", 10), ("b.example", 20)]);

        let bindings = vec![DatasetBinding {
            name: "dns".to_string(),
            job: "study-one".to_string(),
            stage: "dns".to_string(),
        }];

        let res = run_query(
            &paths,
            "SELECT host, score FROM dns ORDER BY score DESC",
            &bindings,
            10,
        )
        .unwrap();
        assert_eq!(res.columns, vec!["host", "score"]);
        assert_eq!(
            res.rows,
            vec![
                vec![
                    JsonValue::String("b.example".to_string()),
                    JsonValue::String("20".to_string())
                ],
                vec![
                    JsonValue::String("a.example".to_string()),
                    JsonValue::String("10".to_string())
                ],
            ]
        );
        assert!(!res.truncated);

        assert!(run_query(&paths, "DROP TABLE dns", &bindings, 10).is_err());
        assert!(run_query(
            &paths,
            "SELECT * FROM read_parquet('secret.parquet')",
            &bindings,
            10
        )
        .is_err());
        assert!(run_query(
            &paths,
            "SELECT * FROM read_csv('secret.csv')",
            &bindings,
            10
        )
        .is_err());
    }

    #[test]
    fn format_cell_handles_types_and_truncates() {
        assert_eq!(format_cell(&JsonValue::Null), "");
        assert_eq!(format_cell(&json!(true)), "true");
        assert_eq!(format_cell(&json!(42)), "42");
        assert_eq!(format_cell(&json!(3.5)), "3.5");
        assert_eq!(format_cell(&json!({"k": [1, 2]})), r#"{"k":[1,2]}"#);

        let exact_200 = "a".repeat(200);
        assert_eq!(
            format_cell(&JsonValue::String(exact_200.clone())),
            exact_200
        );

        let over_200 = "é".repeat(250);
        let formatted = format_cell(&JsonValue::String(over_200));
        assert_eq!(formatted.chars().count(), 200);
        assert!(formatted.ends_with("..."));
    }

    #[test]
    fn load_job_detail_reads_stage_metadata_gate_wave_and_log() {
        let dir = TempDir::new().unwrap();
        let paths = temp_paths(dir.path());
        let hosts = dir.path().join("hosts.txt");
        fs::write(&hosts, "example.com\n").unwrap();

        let job_toml = format!(
            r#"id = "wave-study"
owner = "N&D Co."
question = "Wave check?"
resource_class = "light"
uses_common_crawl = false
retention_days = 30
stages = ["frame", "dns"]
checks = ["spf"]

[frame]
source = "file"
path = "{}"

[schedule]
every = "weekly"

[output]
dir = "results/wave-study"
formats = ["parquet"]

[gate]
file = "wave-study/gate.ok"
before = "dns"
"#,
            hosts.to_string_lossy().replace('\\', "/")
        );
        fs::write(paths.jobs_dir.join("wave-study.toml"), job_toml).unwrap();

        let frame_dir = paths.data_dir.join("wave-study").join("frame");
        write_dns_dataset(&frame_dir, &[("a.example", 1), ("b.example", 2)]);

        let wave_dns = paths
            .data_dir
            .join("wave-study")
            .join("waves")
            .join("2026-12-14")
            .join("dns");
        let schema = Schema {
            columns: vec![Column {
                name: "host".to_string(),
                ty: ColType::Str,
                nullable: false,
            }],
        };
        let mut writer =
            DatasetWriter::create(&wave_dns, schema, WriterOptions::default()).unwrap();
        writer
            .append(vec![Value::Str("a.example".to_string())])
            .unwrap();
        writer.sync_closed().unwrap();
        // Leave in progress (do not call finish).

        fs::create_dir_all(paths.state_dir.join("logs")).unwrap();
        fs::write(
            paths.state_dir.join("logs").join("wave-study.log"),
            "line1\nline2\n",
        )
        .unwrap();

        let detail = load_job_detail(&paths, "wave-study").unwrap();
        assert_eq!(detail.latest_wave.as_deref(), Some("2026-12-14"));
        assert_eq!(detail.stages.len(), 2);
        assert_eq!(detail.stages[0].progress, StageProgress::Done);
        assert_eq!(detail.stages[0].rows, Some(2));
        assert_eq!(detail.stages[1].progress, StageProgress::InProgress);
        assert_eq!(detail.stages[1].rows, Some(1));
        assert_eq!(
            detail.gate,
            Some(GateDetail {
                file: "wave-study/gate.ok".to_string(),
                present: false,
                before: "dns".to_string(),
            })
        );
        assert!(detail.log_tail.contains("line2"));

        fs::create_dir_all(paths.data_dir.join("wave-study")).unwrap();
        fs::write(paths.data_dir.join("wave-study").join("gate.ok"), "ok").unwrap();
        let detail_open = load_job_detail(&paths, "wave-study").unwrap();
        assert!(detail_open.gate.unwrap().present);
    }

    #[test]
    fn load_frame_overview_caps_rows_and_distinct_labels() {
        let dir = TempDir::new().unwrap();
        let paths = temp_paths(dir.path());
        let frame_dir = paths.data_dir.join("big-frame").join("frame");
        let schema = crate::frame::frame_schema();
        let mut writer =
            DatasetWriter::create(&frame_dir, schema, WriterOptions::default()).unwrap();
        for i in 0..10_050 {
            writer
                .append(vec![
                    Value::Str(format!("h{i}.example")),
                    Value::Str(format!("lbl-{i}")),
                    Value::Str("test".to_string()),
                ])
                .unwrap();
        }
        writer.finish().unwrap();

        let overview = load_frame_overview(&paths, "big-frame").unwrap();
        assert!(overview.done);
        assert_eq!(overview.total_rows, 10_050);
        assert_eq!(overview.sample_rows.len(), 200);
        assert_eq!(overview.label_counts.len(), 50);
        assert!(overview.more_labels);
    }

    #[test]
    fn available_query_stages_includes_classify_and_confirmed_when_present() {
        let dir = TempDir::new().unwrap();
        let paths = temp_paths(dir.path());
        assert_eq!(
            available_query_stages(&paths, "study-one", "dns"),
            vec!["frame", "dns", "tls", "crawl"]
        );

        fs::create_dir_all(paths.data_dir.join("study-one").join("classify")).unwrap();
        fs::create_dir_all(paths.data_dir.join("study-one").join("confirmed")).unwrap();
        assert_eq!(
            available_query_stages(&paths, "study-one", "dns"),
            vec!["frame", "dns", "tls", "crawl", "classify", "confirmed"]
        );
    }
}
