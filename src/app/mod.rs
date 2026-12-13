//! Desktop application state, configuration, and backend actions.

#[cfg(feature = "gui")]
pub mod ui;

use std::collections::HashMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value as JsonValue};

use crate::analyze::study::is_kebab_id;
use crate::job::{Job, ResourceClass, Schedule, ScheduleEvery};
use crate::mcp::tools::call_tool;
use crate::mcp::McpContext;
use crate::queue::sched::{load_state_file, read_running};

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
}
