//! MCP tool definitions, schema validation, and execution handlers.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Map, Number, Value as JsonValue};
use sha2::{Digest, Sha256};

use super::McpContext;
use crate::analyze::study::{is_kebab_id, StudyStage};
use crate::analyze::{AnalyzeOptions, Analyzer};
use crate::frame::build_frame_source;
use crate::job::{Job, Stage};
use crate::queue::sched::{load_state_file, read_running};
use crate::queue::tail_log;
use crate::report::build_report;
use crate::report::spec::ReportSpec;
use crate::store::dataset::{Dataset, DatasetSummary, Value as StoreValue};

const DEFAULT_OWNER: &str = "N&D Co.";
const MAX_REPORT_SUMMARY_CHARS: usize = 20_000;
const DATASET_STAGES: &[&str] = &["frame", "dns", "tls", "crawl"];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyArgs {}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct IdArgs {
    id: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateJobArgs {
    template: String,
    id: String,
    question: String,
    owner: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TailLogArgs {
    id: String,
    lines: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct DatasetRefArg {
    name: String,
    job: String,
    stage: String,
    #[serde(default)]
    wave: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SqlQueryArgs {
    sql: String,
    datasets: Vec<DatasetRefArg>,
    max_rows: Option<usize>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReportArgs {
    job: String,
    spec: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FramePreviewArgs {
    job: String,
    n: Option<usize>,
    graph_files: Option<Vec<String>>,
    sample: Option<u32>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SampleArgs {
    job: String,
    stage: String,
    n: Option<usize>,
    seed: Option<String>,
}

/// Return JSON tool definitions for `tools/list`.
pub fn tool_definitions() -> Vec<JsonValue> {
    vec![
        tool_schema(
            "list_jobs",
            "List every job file in the jobs directory with its validation status and queue state (queue_state.waiting is set while a job waits on a human gate).",
            json!({}),
            &[],
        ),
        tool_schema(
            "create_job_from_template",
            "Create and validate a new job file from a named template.",
            json!({
                "template": {
                    "type": "string",
                    "description": "Kebab-case template file stem in the templates directory."
                },
                "id": {
                    "type": "string",
                    "description": "Kebab-case job identifier for the new job."
                },
                "question": {
                    "type": "string",
                    "description": "Research question the job will answer."
                },
                "owner": {
                    "type": "string",
                    "description": "Optional owner name for the job."
                }
            }),
            &["template", "id", "question"],
        ),
        tool_schema(
            "start_job",
            "Queue an existing valid job to start on the next scheduler tick.",
            json!({
                "id": {
                    "type": "string",
                    "description": "Kebab-case job identifier to start."
                }
            }),
            &["id"],
        ),
        tool_schema(
            "pause_job",
            "Request the scheduler to pause a running job.",
            json!({
                "id": {
                    "type": "string",
                    "description": "Kebab-case job identifier to pause."
                }
            }),
            &["id"],
        ),
        tool_schema(
            "resume_job",
            "Request the scheduler to resume a paused job.",
            json!({
                "id": {
                    "type": "string",
                    "description": "Kebab-case job identifier to resume."
                }
            }),
            &["id"],
        ),
        tool_schema(
            "stop_job",
            "Request the scheduler to stop a running job.",
            json!({
                "id": {
                    "type": "string",
                    "description": "Kebab-case job identifier to stop."
                }
            }),
            &["id"],
        ),
        tool_schema(
            "job_status",
            "Show queue state, running status, and dataset completion summaries for a job.",
            json!({
                "id": {
                    "type": "string",
                    "description": "Kebab-case job identifier to inspect."
                }
            }),
            &["id"],
        ),
        tool_schema(
            "tail_log",
            "Read the trailing lines of a job log file.",
            json!({
                "id": {
                    "type": "string",
                    "description": "Kebab-case job identifier whose log to read."
                },
                "lines": {
                    "type": "integer",
                    "description": "Number of trailing lines to return, from 1 to 500.",
                    "minimum": 1,
                    "maximum": 500
                }
            }),
            &["id"],
        ),
        tool_schema(
            "sql_query",
            "Run a read-only SQL query over one or more completed job datasets.",
            json!({
                "sql": {
                    "type": "string",
                    "description": "Read-only SQL query to execute."
                },
                "datasets": {
                    "type": "array",
                    "description": "Completed datasets to register as SQL views.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "name": {
                                "type": "string",
                                "description": "SQL view name to bind."
                            },
                            "job": {
                                "type": "string",
                                "description": "Kebab-case job identifier."
                            },
                            "stage": {
                                "type": "string",
                                "description": "Dataset stage name: frame, dns, tls, crawl, history, classify or confirmed.",
                                "enum": ["frame", "dns", "tls", "crawl", "history", "classify", "confirmed"]
                            },
                            "wave": {
                                "type": "string",
                                "description": "Wave date (YYYY-MM-DD) of a scheduled job; omit for a manual job."
                            }
                        },
                        "required": ["name", "job", "stage"],
                        "additionalProperties": false
                    }
                },
                "max_rows": {
                    "type": "integer",
                    "description": "Maximum number of rows to return, from 1 to 1000.",
                    "minimum": 1,
                    "maximum": 1000
                }
            }),
            &["sql", "datasets"],
        ),
        tool_schema(
            "report",
            "Build HTML, CSV, and text report files from a job analysis directory.",
            json!({
                "job": {
                    "type": "string",
                    "description": "Kebab-case job identifier."
                },
                "spec": {
                    "type": "string",
                    "description": "Kebab-case report specification file stem in the reports directory."
                }
            }),
            &["job", "spec"],
        ),
        tool_schema(
            "frame_preview",
            "Preview the first target host entries produced by a job frame source.",
            json!({
                "job": {
                    "type": "string",
                    "description": "Kebab-case job identifier."
                },
                "n": {
                    "type": "integer",
                    "description": "Maximum number of entries to return, from 1 to 100.",
                    "minimum": 1,
                    "maximum": 100
                },
                "graph_files": {
                    "type": "array",
                    "description": "Common Crawl graph file paths inside the data directory.",
                    "items": {
                        "type": "string"
                    }
                },
                "sample": {
                    "type": "integer",
                    "description": "Keep roughly 1 in N hosts when sampling Common Crawl.",
                    "minimum": 1
                }
            }),
            &["job"],
        ),
        tool_schema(
            "sample_for_hand_checks",
            "Draw a deterministic bounded random sample of rows from a completed dataset.",
            json!({
                "job": {
                    "type": "string",
                    "description": "Kebab-case job identifier."
                },
                "stage": {
                    "type": "string",
                    "description": "Dataset stage name: frame, dns, tls, crawl, history, classify or confirmed.",
                    "enum": ["frame", "dns", "tls", "crawl", "history", "classify", "confirmed"]
                },
                "n": {
                    "type": "integer",
                    "description": "Number of rows to sample, from 1 to 100.",
                    "minimum": 1,
                    "maximum": 100
                },
                "seed": {
                    "type": "string",
                    "description": "Seed string controlling deterministic sampling."
                }
            }),
            &["job", "stage"],
        ),
        tool_schema(
            "list_templates",
            "List available job template names in the templates directory.",
            json!({}),
            &[],
        ),
    ]
}

fn tool_schema(
    name: &str,
    description: &str,
    properties: JsonValue,
    required: &[&str],
) -> JsonValue {
    json!({
        "name": name,
        "description": description,
        "inputSchema": {
            "type": "object",
            "properties": properties,
            "required": required,
            "additionalProperties": false
        }
    })
}

/// Dispatch an MCP tool call by name; returns `None` when the tool name is unknown.
pub fn call_tool(ctx: &McpContext, name: &str, args: JsonValue) -> Option<Result<String, String>> {
    match name {
        "list_jobs" => Some(dispatch::<EmptyArgs>(args, |_| tool_list_jobs(ctx))),
        "create_job_from_template" => {
            Some(dispatch::<CreateJobArgs>(args, |a| tool_create_job(ctx, a)))
        }
        "start_job" => Some(dispatch::<IdArgs>(args, |a| tool_start_job(ctx, a))),
        "pause_job" => Some(dispatch::<IdArgs>(args, |a| {
            tool_control_job(ctx, "pause", a)
        })),
        "resume_job" => Some(dispatch::<IdArgs>(args, |a| {
            tool_control_job(ctx, "resume", a)
        })),
        "stop_job" => Some(dispatch::<IdArgs>(args, |a| {
            tool_control_job(ctx, "stop", a)
        })),
        "job_status" => Some(dispatch::<IdArgs>(args, |a| tool_job_status(ctx, a))),
        "tail_log" => Some(dispatch::<TailLogArgs>(args, |a| tool_tail_log(ctx, a))),
        "sql_query" => Some(dispatch::<SqlQueryArgs>(args, |a| tool_sql_query(ctx, a))),
        "report" => Some(dispatch::<ReportArgs>(args, |a| tool_report(ctx, a))),
        "frame_preview" => Some(dispatch::<FramePreviewArgs>(args, |a| {
            tool_frame_preview(ctx, a)
        })),
        "sample_for_hand_checks" => Some(dispatch::<SampleArgs>(args, |a| tool_sample(ctx, a))),
        "list_templates" => Some(dispatch::<EmptyArgs>(args, |_| tool_list_templates(ctx))),
        _ => None,
    }
}

fn dispatch<A: DeserializeOwned>(
    args: JsonValue,
    handler: impl FnOnce(A) -> Result<JsonValue, String>,
) -> Result<String, String> {
    let parsed: A =
        serde_json::from_value(args).map_err(|err| format!("invalid arguments: {err}"))?;
    let val = handler(parsed)?;
    serde_json::to_string_pretty(&val).map_err(|err| format!("serialization error: {err}"))
}

fn validate_kebab(value: &str, field: &str) -> Result<(), String> {
    if !is_kebab_id(value) {
        return Err(format!(
            "invalid {field} '{value}': must be kebab-case (1 to 64 a-z, 0-9, '-', no leading/trailing '-')"
        ));
    }
    Ok(())
}

fn validate_range(val: usize, min: usize, max: usize, field: &str) -> Result<usize, String> {
    if val < min || val > max {
        return Err(format!("{field} must be between {min} and {max}"));
    }
    Ok(val)
}

fn escape_toml_value(value: &str, field: &str) -> Result<String, String> {
    if value.chars().any(char::is_control) {
        return Err(format!("{field} must not contain control characters"));
    }
    Ok(value.replace('\\', "\\\\").replace('"', "\\\""))
}

fn sorted_toml_entries(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let entries = fs::read_dir(dir)
        .map_err(|err| format!("failed to read directory {}: {err}", dir.display()))?;
    let mut paths = Vec::new();
    for entry_res in entries {
        let entry =
            entry_res.map_err(|err| format!("failed to read entry in {}: {err}", dir.display()))?;
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) == Some("toml") && path.is_file() {
            paths.push(path);
        }
    }
    paths.sort();
    Ok(paths)
}

fn load_valid_job_by_id(jobs_dir: &Path, id: &str) -> Result<Job, String> {
    validate_kebab(id, "job id")?;
    let path = jobs_dir.join(format!("{id}.toml"));
    let job = Job::load(&path).map_err(|err| format!("{}: {err}", path.display()))?;
    let errs = job.validate();
    if !errs.is_empty() {
        return Err(format!("job '{id}' failed validation: {}", errs.join("; ")));
    }
    Ok(job)
}

fn append_line(path: &Path, line: &str) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|err| format!("failed to create {}: {err}", parent.display()))?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|err| format!("failed to open {}: {err}", path.display()))?;
    writeln!(file, "{line}").map_err(|err| format!("failed to write {}: {err}", path.display()))?;
    Ok(())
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

fn tool_list_jobs(ctx: &McpContext) -> Result<JsonValue, String> {
    let paths = sorted_toml_entries(&ctx.jobs_dir)?;
    let state = load_state_file(&ctx.state_dir)
        .map_err(|err| format!("failed to read queue state: {err}"))?;

    let mut out = Vec::with_capacity(paths.len());
    for path in paths {
        let file_name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
            .to_string();
        let stem = path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
            .to_string();

        match Job::load(&path) {
            Ok(job) => {
                let errors = job.validate();
                let valid = errors.is_empty();
                let queue_state = state.get(&job.id);
                out.push(json!({
                    "file": file_name,
                    "id": job.id,
                    "question": job.question,
                    "owner": job.owner,
                    "resource_class": job.resource_class,
                    "schedule": {
                        "every": job.schedule.every,
                        "start": job.schedule.start,
                    },
                    "valid": valid,
                    "errors": errors,
                    "queue_state": queue_state,
                }));
            }
            Err(err) => {
                out.push(json!({
                    "file": file_name,
                    "id": stem,
                    "question": JsonValue::Null,
                    "owner": JsonValue::Null,
                    "resource_class": JsonValue::Null,
                    "schedule": JsonValue::Null,
                    "valid": false,
                    "errors": [err.to_string()],
                    "queue_state": JsonValue::Null,
                }));
            }
        }
    }

    Ok(json!({ "jobs": out }))
}

fn tool_create_job(ctx: &McpContext, args: CreateJobArgs) -> Result<JsonValue, String> {
    validate_kebab(&args.template, "template")?;
    validate_kebab(&args.id, "id")?;

    let id_esc = escape_toml_value(&args.id, "id")?;
    let question_esc = escape_toml_value(&args.question, "question")?;
    let owner_raw = args.owner.as_deref().unwrap_or(DEFAULT_OWNER);
    let owner_esc = escape_toml_value(owner_raw, "owner")?;

    let template_path = ctx.templates_dir.join(format!("{}.toml", args.template));
    let template_src = fs::read_to_string(&template_path)
        .map_err(|err| format!("failed to read template {}: {err}", template_path.display()))?;

    let dest_path = ctx.jobs_dir.join(format!("{}.toml", args.id));
    if dest_path.exists() {
        return Err(format!(
            "job '{}' already exists at {}",
            args.id,
            dest_path.display()
        ));
    }

    let rendered = template_src
        .replace("{{id}}", &id_esc)
        .replace("{{question}}", &question_esc)
        .replace("{{owner}}", &owner_esc);

    let job = Job::from_toml(&rendered).map_err(|err| format!("rendered job is invalid: {err}"))?;
    let errs = job.validate();
    if !errs.is_empty() {
        return Err(format!(
            "rendered job failed validation: {}",
            errs.join("; ")
        ));
    }
    if job.id != args.id {
        return Err(format!(
            "rendered job id '{}' does not match requested id '{}'",
            job.id, args.id
        ));
    }

    fs::create_dir_all(&ctx.jobs_dir)
        .map_err(|err| format!("failed to create {}: {err}", ctx.jobs_dir.display()))?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&dest_path)
        .map_err(|err| format!("failed to create {}: {err}", dest_path.display()))?;
    file.write_all(rendered.as_bytes())
        .map_err(|err| format!("failed to write {}: {err}", dest_path.display()))?;

    let stages: Vec<&str> = job.stages.iter().copied().map(stage_name).collect();
    Ok(json!({
        "path": dest_path.display().to_string(),
        "job": {
            "id": job.id,
            "owner": job.owner,
            "question": job.question,
            "resource_class": job.resource_class,
            "stages": stages,
            "checks": job.checks,
            "schedule": {
                "every": job.schedule.every,
                "start": job.schedule.start,
            }
        }
    }))
}

fn tool_start_job(ctx: &McpContext, args: IdArgs) -> Result<JsonValue, String> {
    let job = load_valid_job_by_id(&ctx.jobs_dir, &args.id)?;
    let req_path = ctx.state_dir.join("requests.txt");
    append_line(&req_path, &job.id)?;
    Ok(json!({
        "requested": job.id,
        "requests_file": req_path.display().to_string(),
    }))
}

fn tool_control_job(ctx: &McpContext, verb: &str, args: IdArgs) -> Result<JsonValue, String> {
    validate_kebab(&args.id, "job id")?;
    let ctrl_path = ctx.state_dir.join("controls.txt");
    append_line(&ctrl_path, &format!("{verb} {}", args.id))?;
    Ok(json!({
        "action": verb,
        "id": args.id,
        "controls_file": ctrl_path.display().to_string(),
    }))
}

fn read_done_summary(stage_dir: &Path) -> Result<Option<DatasetSummary>, String> {
    let done_path = stage_dir.join("DONE");
    if !done_path.is_file() {
        return Ok(None);
    }
    let file = File::open(&done_path)
        .map_err(|err| format!("failed to open {}: {err}", done_path.display()))?;
    let summary: DatasetSummary = serde_json::from_reader(file)
        .map_err(|err| format!("failed to parse {}: {err}", done_path.display()))?;
    Ok(Some(summary))
}

fn tool_job_status(ctx: &McpContext, args: IdArgs) -> Result<JsonValue, String> {
    validate_kebab(&args.id, "job id")?;
    let state = load_state_file(&ctx.state_dir)
        .map_err(|err| format!("failed to read queue state: {err}"))?;
    let running_list = read_running(&ctx.state_dir)
        .map_err(|err| format!("failed to read running jobs: {err}"))?;

    let running_entry = running_list.into_iter().find(|r| r.id == args.id);
    let mut datasets = Map::new();
    let job_data_dir = ctx.data_dir.join(&args.id);
    for &stage in DATASET_STAGES {
        let stage_dir = job_data_dir.join(stage);
        if stage_dir.is_dir() {
            let summary = read_done_summary(&stage_dir)?;
            datasets.insert(
                stage.to_string(),
                json!({
                    "done": summary.is_some(),
                    "rows": summary.map(|s| s.rows),
                    "parts": summary.map(|s| s.parts),
                }),
            );
        }
    }

    Ok(json!({
        "id": args.id,
        "queue_state": state.get(&args.id),
        "running": running_entry.is_some(),
        "paused": running_entry.as_ref().is_some_and(|r| r.paused),
        "manual_paused": running_entry.as_ref().is_some_and(|r| r.manual_paused),
        "started_at": running_entry.as_ref().map(|r| r.started_at),
        "datasets": datasets,
    }))
}

fn tool_tail_log(ctx: &McpContext, args: TailLogArgs) -> Result<JsonValue, String> {
    validate_kebab(&args.id, "job id")?;
    let lines = validate_range(args.lines.unwrap_or(50), 1, 500, "lines")?;
    let logs_dir = ctx.state_dir.join("logs");
    let out = tail_log(&logs_dir, &args.id, lines).map_err(|err| err.to_string())?;
    Ok(json!({
        "id": args.id,
        "lines": out,
    }))
}

fn tool_sql_query(ctx: &McpContext, args: SqlQueryArgs) -> Result<JsonValue, String> {
    let max_rows = validate_range(args.max_rows.unwrap_or(100), 1, 1000, "max_rows")?;

    let mut resolved_datasets = Vec::with_capacity(args.datasets.len());
    for ds in &args.datasets {
        validate_kebab(&ds.job, "dataset job")?;
        let Some(stage) = StudyStage::parse(&ds.stage) else {
            return Err(format!(
                "invalid stage '{}': expected frame, dns, tls, crawl, history, classify or confirmed",
                ds.stage
            ));
        };
        if ds.wave.as_deref().is_some_and(|w| !crate::wave::is_wave(w)) {
            return Err("wave must be YYYY-MM-DD".to_string());
        }
        let ds_dir = crate::wave::resolve_stage_dir(
            &ctx.data_dir,
            &ds.job,
            ds.wave.as_deref(),
            stage.as_str(),
        );
        resolved_datasets.push((ds.name.as_str(), ds_dir));
    }

    let opts = AnalyzeOptions {
        memory_limit: "512MB".to_string(),
        threads: 1,
        temp_dir: None,
    };
    let analyzer = Analyzer::open(opts).map_err(|err| err.to_string())?;
    for (name, ds_dir) in resolved_datasets {
        analyzer
            .register(name, &ds_dir)
            .map_err(|err| err.to_string())?;
    }
    analyzer.lock_down().map_err(|err| err.to_string())?;

    let table = analyzer
        .query(&args.sql, max_rows)
        .map_err(|err| err.to_string())?;

    Ok(json!({
        "columns": table.columns,
        "rows": table.rows,
        "truncated": table.truncated,
    }))
}

fn tool_report(ctx: &McpContext, args: ReportArgs) -> Result<JsonValue, String> {
    validate_kebab(&args.job, "job")?;
    validate_kebab(&args.spec, "spec")?;

    let spec_path = ctx.reports_dir.join(format!("{}.toml", args.spec));
    let spec =
        ReportSpec::load(&spec_path).map_err(|err| format!("{}: {err}", spec_path.display()))?;

    let analysis_dir = ctx.data_dir.join(&args.job).join("analysis");
    let out_dir = ctx.data_dir.join(&args.job).join("report");

    let summary = build_report(&spec, &analysis_dir, &out_dir).map_err(|err| err.to_string())?;
    let summary_path = out_dir.join("summary.txt");
    let raw_summary = fs::read_to_string(&summary_path)
        .map_err(|err| format!("failed to read {}: {err}", summary_path.display()))?;
    let truncated_summary: String = raw_summary.chars().take(MAX_REPORT_SUMMARY_CHARS).collect();

    Ok(json!({
        "files": summary.files,
        "summary": truncated_summary,
    }))
}

fn confine_paths_to_dir(paths: &[String], base_dir: &Path) -> Result<Vec<PathBuf>, String> {
    if paths.is_empty() {
        return Ok(Vec::new());
    }
    let canon_base = fs::canonicalize(base_dir)
        .map_err(|err| format!("failed to resolve data_dir {}: {err}", base_dir.display()))?;

    let mut confined = Vec::with_capacity(paths.len());
    for raw in paths {
        let p = Path::new(raw);
        let canon = fs::canonicalize(p)
            .map_err(|err| format!("failed to resolve graph file '{raw}': {err}"))?;
        if !canon.starts_with(&canon_base) {
            return Err(format!(
                "path '{raw}' resolves outside data_dir ({})",
                canon_base.display()
            ));
        }
        confined.push(canon);
    }
    Ok(confined)
}

fn tool_frame_preview(ctx: &McpContext, args: FramePreviewArgs) -> Result<JsonValue, String> {
    let job = load_valid_job_by_id(&ctx.jobs_dir, &args.job)?;
    let n = validate_range(args.n.unwrap_or(20), 1, 100, "n")?;
    if args.sample == Some(0) {
        return Err("sample must be greater than 0".to_string());
    }

    let raw_graphs = args.graph_files.unwrap_or_default();
    let graph_files = confine_paths_to_dir(&raw_graphs, &ctx.data_dir)?;

    let (iter, _) = build_frame_source(&job, &ctx.data_dir, &graph_files, args.sample)
        .map_err(|err| err.to_string())?;

    let mut entries = Vec::with_capacity(n.min(100));
    for entry_res in iter.take(n) {
        let entry = entry_res.map_err(|err| err.to_string())?;
        entries.push(json!({
            "host": entry.host,
            "label": entry.label,
        }));
    }

    Ok(json!({ "entries": entries }))
}

struct SampleCandidate {
    hash: [u8; 32],
    idx: usize,
    row: Vec<StoreValue>,
}

impl PartialEq for SampleCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.hash == other.hash && self.idx == other.idx
    }
}

impl Eq for SampleCandidate {}

impl PartialOrd for SampleCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SampleCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.hash
            .cmp(&other.hash)
            .then_with(|| self.idx.cmp(&other.idx))
    }
}

fn row_hash(seed: &str, idx: usize) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(seed.as_bytes());
    hasher.update(b":");

    let mut buf = [0u8; 20];
    let mut n = idx;
    let mut pos = buf.len();
    if n == 0 {
        pos -= 1;
        buf[pos] = b'0';
    } else {
        while n > 0 {
            pos -= 1;
            buf[pos] = b'0' + (n % 10) as u8;
            n /= 10;
        }
    }
    hasher.update(&buf[pos..]);
    hasher.finalize().into()
}

fn store_value_to_json(val: StoreValue) -> JsonValue {
    match val {
        StoreValue::Str(s) => JsonValue::String(s),
        StoreValue::Int(i) => JsonValue::Number(i.into()),
        StoreValue::Float(f) => Number::from_f64(f).map_or(JsonValue::Null, JsonValue::Number),
        StoreValue::Bool(b) => JsonValue::Bool(b),
        StoreValue::Null => JsonValue::Null,
    }
}

fn tool_sample(ctx: &McpContext, args: SampleArgs) -> Result<JsonValue, String> {
    validate_kebab(&args.job, "job")?;
    let Some(stage) = StudyStage::parse(&args.stage) else {
        return Err(format!(
            "invalid stage '{}': expected frame, dns, tls, crawl, history, classify or confirmed",
            args.stage
        ));
    };
    let n = validate_range(args.n.unwrap_or(20), 1, 100, "n")?;
    let seed = args.seed.as_deref().unwrap_or("0");

    let ds_dir = ctx.data_dir.join(&args.job).join(stage.as_str());
    let ds = Dataset::open(&ds_dir).map_err(|err| err.to_string())?;
    if !ds.is_done() {
        return Err(format!("dataset is not done: {}", ds_dir.display()));
    }
    let col_names: Vec<String> = ds.schema().columns.iter().map(|c| c.name.clone()).collect();

    let mut heap: BinaryHeap<SampleCandidate> = BinaryHeap::with_capacity(n);
    for (idx, row_res) in ds.rows().map_err(|err| err.to_string())?.enumerate() {
        let row = row_res.map_err(|err| err.to_string())?;
        let hash = row_hash(seed, idx);
        if heap.len() < n {
            heap.push(SampleCandidate { hash, idx, row });
        } else if let Some(mut top) = heap.peek_mut() {
            if (hash, idx) < (top.hash, top.idx) {
                *top = SampleCandidate { hash, idx, row };
            }
        }
    }

    let mut selected = heap.into_vec();
    selected.sort_by_key(|c| c.idx);

    let mut rows_json = Vec::with_capacity(selected.len());
    for candidate in selected {
        let mut obj = Map::with_capacity(col_names.len());
        for (col, val) in col_names.iter().zip(candidate.row) {
            obj.insert(col.clone(), store_value_to_json(val));
        }
        rows_json.push(JsonValue::Object(obj));
    }

    Ok(json!({
        "job": args.job,
        "stage": stage.as_str(),
        "seed": seed,
        "rows": rows_json,
    }))
}

fn tool_list_templates(ctx: &McpContext) -> Result<JsonValue, String> {
    let paths = sorted_toml_entries(&ctx.templates_dir)?;
    let mut names = Vec::with_capacity(paths.len());
    for path in paths {
        if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
            names.push(stem.to_string());
        }
    }
    Ok(json!({ "templates": names }))
}
