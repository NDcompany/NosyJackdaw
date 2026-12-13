//! Integration tests for MCP JSON-RPC protocol, tools, path safety, HTTP, and stdio.

use std::fs;
use std::io::{BufRead, BufReader, Cursor, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;

use nosyjackdaw::job::{Job, ResourceClass};
use nosyjackdaw::mcp::transport::{bind_http, serve_http_server, serve_stdio_io};
use nosyjackdaw::mcp::{handle_message, McpContext};
use nosyjackdaw::queue::sched::{JobState, RunningInfo};
use nosyjackdaw::store::dataset::{ColType, Column, DatasetWriter, Schema, Value, WriterOptions};
use serde_json::{json, Value as JsonValue};
use tempfile::TempDir;

struct TestEnv {
    _dir: TempDir,
    ctx: McpContext,
}

impl TestEnv {
    fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let root = dir.path();
        let jobs_dir = root.join("jobs");
        let state_dir = root.join("state");
        let data_dir = root.join("data");
        let templates_dir = root.join("templates");
        let reports_dir = root.join("reports");
        for d in [
            &jobs_dir,
            &state_dir,
            &data_dir,
            &templates_dir,
            &reports_dir,
        ] {
            fs::create_dir_all(d).unwrap();
        }
        Self {
            _dir: dir,
            ctx: McpContext {
                jobs_dir,
                state_dir,
                data_dir,
                templates_dir,
                reports_dir,
            },
        }
    }
}

fn call_rpc(ctx: &McpContext, req: JsonValue) -> JsonValue {
    let raw = handle_message(ctx, &req.to_string()).expect("expected response");
    assert!(!raw.contains('\n'), "response contained newline: {raw}");
    serde_json::from_str(&raw).unwrap()
}

fn call_tool(ctx: &McpContext, name: &str, args: JsonValue) -> (bool, JsonValue) {
    let resp = call_rpc(
        ctx,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": name,
                "arguments": args
            }
        }),
    );
    let result = &resp["result"];
    let is_error = result["isError"].as_bool().unwrap();
    let text = result["content"][0]["text"].as_str().unwrap();
    let body = serde_json::from_str(text).unwrap_or_else(|_| JsonValue::String(text.to_string()));
    (is_error, body)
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
fn mcp_protocol_basics() {
    let env = TestEnv::new();

    // Initialize version negotiation.
    for client_ver in ["2024-11-05", "2025-03-26", "2025-06-18"] {
        let resp = call_rpc(
            &env.ctx,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": client_ver }
            }),
        );
        assert_eq!(resp["result"]["protocolVersion"], client_ver);
        assert_eq!(resp["result"]["capabilities"], json!({ "tools": {} }));
        assert_eq!(resp["result"]["serverInfo"]["name"], "nosyjackdaw");
    }

    let fallback = call_rpc(
        &env.ctx,
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "initialize",
            "params": { "protocolVersion": "1999-01-01" }
        }),
    );
    assert_eq!(fallback["result"]["protocolVersion"], "2025-06-18");

    // Notification yields None.
    assert!(handle_message(
        &env.ctx,
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#
    )
    .is_none());

    // Ping.
    let ping = call_rpc(
        &env.ctx,
        json!({"jsonrpc": "2.0", "id": 3, "method": "ping"}),
    );
    assert_eq!(ping["result"], json!({}));

    // Unknown method -> -32601.
    let unknown = call_rpc(
        &env.ctx,
        json!({"jsonrpc": "2.0", "id": 4, "method": "nope/method"}),
    );
    assert_eq!(unknown["error"]["code"], -32601);

    // Invalid JSON -> -32700 with id null.
    let bad_json: JsonValue =
        serde_json::from_str(&handle_message(&env.ctx, "{not-json").unwrap()).unwrap();
    assert_eq!(bad_json["id"], JsonValue::Null);
    assert_eq!(bad_json["error"]["code"], -32700);

    // Batch array -> -32600.
    let batch: JsonValue = serde_json::from_str(
        &handle_message(&env.ctx, r#"[{"jsonrpc":"2.0","id":1,"method":"ping"}]"#).unwrap(),
    )
    .unwrap();
    assert_eq!(batch["error"]["code"], -32600);

    // Bad params -> -32602.
    let bad_params = call_rpc(
        &env.ctx,
        json!({"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": "bad"}),
    );
    assert_eq!(bad_params["error"]["code"], -32602);

    let unknown_tool = call_rpc(
        &env.ctx,
        json!({"jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": {"name": "no_such_tool", "arguments": {}}}),
    );
    assert_eq!(unknown_tool["error"]["code"], -32602);

    // tools/list returns exact tool set with object schemas.
    let list = call_rpc(
        &env.ctx,
        json!({"jsonrpc": "2.0", "id": 7, "method": "tools/list"}),
    );
    let tools = list["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        vec![
            "list_jobs",
            "create_job_from_template",
            "start_job",
            "pause_job",
            "resume_job",
            "stop_job",
            "job_status",
            "tail_log",
            "sql_query",
            "report",
            "frame_preview",
            "sample_for_hand_checks",
            "list_templates",
        ]
    );
    for tool in tools {
        let desc = tool["description"].as_str().unwrap();
        assert!(!desc.is_empty());
        assert!(!desc.contains('\u{2014}') && !desc.contains('\u{2013}'));
        let schema = &tool["inputSchema"];
        assert_eq!(schema["type"], "object");
        assert!(schema["properties"].is_object());
        assert!(schema["required"].is_array());
        assert_eq!(schema["additionalProperties"], false);
    }
}

#[test]
fn mcp_tools_list_create_queue_status_and_tail() {
    let env = TestEnv::new();
    let hosts = env._dir.path().join("hosts.txt");
    fs::write(&hosts, "example.com\n").unwrap();

    // Copy repo template into temp templates_dir.
    let repo_tpl = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("templates")
        .join("email-security.toml");
    fs::copy(&repo_tpl, env.ctx.templates_dir.join("email-security.toml")).unwrap();
    fs::write(env.ctx.templates_dir.join("other-tpl.toml"), "id = \"x\"\n").unwrap();

    // list_templates success & unknown arg failure.
    let (err, tpls) = call_tool(&env.ctx, "list_templates", json!({}));
    assert!(!err);
    assert_eq!(tpls["templates"], json!(["email-security", "other-tpl"]));
    let (err, _) = call_tool(&env.ctx, "list_templates", json!({"extra": 1}));
    assert!(err);

    // create_job_from_template with quotes and backslash escapes cleanly.
    let hostile_q = r#"Do "small" sites use \SPF?"#;
    let (err, created) = call_tool(
        &env.ctx,
        "create_job_from_template",
        json!({
            "template": "email-security",
            "id": "email-study-1",
            "question": hostile_q,
            "owner": "Team \"A\""
        }),
    );
    assert!(!err, "create failed: {created}");
    let created_path = env.ctx.jobs_dir.join("email-study-1.toml");
    let parsed = Job::load(&created_path).unwrap();
    assert!(parsed.validate().is_empty());
    assert_eq!(parsed.question, hostile_q);
    assert_eq!(parsed.owner, "Team \"A\"");

    // Refuses overwrite.
    let (err, _) = call_tool(
        &env.ctx,
        "create_job_from_template",
        json!({
            "template": "email-security",
            "id": "email-study-1",
            "question": "Another?"
        }),
    );
    assert!(err);

    // Rejects newline control character and writes nothing.
    let (err, _) = call_tool(
        &env.ctx,
        "create_job_from_template",
        json!({
            "template": "email-security",
            "id": "email-study-bad",
            "question": "line1\nline2"
        }),
    );
    assert!(err);
    assert!(!env.ctx.jobs_dir.join("email-study-bad.toml").exists());

    // Invalid job file in jobs_dir for list_jobs, plus queue state.
    fs::write(
        env.ctx.jobs_dir.join("broken-job.toml"),
        "not = valid = toml",
    )
    .unwrap();
    let mut state = std::collections::BTreeMap::new();
    state.insert(
        "email-study-1".to_string(),
        JobState {
            last_started: Some(100),
            last_finished: Some(200),
            last_ok: Some(true),
            waiting: None,
        },
    );
    fs::write(
        env.ctx.state_dir.join("queue-state.json"),
        serde_json::to_string(&state).unwrap(),
    )
    .unwrap();

    let (err, listed) = call_tool(&env.ctx, "list_jobs", json!({}));
    assert!(!err);
    let jobs = listed["jobs"].as_array().unwrap();
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[0]["id"], "broken-job");
    assert_eq!(jobs[0]["valid"], false);
    assert_eq!(jobs[1]["id"], "email-study-1");
    assert_eq!(jobs[1]["valid"], true);
    assert_eq!(jobs[1]["queue_state"]["last_ok"], true);

    // list_jobs failure on unknown argument.
    let (err, _) = call_tool(&env.ctx, "list_jobs", json!({"foo": "bar"}));
    assert!(err);

    // start_job, pause_job, resume_job, stop_job.
    let (err, _) = call_tool(&env.ctx, "start_job", json!({"id": "email-study-1"}));
    assert!(!err);
    assert_eq!(
        fs::read_to_string(env.ctx.state_dir.join("requests.txt")).unwrap(),
        "email-study-1\n"
    );
    let (err, _) = call_tool(&env.ctx, "start_job", json!({"id": "missing-job"}));
    assert!(err);

    for (tool, line) in [
        ("pause_job", "pause email-study-1"),
        ("resume_job", "resume email-study-1"),
        ("stop_job", "stop email-study-1"),
    ] {
        let (err, _) = call_tool(&env.ctx, tool, json!({"id": "email-study-1"}));
        assert!(!err);
        let controls = fs::read_to_string(env.ctx.state_dir.join("controls.txt")).unwrap();
        assert!(controls.lines().any(|l| l == line));
    }

    // job_status with DONE dataset and running.json.
    write_dns_dataset(
        &env.ctx.data_dir.join("email-study-1").join("dns"),
        &[("a.com", 10), ("b.com", 20)],
    );
    let running = vec![RunningInfo {
        id: "email-study-1".to_string(),
        started_at: 300,
        paused: true,
        manual_paused: true,
        class: ResourceClass::Light,
    }];
    fs::write(
        env.ctx.state_dir.join("running.json"),
        serde_json::to_string(&running).unwrap(),
    )
    .unwrap();

    let (err, status) = call_tool(&env.ctx, "job_status", json!({"id": "email-study-1"}));
    assert!(!err);
    assert_eq!(status["running"], true);
    assert_eq!(status["paused"], true);
    assert_eq!(status["datasets"]["dns"]["done"], true);
    assert_eq!(status["datasets"]["dns"]["rows"], 2);
    assert_eq!(status["datasets"]["dns"]["parts"], 1);

    // tail_log success and failure (> 500 lines).
    let logs_dir = env.ctx.state_dir.join("logs");
    fs::create_dir_all(&logs_dir).unwrap();
    fs::write(logs_dir.join("email-study-1.log"), "l1\nl2\nl3\n").unwrap();
    let (err, tailed) = call_tool(
        &env.ctx,
        "tail_log",
        json!({"id": "email-study-1", "lines": 2}),
    );
    assert!(!err);
    assert_eq!(tailed["lines"], json!(["l2", "l3"]));

    let (err, _) = call_tool(
        &env.ctx,
        "tail_log",
        json!({"id": "email-study-1", "lines": 501}),
    );
    assert!(err);
}

#[test]
fn mcp_tools_sql_report_frame_preview_sample_and_path_safety() {
    let env = TestEnv::new();

    // Prepare dataset with 5 rows.
    let rows = vec![
        ("a.example", 1),
        ("b.example", 2),
        ("c.example", 3),
        ("d.example", 4),
        ("e.example", 5),
    ];
    write_dns_dataset(&env.ctx.data_dir.join("study-a").join("dns"), &rows);

    // sql_query SELECT + truncation.
    let (err, res) = call_tool(
        &env.ctx,
        "sql_query",
        json!({
            "sql": "SELECT host, score FROM dns ORDER BY score ASC",
            "datasets": [{"name": "dns", "job": "study-a", "stage": "dns"}],
            "max_rows": 3
        }),
    );
    assert!(!err, "sql_query failed: {res}");
    assert_eq!(res["columns"], json!(["host", "score"]));
    assert_eq!(res["rows"].as_array().unwrap().len(), 3);
    assert_eq!(res["truncated"], true);

    // sql_query rejects DROP and read_csv.
    for bad_sql in ["DROP TABLE dns", "SELECT * FROM read_csv('x.csv')"] {
        let (err, _) = call_tool(
            &env.ctx,
            "sql_query",
            json!({
                "sql": bad_sql,
                "datasets": [{"name": "dns", "job": "study-a", "stage": "dns"}]
            }),
        );
        assert!(err, "expected rejection for {bad_sql}");
    }

    // report end to end and missing spec failure.
    let analysis_dir = env.ctx.data_dir.join("study-a").join("analysis");
    fs::create_dir_all(&analysis_dir).unwrap();
    fs::write(
        analysis_dir.join("scores.csv"),
        "host,score\na.example,10\n",
    )
    .unwrap();
    fs::write(
        env.ctx.reports_dir.join("summary-spec.toml"),
        r#"
title = "Study A"
[[section]]
heading = "Scores"
query = "scores"
chart = "bar"
label_col = "host"
value_col = "score"
"#,
    )
    .unwrap();

    let (err, rep) = call_tool(
        &env.ctx,
        "report",
        json!({"job": "study-a", "spec": "summary-spec"}),
    );
    assert!(!err, "report failed: {rep}");
    assert!(rep["summary"].as_str().unwrap().contains("Study A"));
    assert!(rep["files"]
        .as_array()
        .unwrap()
        .iter()
        .any(|f| f == "report.html"));

    let (err, _) = call_tool(
        &env.ctx,
        "report",
        json!({"job": "study-a", "spec": "missing-spec"}),
    );
    assert!(err);

    // frame_preview for file source + graph_files confinement.
    let hosts_file = env._dir.path().join("hosts.txt");
    fs::write(&hosts_file, "one.com\ntwo.com\nthree.com\n").unwrap();
    write_sample_job(
        &env.ctx.jobs_dir.join("file-job.toml"),
        "file-job",
        &hosts_file,
    );

    let (err, prev) = call_tool(
        &env.ctx,
        "frame_preview",
        json!({"job": "file-job", "n": 2}),
    );
    assert!(!err, "frame_preview failed: {prev}");
    assert_eq!(prev["entries"].as_array().unwrap().len(), 2);
    assert_eq!(prev["entries"][0]["host"], "one.com");

    // Common Crawl job with graph file outside data_dir rejected, inside data_dir allowed.
    let rules_file = env._dir.path().join("rules.toml");
    fs::write(&rules_file, "[filter]\ntlds = [\"com\"]\n").unwrap();
    let rules_toml = rules_file.to_string_lossy().replace('\\', "/");
    fs::write(
        env.ctx.jobs_dir.join("cc-job.toml"),
        format!(
            r#"id = "cc-job"
owner = "N&D Co."
question = "CC?"
resource_class = "heavy"
uses_common_crawl = true
retention_days = 30
stages = ["frame"]
checks = ["ok"]
[frame]
source = "common_crawl"
rules = "{rules_toml}"
[schedule]
every = "weekly"
[output]
dir = "results/cc-job"
formats = ["parquet"]
"#
        ),
    )
    .unwrap();

    let outside_graph = env._dir.path().join("outside-graph.txt");
    fs::write(&outside_graph, "1\tcom.outside\n").unwrap();
    let (err, _) = call_tool(
        &env.ctx,
        "frame_preview",
        json!({
            "job": "cc-job",
            "graph_files": [outside_graph.to_string_lossy()]
        }),
    );
    assert!(err, "graph file outside data_dir must be rejected");

    let inside_graph = env.ctx.data_dir.join("inside-graph.txt");
    fs::write(&inside_graph, "1\tcom.inside\n").unwrap();
    let (err, cc_prev) = call_tool(
        &env.ctx,
        "frame_preview",
        json!({
            "job": "cc-job",
            "graph_files": [inside_graph.to_string_lossy()]
        }),
    );
    assert!(!err, "inside graph failed: {cc_prev}");
    assert_eq!(cc_prev["entries"][0]["host"], "inside.com");

    // sample_for_hand_checks determinism, seed sensitivity, count, original order.
    let (err, s1) = call_tool(
        &env.ctx,
        "sample_for_hand_checks",
        json!({"job": "study-a", "stage": "dns", "n": 3, "seed": "seed-1"}),
    );
    assert!(!err, "sample failed: {s1}");
    let (err, s2) = call_tool(
        &env.ctx,
        "sample_for_hand_checks",
        json!({"job": "study-a", "stage": "dns", "n": 3, "seed": "seed-1"}),
    );
    assert!(!err);
    assert_eq!(s1["rows"], s2["rows"]);

    let r_arr = s1["rows"].as_array().unwrap();
    assert_eq!(r_arr.len(), 3);
    let scores1: Vec<i64> = r_arr.iter().map(|r| r["score"].as_i64().unwrap()).collect();
    assert!(
        scores1.windows(2).all(|w| w[0] < w[1]),
        "not in original row order: {scores1:?}"
    );

    // Try a few other seeds to verify seed changes selection.
    let mut found_diff = false;
    for alt in ["seed-2", "seed-3", "seed-4", "seed-5"] {
        let (err, s_alt) = call_tool(
            &env.ctx,
            "sample_for_hand_checks",
            json!({"job": "study-a", "stage": "dns", "n": 3, "seed": alt}),
        );
        assert!(!err);
        if s_alt["rows"] != s1["rows"] {
            found_diff = true;
            break;
        }
    }
    assert!(found_diff, "different seeds produced identical samples");

    let (err, _) = call_tool(
        &env.ctx,
        "sample_for_hand_checks",
        json!({"job": "missing-job", "stage": "dns"}),
    );
    assert!(err);

    // Path safety across every tool taking an id.
    for bad_id in ["../evil", "a/b", "a\\b"] {
        for tool in [
            "start_job",
            "pause_job",
            "resume_job",
            "stop_job",
            "job_status",
            "tail_log",
        ] {
            let (err, _) = call_tool(&env.ctx, tool, json!({"id": bad_id}));
            assert!(err, "{tool} accepted bad id {bad_id}");
        }
        let (err, _) = call_tool(
            &env.ctx,
            "create_job_from_template",
            json!({"template": "email-security", "id": bad_id, "question": "q"}),
        );
        assert!(err);
        let (err, _) = call_tool(
            &env.ctx,
            "create_job_from_template",
            json!({"template": bad_id, "id": "ok-id", "question": "q"}),
        );
        assert!(err);
        let (err, _) = call_tool(
            &env.ctx,
            "sql_query",
            json!({"sql": "SELECT 1", "datasets": [{"name": "d", "job": bad_id, "stage": "dns"}]}),
        );
        assert!(err);
        let (err, _) = call_tool(
            &env.ctx,
            "report",
            json!({"job": bad_id, "spec": "summary-spec"}),
        );
        assert!(err);
        let (err, _) = call_tool(
            &env.ctx,
            "report",
            json!({"job": "study-a", "spec": bad_id}),
        );
        assert!(err);
        let (err, _) = call_tool(&env.ctx, "frame_preview", json!({"job": bad_id}));
        assert!(err);
        let (err, _) = call_tool(
            &env.ctx,
            "sample_for_hand_checks",
            json!({"job": bad_id, "stage": "dns"}),
        );
        assert!(err);
    }
}

fn send_raw_http(addr: std::net::SocketAddr, req: &str) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream.write_all(req.as_bytes()).unwrap();
    stream.shutdown(std::net::Shutdown::Write).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status_line = head.lines().next().unwrap_or("");
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    (status, head.to_string(), body.to_string())
}

#[test]
fn mcp_http_transport_auth_origin_methods_and_dispatch() {
    let env = TestEnv::new();

    // Short token refuses to start.
    assert!(bind_http("127.0.0.1:0", "too-short-token").is_err());

    let token = "0123456789abcdef0123456789abcdef";
    let server = bind_http("127.0.0.1:0", token).unwrap();
    let addr = server.server_addr().to_ip().unwrap();
    let ctx = env.ctx.clone();
    let _handle = thread::spawn(move || {
        let _ = serve_http_server(&ctx, server, token);
    });

    let init_body = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}"#;

    // No token -> 401.
    let (status, _, _) = send_raw_http(
        addr,
        &format!(
            "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            init_body.len(),
            init_body
        ),
    );
    assert_eq!(status, 401);

    // Wrong token -> 401.
    let (status, _, _) = send_raw_http(
        addr,
        &format!(
            "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer wrongtoken0000000000000000000000\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            init_body.len(),
            init_body
        ),
    );
    assert_eq!(status, 401);

    // Good token initialize -> 200 JSON.
    let (status, head, body) = send_raw_http(
        addr,
        &format!(
            "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nOrigin: http://localhost:3000\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            init_body.len(),
            init_body
        ),
    );
    assert_eq!(status, 200);
    assert!(head.to_ascii_lowercase().contains("application/json"));
    let parsed: JsonValue = serde_json::from_str(&body).unwrap();
    assert_eq!(parsed["result"]["protocolVersion"], "2025-06-18");

    // Bad Origin -> 403.
    let (status, _, _) = send_raw_http(
        addr,
        &format!(
            "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nOrigin: https://evil.example\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            init_body.len(),
            init_body
        ),
    );
    assert_eq!(status, 403);

    // GET /mcp -> 405.
    let (status, _, _) = send_raw_http(
        addr,
        &format!(
            "GET /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
        ),
    );
    assert_eq!(status, 405);

    // Wrong path -> 404.
    let (status, _, _) = send_raw_http(
        addr,
        &format!(
            "POST /other HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
        ),
    );
    assert_eq!(status, 404);

    // Notification -> 202 with empty body.
    let notif = r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#;
    let (status, _, body) = send_raw_http(
        addr,
        &format!(
            "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            notif.len(),
            notif
        ),
    );
    assert_eq!(status, 202);
    assert!(body.is_empty());

    // Body > 1 MB -> 413.
    let big_len = 1024 * 1024 + 10;
    let big_body = "x".repeat(big_len);
    let (status, _, _) = send_raw_http(
        addr,
        &format!(
            "POST /mcp HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\nContent-Length: {big_len}\r\nConnection: close\r\n\r\n{big_body}"
        ),
    );
    assert_eq!(status, 413);
}

#[test]
fn mcp_stdio_oversized_line_returns_32600_and_continues() {
    let env = TestEnv::new();
    let mut input = "x".repeat(1024 * 1024 + 5);
    input.push('\n');
    input.push_str(r#"{"jsonrpc":"2.0","id":9,"method":"ping"}"#);
    input.push('\n');

    let mut out = Vec::new();
    serve_stdio_io(
        &env.ctx,
        BufReader::new(Cursor::new(input.as_bytes())),
        &mut out,
    )
    .unwrap();

    let text = String::from_utf8(out).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 2);
    let first: JsonValue = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(first["error"]["code"], -32600);
    let second: JsonValue = serde_json::from_str(lines[1]).unwrap();
    assert_eq!(second["id"], 9);
    assert_eq!(second["result"], json!({}));
}

#[test]
fn mcp_cli_stdio_round_trip_and_missing_http_token_fails() {
    let env = TestEnv::new();
    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");

    let mut child = Command::new(bin)
        .args(["mcp", "--jobs-dir"])
        .arg(&env.ctx.jobs_dir)
        .args(["--state-dir"])
        .arg(&env.ctx.state_dir)
        .args(["--data-dir"])
        .arg(&env.ctx.data_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    writeln!(
        stdin,
        r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"protocolVersion":"2025-06-18"}}}}"#
    )
    .unwrap();
    stdin.flush().unwrap();

    let mut line1 = String::new();
    stdout.read_line(&mut line1).unwrap();
    let resp1: JsonValue = serde_json::from_str(&line1).unwrap();
    assert_eq!(resp1["id"], 1);
    assert_eq!(resp1["result"]["serverInfo"]["name"], "nosyjackdaw");

    writeln!(stdin, r#"{{"jsonrpc":"2.0","id":2,"method":"tools/list"}}"#).unwrap();
    stdin.flush().unwrap();

    let mut line2 = String::new();
    stdout.read_line(&mut line2).unwrap();
    let resp2: JsonValue = serde_json::from_str(&line2).unwrap();
    assert_eq!(resp2["id"], 2);
    assert_eq!(resp2["result"]["tools"].as_array().unwrap().len(), 13);

    drop(stdin);
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(0));

    // HTTP mode without token in environment refuses to start.
    let no_tok = Command::new(bin)
        .args(["mcp", "--jobs-dir"])
        .arg(&env.ctx.jobs_dir)
        .args(["--state-dir"])
        .arg(&env.ctx.state_dir)
        .args(["--data-dir"])
        .arg(&env.ctx.data_dir)
        .args([
            "--http",
            "127.0.0.1:0",
            "--token-env",
            "NOSYJACKDAW_TEST_MISSING_TOK",
        ])
        .env_remove("NOSYJACKDAW_TEST_MISSING_TOK")
        .output()
        .unwrap();
    assert!(!no_tok.status.success());
}
