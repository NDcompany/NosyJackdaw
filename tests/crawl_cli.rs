use std::fs;
use std::path::Path;
use std::process::Command;

use nosyjackdaw::frame::{write_frame, FrameEntry};
use tempfile::TempDir;

fn write_job(job_path: &Path, id: &str, stages: &str, uses_common_crawl: bool) {
    let toml = format!(
        r#"id = "{id}"
owner = "researcher"
question = "Which sample sites are active?"
resource_class = "light"
uses_common_crawl = {uses_common_crawl}
retention_days = 30
stages = {stages}
checks = ["status-code"]

[frame]
source = "file"
path = "hosts.txt"

[schedule]
every = "manual"

[output]
dir = "out"
formats = ["parquet"]
"#
    );
    fs::write(job_path, toml).unwrap();
}

fn write_done_frame(data_dir: &Path, job_id: &str) {
    let frame_dir = data_dir.join(job_id).join("frame");
    let entries = vec![Ok(FrameEntry {
        host: "example.com".to_string(),
        label: None,
    })];
    write_frame(entries.into_iter(), &frame_dir, "file").unwrap();
}

#[test]
fn cli_crawl_run_requires_stage_and_reports_unavailable() {
    let dir = TempDir::new().unwrap();
    let data_dir = dir.path().join("data");
    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");

    let missing_stage_job = dir.path().join("no-crawl.toml");
    write_job(&missing_stage_job, "no-crawl", r#"["frame", "dns"]"#, false);
    let out_missing = Command::new(bin)
        .args(["crawl", "run"])
        .arg(&missing_stage_job)
        .args(["--data-dir"])
        .arg(&data_dir)
        .output()
        .unwrap();
    assert_eq!(out_missing.status.code(), Some(1));

    let valid_job = dir.path().join("crawl-job.toml");
    write_job(&valid_job, "crawl-job", r#"["frame", "homepage"]"#, false);
    write_done_frame(&data_dir, "crawl-job");

    let out_valid = Command::new(bin)
        .env("SHOUTING_TOAD_BIN", "/nonexistent/shouting-toad")
        .args(["crawl", "run"])
        .arg(&valid_job)
        .args(["--data-dir"])
        .arg(&data_dir)
        .output()
        .unwrap();
    assert_eq!(out_valid.status.code(), Some(2));

    let stderr = String::from_utf8_lossy(&out_valid.stderr);
    #[cfg(not(feature = "shouting-toad"))]
    assert!(
        stderr
            .contains("crawl is not available in this build: build with --features shouting-toad"),
        "unexpected stderr: {stderr}"
    );
    #[cfg(feature = "shouting-toad")]
    assert!(
        stderr.contains("ShoutingToad binary not found"),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn cli_history_run_requires_stage_and_reports_unavailable() {
    let dir = TempDir::new().unwrap();
    let data_dir = dir.path().join("data");
    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");

    let missing_stage_job = dir.path().join("no-history.toml");
    write_job(
        &missing_stage_job,
        "no-history",
        r#"["frame", "dns"]"#,
        false,
    );
    let out_missing = Command::new(bin)
        .args(["history", "run"])
        .arg(&missing_stage_job)
        .args(["--data-dir"])
        .arg(&data_dir)
        .args(["--from-year", "2020", "--to-year", "2024"])
        .output()
        .unwrap();
    assert_eq!(out_missing.status.code(), Some(1));

    let valid_job = dir.path().join("history-job.toml");
    write_job(&valid_job, "history-job", r#"["frame", "history"]"#, true);
    write_done_frame(&data_dir, "history-job");

    let out_valid = Command::new(bin)
        .env("SHOUTING_TOAD_BIN", "/nonexistent/shouting-toad")
        .args(["history", "run"])
        .arg(&valid_job)
        .args(["--data-dir"])
        .arg(&data_dir)
        .args(["--from-year", "2020", "--to-year", "2024"])
        .output()
        .unwrap();
    assert_eq!(out_valid.status.code(), Some(2));

    let stderr = String::from_utf8_lossy(&out_valid.stderr);
    #[cfg(not(feature = "shouting-toad"))]
    assert!(
        stderr.contains(
            "history is not available in this build: build with --features shouting-toad"
        ),
        "unexpected stderr: {stderr}"
    );
    #[cfg(feature = "shouting-toad")]
    assert!(
        stderr.contains("ShoutingToad binary not found"),
        "unexpected stderr: {stderr}"
    );
}
