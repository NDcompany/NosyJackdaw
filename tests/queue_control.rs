use std::fs;
use std::process::Command;

use nosyjackdaw::job::ResourceClass;
use nosyjackdaw::queue::sched::RunningInfo;
use tempfile::TempDir;

#[test]
fn cli_queue_pause_resume_stop_write_controls_and_reject_bad_id() {
    let state_dir = TempDir::new().unwrap();
    let nested = state_dir.path().join("sub");
    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");

    for (verb, id) in [("pause", "job-a"), ("resume", "job-a"), ("stop", "job-b")] {
        let status = Command::new(bin)
            .args(["queue", verb, id, "--state-dir"])
            .arg(&nested)
            .status()
            .unwrap();
        assert!(status.success(), "{verb} {id} failed");
    }

    let controls = fs::read_to_string(nested.join("controls.txt")).unwrap();
    assert_eq!(controls, "pause job-a\nresume job-a\nstop job-b\n");

    let bad = Command::new(bin)
        .args(["queue", "pause", "../escape", "--state-dir"])
        .arg(&nested)
        .output()
        .unwrap();
    assert!(!bad.status.success());
}

#[test]
fn cli_queue_tail_prints_last_lines_of_prepared_log() {
    let state_dir = TempDir::new().unwrap();
    let logs_dir = state_dir.path().join("logs");
    fs::create_dir_all(&logs_dir).unwrap();
    fs::write(
        logs_dir.join("sample-job.log"),
        "line-1\nline-2\nline-3\nline-4\n",
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");
    let output = Command::new(bin)
        .args(["queue", "tail", "sample-job", "--state-dir"])
        .arg(state_dir.path())
        .args(["--lines", "2"])
        .output()
        .unwrap();

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, vec!["line-3", "line-4"]);
}

#[test]
fn cli_queue_status_prints_running_before_job_state() {
    let state_dir = TempDir::new().unwrap();
    let running = vec![
        RunningInfo {
            id: "alpha".to_string(),
            started_at: 100,
            paused: true,
            manual_paused: true,
            class: ResourceClass::Heavy,
        },
        RunningInfo {
            id: "beta".to_string(),
            started_at: 200,
            paused: false,
            manual_paused: false,
            class: ResourceClass::Light,
        },
    ];
    fs::write(
        state_dir.path().join("running.json"),
        serde_json::to_string(&running).unwrap(),
    )
    .unwrap();
    fs::write(
        state_dir.path().join("queue-state.json"),
        r#"{"alpha":{"last_started":100,"last_finished":null,"last_ok":null}}"#,
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");
    let output = Command::new(bin)
        .args(["queue", "status", "--state-dir"])
        .arg(state_dir.path())
        .output()
        .unwrap();

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines[0], "running: alpha (paused)");
    assert_eq!(lines[1], "running: beta");
    assert!(lines[2].starts_with("alpha: "));
}
