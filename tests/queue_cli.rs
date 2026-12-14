use std::fs;
use std::process::Command;

use tempfile::TempDir;

#[test]
fn cli_queue_units_writes_both_files() {
    let out = TempDir::new().unwrap();
    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");

    let status = Command::new(bin)
        .args([
            "queue",
            "units",
            "--exe",
            "/usr/bin/nosyjackdaw",
            "--jobs-dir",
            "/etc/nj/jobs",
            "--state-dir",
            "/var/lib/nj/state",
            "--out-dir",
        ])
        .arg(out.path())
        .status()
        .unwrap();

    assert!(status.success());
    let queue_unit = fs::read_to_string(out.path().join("nosyjackdaw-queue.service")).unwrap();
    let job_unit = fs::read_to_string(out.path().join("nosyjackdaw-job@.service")).unwrap();

    assert!(!queue_unit.contains('\r'));
    assert!(!job_unit.contains('\r'));
    assert!(queue_unit.contains(
        "/usr/bin/nosyjackdaw queue run --jobs-dir /etc/nj/jobs --state-dir /var/lib/nj/state --data-dir data"
    ));
    assert!(job_unit.contains("/usr/bin/nosyjackdaw job run --data-dir data /etc/nj/jobs/%i.toml"));
}

#[test]
fn cli_queue_run_once_with_invalid_job_exits_one() {
    let jobs_dir = TempDir::new().unwrap();
    let state_dir = TempDir::new().unwrap();
    fs::write(jobs_dir.path().join("broken.toml"), "id = \"Invalid_ID\"\n").unwrap();

    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");
    let output = Command::new(bin)
        .args(["queue", "run", "--jobs-dir"])
        .arg(jobs_dir.path())
        .args(["--state-dir"])
        .arg(state_dir.path())
        .arg("--once")
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
}
