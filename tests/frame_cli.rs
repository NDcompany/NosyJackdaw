use std::fs;
use std::path::Path;
use std::process::Command;

use tempfile::TempDir;

fn write_file_job(job_path: &Path, hosts_path: &Path) {
    let hosts_toml = hosts_path.to_string_lossy().replace('\\', "/");
    let toml = format!(
        r#"id = "sample-frame-job"
owner = "researcher"
question = "Which sample sites are active?"
resource_class = "light"
uses_common_crawl = false
retention_days = 30
stages = ["frame", "homepage"]
checks = ["status-code"]

[frame]
source = "file"
path = "{hosts_toml}"

[schedule]
every = "manual"

[output]
dir = "out"
formats = ["parquet"]
"#
    );
    fs::write(job_path, toml).unwrap();
}

#[test]
fn cli_frame_build_writes_done_and_second_run_skips() {
    let dir = TempDir::new().unwrap();
    let hosts_path = dir.path().join("hosts.txt");
    let job_path = dir.path().join("job.toml");
    let data_dir = dir.path().join("data");

    fs::write(
        &hosts_path,
        "https://Example.com/page\nwww.example.org\nexample.com\n",
    )
    .unwrap();
    write_file_job(&job_path, &hosts_path);

    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");

    let first = Command::new(bin)
        .args(["frame", "build"])
        .arg(&job_path)
        .args(["--data-dir"])
        .arg(&data_dir)
        .output()
        .unwrap();

    assert!(
        first.status.success(),
        "first run failed: {}",
        String::from_utf8_lossy(&first.stderr)
    );
    let stdout1 = String::from_utf8_lossy(&first.stdout);
    assert!(stdout1.contains("rows=2"), "unexpected stdout: {stdout1}");
    assert!(data_dir
        .join("sample-frame-job")
        .join("frame")
        .join("DONE")
        .is_file());

    let second = Command::new(bin)
        .args(["frame", "build"])
        .arg(&job_path)
        .args(["--data-dir"])
        .arg(&data_dir)
        .output()
        .unwrap();

    assert!(second.status.success());
    let stdout2 = String::from_utf8_lossy(&second.stdout);
    assert!(
        stdout2.contains("frame already done"),
        "expected 'frame already done', got: {stdout2}"
    );
}

#[test]
fn cli_frame_preview_prints_n_lines_without_writing() {
    let dir = TempDir::new().unwrap();
    let hosts_path = dir.path().join("hosts.txt");
    let job_path = dir.path().join("job.toml");
    let data_dir = dir.path().join("data");

    fs::write(
        &hosts_path,
        "one.example.com\ntwo.example.com\nthree.example.com\n",
    )
    .unwrap();
    write_file_job(&job_path, &hosts_path);

    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");
    let output = Command::new(bin)
        .args(["frame", "preview"])
        .arg(&job_path)
        .args(["--data-dir"])
        .arg(&data_dir)
        .args(["--n", "2"])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "preview failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, vec!["one.example.com\t", "two.example.com\t"]);
    assert!(!data_dir.exists());
}
