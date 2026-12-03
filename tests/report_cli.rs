use std::fs;
use std::process::Command;

use tempfile::tempdir;

#[test]
fn cli_report_build_writes_outputs_and_prints_files() {
    let dir = tempdir().unwrap();
    let analysis_dir = dir.path().join("analysis");
    let out_dir = dir.path().join("out");
    fs::create_dir_all(&analysis_dir).unwrap();

    fs::write(
        analysis_dir.join("spf-by-policy.csv"),
        "spf_all,sites\n-all,3\n~all,1\n",
    )
    .unwrap();

    let report_path = dir.path().join("report.toml");
    fs::write(
        &report_path,
        r#"
title = "Email security of small business sites"
intro = "We checked SPF on a sample of sites."

[[section]]
heading = "SPF policy"
text = "Most sites publish an SPF record."
query = "spf-by-policy"
chart = "bar"
label_col = "spf_all"
value_col = "sites"
"#,
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");
    let output = Command::new(bin)
        .args(["report", "build"])
        .arg(&report_path)
        .args(["--analysis-dir"])
        .arg(&analysis_dir)
        .args(["--out-dir"])
        .arg(&out_dir)
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "report build failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("spf-by-policy.csv"));
    assert!(stdout.contains("report.html"));
    assert!(stdout.contains("summary.txt"));

    assert!(out_dir.join("report.html").is_file());
    assert!(out_dir.join("summary.txt").is_file());
    assert!(out_dir.join("spf-by-policy.csv").is_file());
}
