use std::fs;
use std::path::Path;
use std::process::Command;

use nosyjackdaw::store::dataset::{ColType, Column, DatasetWriter, Schema, Value, WriterOptions};
use tempfile::tempdir;

fn write_dns_dataset(dir: &Path) {
    let schema = Schema {
        columns: vec![
            Column {
                name: "host".to_string(),
                ty: ColType::Str,
                nullable: false,
            },
            Column {
                name: "spf_all".to_string(),
                ty: ColType::Str,
                nullable: true,
            },
        ],
    };
    let mut writer = DatasetWriter::create(dir, schema, WriterOptions::default()).unwrap();
    writer
        .append(vec![
            Value::Str("a.example".to_string()),
            Value::Str("-all".to_string()),
        ])
        .unwrap();
    writer
        .append(vec![Value::Str("b.example".to_string()), Value::Null])
        .unwrap();
    writer
        .append(vec![
            Value::Str("c.example".to_string()),
            Value::Str("-all".to_string()),
        ])
        .unwrap();
    writer.finish().unwrap();
}

#[test]
fn cli_analyze_query_prints_tsv_and_respects_max_rows() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("data");
    write_dns_dataset(&data_dir.join("sample-job").join("dns"));

    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");
    let output = Command::new(bin)
        .args(["analyze", "query", "--data-dir"])
        .arg(&data_dir)
        .args(["--dataset", "dns=sample-job/dns"])
        .args([
            "--sql",
            "SELECT host, spf_all FROM dns ORDER BY host ASC",
            "--max-rows",
            "2",
        ])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "analyze query failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(
        lines,
        vec!["host\tspf_all", "a.example\t-all", "b.example\t"]
    );

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("truncated at 2 rows"),
        "expected truncation note on stderr, got: {stderr}"
    );
}

#[test]
fn cli_analyze_query_rejects_non_readonly_sql() {
    let dir = tempdir().unwrap();
    let data_dir = dir.path().join("data");
    write_dns_dataset(&data_dir.join("sample-job").join("dns"));

    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");
    let output = Command::new(bin)
        .args(["analyze", "query", "--data-dir"])
        .arg(&data_dir)
        .args(["--dataset", "dns=sample-job/dns"])
        .args(["--sql", "DROP TABLE dns"])
        .output()
        .unwrap();

    assert!(!output.status.success());
}

#[test]
fn cli_analyze_run_exports_csv_and_prints_summary() {
    let dir = tempdir().unwrap();
    let study_dir = dir.path().join("study");
    let data_dir = dir.path().join("data");
    let out_dir = dir.path().join("out");
    fs::create_dir_all(&study_dir).unwrap();

    write_dns_dataset(&data_dir.join("email-security-2026-12").join("dns"));

    fs::write(
        study_dir.join("spf-by-policy.sql"),
        "SELECT coalesce(spf_all, 'missing') AS policy, count(*) AS sites FROM dns GROUP BY 1 ORDER BY 2 DESC, 1 ASC",
    )
    .unwrap();

    let study_path = study_dir.join("email-security.toml");
    fs::write(
        &study_path,
        r#"
name = "email-security"

[[dataset]]
name = "dns"
job = "email-security-2026-12"
stage = "dns"

[[query]]
name = "spf-by-policy"
sql_file = "spf-by-policy.sql"

[[query]]
name = "site-count"
sql = "SELECT count(*) AS sites FROM dns"
"#,
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");
    let output = Command::new(bin)
        .args(["analyze", "run"])
        .arg(&study_path)
        .args(["--data-dir"])
        .arg(&data_dir)
        .args(["--out-dir"])
        .arg(&out_dir)
        .args(["--memory-limit", "256MB", "--threads", "1"])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "analyze run failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, vec!["spf-by-policy: 2 rows", "site-count: 1 rows"]);

    let spf_csv = fs::read_to_string(out_dir.join("spf-by-policy.csv")).unwrap();
    assert_eq!(spf_csv, "policy,sites\n-all,2\nmissing,1\n");

    let count_csv = fs::read_to_string(out_dir.join("site-count.csv")).unwrap();
    assert_eq!(count_csv, "sites\n3\n");
}
