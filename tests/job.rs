use std::process::Command;

use nosyjackdaw::job::Job;

const VALID_JOB: &str = r#"
id = "email-security-2026-12"
owner = "N&D Co."
question = "How many small business sites publish SPF and DMARC?"
resource_class = "light"
uses_common_crawl = false
retention_days = 730
stages = ["frame", "dns"]
checks = ["spf", "dmarc"]

[frame]
source = "file"
path = "frames/sample.txt"
limit = 10000

[schedule]
every = "monthly"
start = "2027-03-01"

[output]
dir = "results/email-security"
formats = ["parquet", "html"]
"#;

fn assert_has_error(toml_str: &str, expected_substr: &str) {
    let job = Job::from_toml(toml_str).expect("expected valid TOML");
    let errors = job.validate();
    assert!(
        errors.iter().any(|e| e.contains(expected_substr)),
        "expected error containing {expected_substr:?}, got {errors:?}"
    );
}

#[test]
fn sample_job_is_valid() {
    let job = Job::load("jobs/email-security.toml").expect("sample job should load");
    let errors = job.validate();
    assert!(errors.is_empty(), "expected no errors, got {errors:?}");
}

#[test]
fn bad_id_fails() {
    let toml_str = VALID_JOB.replace(r#"id = "email-security-2026-12""#, r#"id = "Bad_ID""#);
    assert_has_error(&toml_str, "kebab-case");
}

#[test]
fn empty_question_fails() {
    let toml_str = VALID_JOB.replace(
        r#"question = "How many small business sites publish SPF and DMARC?""#,
        r#"question = "   ""#,
    );
    assert_has_error(&toml_str, "question must be non-empty");
}

#[test]
fn bad_retention_fails() {
    let toml_str = VALID_JOB.replace("retention_days = 730", "retention_days = 4000");
    assert_has_error(&toml_str, "retention_days");
}

#[test]
fn unknown_stage_fails_parse() {
    let toml_str = VALID_JOB.replace(
        r#"stages = ["frame", "dns"]"#,
        r#"stages = ["frame", "magic"]"#,
    );
    let err = Job::from_toml(&toml_str).unwrap_err();
    assert!(err.to_string().contains("magic"));
}

#[test]
fn duplicate_stage_fails() {
    let toml_str = VALID_JOB.replace(
        r#"stages = ["frame", "dns"]"#,
        r#"stages = ["frame", "dns", "dns"]"#,
    );
    assert_has_error(&toml_str, "duplicate stage");
}

#[test]
fn first_stage_not_frame_fails() {
    let toml_str = VALID_JOB.replace(
        r#"stages = ["frame", "dns"]"#,
        r#"stages = ["dns", "frame"]"#,
    );
    assert_has_error(&toml_str, "must start with \"frame\"");
}

#[test]
fn missing_field_for_each_source_fails() {
    let file_missing = VALID_JOB.replace("path = \"frames/sample.txt\"\n", "");
    assert_has_error(&file_missing, "frame.path is required");

    let past_missing = VALID_JOB
        .replace(r#"source = "file""#, r#"source = "past_results""#)
        .replace("path = \"frames/sample.txt\"\n", "");
    assert_has_error(&past_missing, "frame.job is required");

    let cc_missing = VALID_JOB
        .replace("uses_common_crawl = false", "uses_common_crawl = true")
        .replace(r#"source = "file""#, r#"source = "common_crawl""#)
        .replace("path = \"frames/sample.txt\"\n", "");
    assert_has_error(&cc_missing, "frame.rules is required");
}

#[test]
fn extra_field_for_wrong_source_fails() {
    let toml_str = VALID_JOB
        .replace("uses_common_crawl = false", "uses_common_crawl = true")
        .replace(
            r#"source = "file""#,
            "source = \"common_crawl\"\nrules = \"rules/small.toml\"",
        );
    assert_has_error(&toml_str, "frame.path must be absent");
}

#[test]
fn common_crawl_source_without_flag_fails() {
    let toml_str = VALID_JOB
        .replace(r#"source = "file""#, r#"source = "common_crawl""#)
        .replace(
            "path = \"frames/sample.txt\"",
            "rules = \"rules/small.toml\"",
        );
    assert_has_error(&toml_str, "requires uses_common_crawl = true");
}

#[test]
fn history_stage_without_flag_fails() {
    let toml_str = VALID_JOB.replace(
        r#"stages = ["frame", "dns"]"#,
        r#"stages = ["frame", "history"]"#,
    );
    assert_has_error(
        &toml_str,
        "stage \"history\" requires uses_common_crawl = true",
    );
}

#[test]
fn heavy_daily_fails() {
    let toml_str = VALID_JOB
        .replace(r#"resource_class = "light""#, r#"resource_class = "heavy""#)
        .replace(r#"every = "monthly""#, r#"every = "daily""#);
    assert_has_error(&toml_str, "heavy jobs may run at most weekly");
}

#[test]
fn date_validation_rules() {
    let bad_feb = VALID_JOB.replace(r#"start = "2027-03-01""#, r#"start = "2027-02-30""#);
    assert_has_error(&bad_feb, "YYYY-MM-DD");

    let bad_month = VALID_JOB.replace(r#"start = "2027-03-01""#, r#"start = "2027-13-01""#);
    assert_has_error(&bad_month, "YYYY-MM-DD");

    let leap_ok = VALID_JOB.replace(r#"start = "2027-03-01""#, r#"start = "2028-02-29""#);
    let job = Job::from_toml(&leap_ok).expect("valid TOML");
    assert!(job.validate().is_empty());
}

#[test]
fn absolute_output_dir_fails() {
    let toml_str = VALID_JOB.replace(
        r#"dir = "results/email-security""#,
        r#"dir = "/tmp/results""#,
    );
    assert_has_error(&toml_str, "relative path");
}

#[test]
fn parent_traversal_output_dir_fails() {
    let toml_str = VALID_JOB.replace(
        r#"dir = "results/email-security""#,
        r#"dir = "results/../escape""#,
    );
    assert_has_error(&toml_str, "relative path");
}

#[test]
fn duplicate_output_format_fails() {
    let toml_str = VALID_JOB.replace(
        r#"formats = ["parquet", "html"]"#,
        r#"formats = ["parquet", "parquet"]"#,
    );
    assert_has_error(&toml_str, "duplicate output format");
}

#[test]
fn unknown_field_fails_parse() {
    let toml_str = format!("{VALID_JOB}\nextra_unknown = 123\n");
    let err = Job::from_toml(&toml_str).unwrap_err();
    assert!(err.to_string().contains("unknown field"));
}

#[test]
fn multiple_problems_are_all_reported() {
    let toml_str = VALID_JOB
        .replace(r#"id = "email-security-2026-12""#, r#"id = "-bad-""#)
        .replace("retention_days = 730", "retention_days = 0")
        .replace(r#"resource_class = "light""#, r#"resource_class = "heavy""#)
        .replace(r#"every = "monthly""#, r#"every = "daily""#);
    let job = Job::from_toml(&toml_str).expect("valid TOML");
    let errors = job.validate();
    assert!(
        errors.len() >= 3,
        "expected at least 3 errors, got {errors:?}"
    );
}

#[test]
fn cli_validate_valid_invalid_and_missing() {
    let bin = env!("CARGO_BIN_EXE_nosyjackdaw");

    let ok_out = Command::new(bin)
        .args(["job", "validate", "jobs/email-security.toml"])
        .output()
        .expect("run nosyjackdaw");
    assert!(ok_out.status.success());
    let stdout = String::from_utf8_lossy(&ok_out.stdout);
    assert!(stdout.contains("ok:"), "stdout was {stdout:?}");

    let temp_dir = std::env::temp_dir();
    let bad_path = temp_dir.join("nosyjackdaw-test-bad-job.toml");
    let bad_toml = VALID_JOB.replace("retention_days = 730", "retention_days = 0");
    std::fs::write(&bad_path, bad_toml).expect("write temp job");

    let bad_out = Command::new(bin)
        .arg("job")
        .arg("validate")
        .arg(&bad_path)
        .output()
        .expect("run nosyjackdaw");
    let _ = std::fs::remove_file(&bad_path);
    assert!(!bad_out.status.success());

    let missing_out = Command::new(bin)
        .args(["job", "validate", "jobs/does-not-exist.toml"])
        .output()
        .expect("run nosyjackdaw");
    assert!(!missing_out.status.success());
}

#[test]
fn gate_must_name_a_later_stage() {
    let ok = format!("{VALID_JOB}\n[gate]\nfile = \"handcheck.done\"\nbefore = \"dns\"\n");
    let job = Job::from_toml(&ok).expect("gate parses");
    assert!(job.validate().is_empty(), "{:?}", job.validate());
    assert_has_error(
        &ok.replace("before = \"dns\"", "before = \"frame\""),
        "gate.before",
    );
    assert_has_error(
        &ok.replace("before = \"dns\"", "before = \"tls\""),
        "gate.before",
    );
}
