//! Study TOML definitions and batch CSV execution.

use std::collections::HashSet;
use std::fs;
use std::path::{Component, Path};

use serde::Deserialize;

use super::{is_valid_view_name, AnalyzeError, AnalyzeOptions, Analyzer};

/// Supported dataset stage folders for a study.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StudyStage {
    /// Target domain frame stage.
    Frame,
    /// DNS collection stage.
    Dns,
    /// TLS handshake inspection stage.
    Tls,
    /// Web crawl stage.
    Crawl,
    /// Historical archive stage.
    History,
    /// Classified homepages (`classify run`).
    Classify,
    /// Classified sites left after hand checks (`handcheck apply`).
    Confirmed,
}

impl StudyStage {
    /// Return the directory name for this stage under a job folder.
    pub fn as_str(self) -> &'static str {
        match self {
            StudyStage::Frame => "frame",
            StudyStage::Dns => "dns",
            StudyStage::Tls => "tls",
            StudyStage::Crawl => "crawl",
            StudyStage::History => "history",
            StudyStage::Classify => "classify",
            StudyStage::Confirmed => "confirmed",
        }
    }

    /// Parse a stage name string (`frame`, `dns`, `tls`, `crawl`, `history`, `classify` or `confirmed`).
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "frame" => Some(StudyStage::Frame),
            "dns" => Some(StudyStage::Dns),
            "tls" => Some(StudyStage::Tls),
            "crawl" => Some(StudyStage::Crawl),
            "history" => Some(StudyStage::History),
            "classify" => Some(StudyStage::Classify),
            "confirmed" => Some(StudyStage::Confirmed),
            _ => None,
        }
    }
}

/// Dataset binding inside a [`Study`].
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StudyDataset {
    /// SQL view name exposed to study queries.
    pub name: String,
    /// Job ID whose dataset directory is loaded.
    pub job: String,
    /// Pipeline stage subdirectory (`frame`, `dns`, `tls`, `crawl`, `history`, `classify` or `confirmed`).
    pub stage: StudyStage,
    /// Wave (YYYY-MM-DD) of a scheduled job; absent for a manual job's single run.
    #[serde(default)]
    pub wave: Option<String>,
}

/// Single SQL query inside a [`Study`].
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StudyQuery {
    /// Kebab-case query name used for the output CSV filename.
    pub name: String,
    /// Inline SQL statement.
    pub sql: Option<String>,
    /// Path to a SQL file relative to the study file.
    pub sql_file: Option<String>,
}

/// Collection of datasets and read-only SQL queries loaded from TOML.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Study {
    /// Kebab-case study identifier.
    pub name: String,
    /// Datasets to register as SQL views.
    #[serde(default)]
    pub dataset: Vec<StudyDataset>,
    /// Queries to export as CSV files.
    #[serde(default)]
    pub query: Vec<StudyQuery>,
}

/// Summary of one exported query from [`run_study`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuerySummary {
    /// Query name matching `<out_dir>/<name>.csv`.
    pub name: String,
    /// Number of data rows written to the CSV file.
    pub rows: u64,
}

impl Study {
    /// Parse and validate a study from a TOML string.
    pub fn from_toml(input: &str) -> Result<Self, AnalyzeError> {
        let study: Study = toml::from_str(input)
            .map_err(|err| AnalyzeError::Rejected(format!("invalid study TOML: {err}")))?;
        study.validate()?;
        Ok(study)
    }

    /// Load, parse, and validate a study TOML file from disk.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, AnalyzeError> {
        let content = fs::read_to_string(path)?;
        Self::from_toml(&content)
    }

    /// Validate study structure, names, uniqueness, and query definitions.
    pub fn validate(&self) -> Result<(), AnalyzeError> {
        if !is_kebab_id(&self.name) {
            return Err(AnalyzeError::Rejected(format!(
                "study name '{}' must be kebab-case",
                self.name
            )));
        }

        if self.dataset.is_empty() {
            return Err(AnalyzeError::Rejected(
                "study must define at least one [[dataset]]".to_string(),
            ));
        }

        let mut seen_datasets = HashSet::new();
        for ds in &self.dataset {
            if !is_valid_view_name(&ds.name) {
                return Err(AnalyzeError::Rejected(format!(
                    "dataset name '{}' must match ^[a-z][a-z0-9_]*$",
                    ds.name
                )));
            }
            if !seen_datasets.insert(ds.name.as_str()) {
                return Err(AnalyzeError::Rejected(format!(
                    "duplicate dataset name '{}'",
                    ds.name
                )));
            }
            if !is_kebab_id(&ds.job) {
                return Err(AnalyzeError::Rejected(format!(
                    "dataset '{}' job '{}' must be kebab-case",
                    ds.name, ds.job
                )));
            }
            if ds.wave.as_deref().is_some_and(|w| !crate::wave::is_wave(w)) {
                return Err(AnalyzeError::Rejected(format!(
                    "dataset '{}' wave must be YYYY-MM-DD",
                    ds.name
                )));
            }
        }

        if self.query.is_empty() {
            return Err(AnalyzeError::Rejected(
                "study must define at least one [[query]]".to_string(),
            ));
        }

        let mut seen_queries = HashSet::new();
        for q in &self.query {
            if !is_kebab_id(&q.name) {
                return Err(AnalyzeError::Rejected(format!(
                    "query name '{}' must be kebab-case",
                    q.name
                )));
            }
            if !seen_queries.insert(q.name.as_str()) {
                return Err(AnalyzeError::Rejected(format!(
                    "duplicate query name '{}'",
                    q.name
                )));
            }

            match (&q.sql, &q.sql_file) {
                (Some(sql), None) => {
                    if sql.trim().is_empty() {
                        return Err(AnalyzeError::Rejected(format!(
                            "query '{}' sql must not be empty",
                            q.name
                        )));
                    }
                }
                (None, Some(rel)) => {
                    if !is_safe_relative_sql_path(rel) {
                        return Err(AnalyzeError::Rejected(format!(
                            "query '{}' sql_file '{}' must be a safe relative path",
                            q.name, rel
                        )));
                    }
                }
                (Some(_), Some(_)) => {
                    return Err(AnalyzeError::Rejected(format!(
                        "query '{}' must set only one of sql or sql_file",
                        q.name
                    )));
                }
                (None, None) => {
                    return Err(AnalyzeError::Rejected(format!(
                        "query '{}' must set one of sql or sql_file",
                        q.name
                    )));
                }
            }
        }

        Ok(())
    }
}

/// Register all study datasets, lock down DuckDB, and export each query to CSV.
pub fn run_study(
    study: &Study,
    study_dir: &Path,
    data_dir: &Path,
    out_dir: &Path,
    mut opts: AnalyzeOptions,
) -> Result<Vec<QuerySummary>, AnalyzeError> {
    study.validate()?;

    if opts.temp_dir.is_none() {
        opts.temp_dir = Some(data_dir.join("duckdb-spill"));
    }

    let analyzer = Analyzer::open(opts)?;
    for ds in &study.dataset {
        let ds_dir = crate::wave::resolve_stage_dir(
            data_dir,
            &ds.job,
            ds.wave.as_deref(),
            ds.stage.as_str(),
        );
        analyzer.register(&ds.name, &ds_dir)?;
    }
    analyzer.lock_down()?;

    fs::create_dir_all(out_dir)?;

    let mut summaries = Vec::with_capacity(study.query.len());
    for q in &study.query {
        let sql = match (&q.sql, &q.sql_file) {
            (Some(sql), None) => sql.clone(),
            (None, Some(rel)) => fs::read_to_string(study_dir.join(rel))?,
            _ => {
                return Err(AnalyzeError::Rejected(format!(
                    "query '{}' must set exactly one of sql or sql_file",
                    q.name
                )));
            }
        };

        let out_path = out_dir.join(format!("{}.csv", q.name));
        let rows = analyzer.export_csv(&sql, &out_path)?;
        summaries.push(QuerySummary {
            name: q.name.clone(),
            rows,
        });
    }

    Ok(summaries)
}

pub(crate) fn is_kebab_id(s: &str) -> bool {
    let len = s.len();
    if !(1..=64).contains(&len) {
        return false;
    }
    if s.starts_with('-') || s.ends_with('-') {
        return false;
    }
    s.bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn is_safe_relative_sql_path(rel: &str) -> bool {
    if rel.trim().is_empty() {
        return false;
    }
    let path = Path::new(rel);
    if path.is_absolute() {
        return false;
    }
    let bytes = rel.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return false;
    }
    !path.components().any(|c| {
        matches!(
            c,
            Component::ParentDir | Component::RootDir | Component::Prefix(_)
        )
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::tempdir;

    use super::*;
    use crate::store::dataset::{ColType, Column, DatasetWriter, Schema, Value, WriterOptions};

    #[test]
    fn study_load_and_validation_failures() {
        let dir = tempdir().unwrap();
        let valid_path = dir.path().join("study.toml");
        fs::write(
            &valid_path,
            r#"
name = "email-security"

[[dataset]]
name = "dns"
job = "email-security-2026-12"
stage = "dns"

[[query]]
name = "spf-by-policy"
sql = "SELECT spf_all, count(*) AS sites FROM dns GROUP BY 1"
"#,
        )
        .unwrap();

        let study = Study::load(&valid_path).unwrap();
        assert_eq!(study.name, "email-security");
        assert_eq!(study.dataset.len(), 1);
        assert_eq!(study.query.len(), 1);

        let invalid_cases = [
            // Unknown field rejected by deny_unknown_fields.
            r#"
name = "email-security"
extra = true
[[dataset]]
name = "dns"
job = "job-1"
stage = "dns"
[[query]]
name = "q1"
sql = "SELECT 1"
"#,
            // Bad study name.
            r#"
name = "Bad_Name"
[[dataset]]
name = "dns"
job = "job-1"
stage = "dns"
[[query]]
name = "q1"
sql = "SELECT 1"
"#,
            // Missing datasets.
            r#"
name = "s1"
[[query]]
name = "q1"
sql = "SELECT 1"
"#,
            // Missing queries.
            r#"
name = "s1"
[[dataset]]
name = "dns"
job = "job-1"
stage = "dns"
"#,
            // Duplicate dataset view names.
            r#"
name = "s1"
[[dataset]]
name = "dns"
job = "job-1"
stage = "dns"
[[dataset]]
name = "dns"
job = "job-2"
stage = "dns"
[[query]]
name = "q1"
sql = "SELECT 1"
"#,
            // Duplicate query names.
            r#"
name = "s1"
[[dataset]]
name = "dns"
job = "job-1"
stage = "dns"
[[query]]
name = "q1"
sql = "SELECT 1"
[[query]]
name = "q1"
sql = "SELECT 2"
"#,
            // Both sql and sql_file specified.
            r#"
name = "s1"
[[dataset]]
name = "dns"
job = "job-1"
stage = "dns"
[[query]]
name = "q1"
sql = "SELECT 1"
sql_file = "q1.sql"
"#,
            // Neither sql nor sql_file specified.
            r#"
name = "s1"
[[dataset]]
name = "dns"
job = "job-1"
stage = "dns"
[[query]]
name = "q1"
"#,
            // Invalid stage.
            r#"
name = "s1"
[[dataset]]
name = "dns"
job = "job-1"
stage = "unknown"
[[query]]
name = "q1"
sql = "SELECT 1"
"#,
        ];

        for bad in invalid_cases {
            let res = Study::from_toml(bad);
            assert!(
                matches!(res, Err(AnalyzeError::Rejected(_))),
                "expected Rejected for:\n{bad}\ngot: {res:?}"
            );
        }
    }

    #[test]
    fn run_study_end_to_end_with_inline_and_sql_file() {
        let dir = tempdir().unwrap();
        let study_dir = dir.path().join("study");
        let data_dir = dir.path().join("data");
        let out_dir = dir.path().join("out");
        fs::create_dir_all(&study_dir).unwrap();

        let dns_dir = data_dir.join("email-security-2026-12").join("dns");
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
        let mut writer = DatasetWriter::create(&dns_dir, schema, WriterOptions::default()).unwrap();
        for (host, spf) in [
            ("a.example", "-all"),
            ("b.example", "~all"),
            ("c.example", "-all"),
        ] {
            writer
                .append(vec![
                    Value::Str(host.to_string()),
                    Value::Str(spf.to_string()),
                ])
                .unwrap();
        }
        writer.finish().unwrap();

        fs::write(
            study_dir.join("spf-by-policy.sql"),
            "SELECT spf_all, count(*) AS sites FROM dns GROUP BY 1 ORDER BY 2 DESC, 1 ASC\n",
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
name = "total-hosts"
sql = "SELECT count(*) AS total FROM dns"
"#,
        )
        .unwrap();

        let study = Study::load(&study_path).unwrap();
        let summaries = run_study(
            &study,
            &study_dir,
            &data_dir,
            &out_dir,
            AnalyzeOptions::default(),
        )
        .unwrap();

        assert_eq!(
            summaries,
            vec![
                QuerySummary {
                    name: "spf-by-policy".to_string(),
                    rows: 2,
                },
                QuerySummary {
                    name: "total-hosts".to_string(),
                    rows: 1,
                },
            ]
        );

        let spf_csv = fs::read_to_string(out_dir.join("spf-by-policy.csv")).unwrap();
        assert_eq!(spf_csv, "spf_all,sites\n-all,2\n~all,1\n");

        let total_csv = fs::read_to_string(out_dir.join("total-hosts.csv")).unwrap();
        assert_eq!(total_csv, "total\n3\n");
        assert!(data_dir.join("duckdb-spill").is_dir());
    }
}
