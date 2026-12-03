//! Report builder: HTML, SVG charts, copied CSVs, and plain-text summary.

pub mod html;
pub mod spec;
pub mod svg;

use std::collections::HashSet;
use std::fmt::{self, Write as _};
use std::fs::{self, File};
use std::io::BufReader;
use std::path::Path;

use self::html::{build_html, SectionTable};
use self::spec::ReportSpec;
use self::svg::format_number;

/// Errors returned while loading a report spec or building report outputs.
#[derive(Debug)]
pub enum ReportError {
    /// Report specification TOML or validation error.
    InvalidSpec(String),
    /// Required CSV input file is missing or unreadable.
    MissingCsv(String),
    /// CSV format or column lookup error.
    Csv(String),
    /// Filesystem I/O error.
    Io(std::io::Error),
}

impl fmt::Display for ReportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReportError::InvalidSpec(msg) => write!(f, "invalid report spec: {msg}"),
            ReportError::MissingCsv(msg) => write!(f, "missing csv: {msg}"),
            ReportError::Csv(msg) => write!(f, "csv error: {msg}"),
            ReportError::Io(err) => write!(f, "io error: {err}"),
        }
    }
}

impl std::error::Error for ReportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ReportError::Io(err) => Some(err),
            ReportError::InvalidSpec(_) | ReportError::MissingCsv(_) | ReportError::Csv(_) => None,
        }
    }
}

impl From<std::io::Error> for ReportError {
    fn from(err: std::io::Error) -> Self {
        ReportError::Io(err)
    }
}

impl From<csv::Error> for ReportError {
    fn from(err: csv::Error) -> Self {
        ReportError::Csv(err.to_string())
    }
}

/// Summary of files written by [`build_report`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportSummary {
    /// Number of report sections rendered.
    pub sections: usize,
    /// Relative filenames written inside `out_dir`.
    pub files: Vec<String>,
}

struct SectionStats {
    table: SectionTable,
    total_rows: u64,
    value_sum: f64,
    top_rows: Vec<(String, f64)>,
    has_value_col: bool,
}

fn stream_section_csv(
    csv_path: &Path,
    max_rows: usize,
    label_col: Option<&str>,
    value_col: Option<&str>,
) -> Result<SectionStats, ReportError> {
    if !csv_path.is_file() {
        return Err(ReportError::MissingCsv(format!(
            "{} not found",
            csv_path.display()
        )));
    }

    let file = File::open(csv_path).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            ReportError::MissingCsv(format!("{} not found", csv_path.display()))
        } else {
            ReportError::Io(err)
        }
    })?;

    let mut reader = csv::ReaderBuilder::new()
        .has_headers(true)
        .from_reader(BufReader::new(file));

    let headers: Vec<String> = reader.headers()?.iter().map(str::to_string).collect();

    let label_idx = match label_col {
        Some(col) => Some(headers.iter().position(|h| h == col).ok_or_else(|| {
            ReportError::Csv(format!(
                "column '{col}' not found in {}",
                csv_path.display()
            ))
        })?),
        None => (!headers.is_empty()).then_some(0),
    };

    let value_idx = match value_col {
        Some(col) => Some(headers.iter().position(|h| h == col).ok_or_else(|| {
            ReportError::Csv(format!(
                "column '{col}' not found in {}",
                csv_path.display()
            ))
        })?),
        None => None,
    };

    let mut sampled_rows = Vec::with_capacity(max_rows.min(64));
    let mut total_rows: u64 = 0;
    let mut value_sum: f64 = 0.0;
    let mut top_rows: Vec<(String, f64)> = Vec::with_capacity(5);
    let mut record = csv::StringRecord::new();

    while reader.read_record(&mut record)? {
        total_rows += 1;

        if sampled_rows.len() < max_rows {
            let row: Vec<String> = record.iter().map(str::to_string).collect();
            sampled_rows.push(row);
        }

        if let Some(v_idx) = value_idx {
            if let Some(raw_val) = record.get(v_idx) {
                if let Ok(val) = raw_val.trim().parse::<f64>() {
                    if val.is_finite() {
                        value_sum += val;
                        let label = label_idx
                            .and_then(|l_idx| record.get(l_idx))
                            .unwrap_or("")
                            .to_string();
                        push_top_5(&mut top_rows, label, val);
                    }
                }
            }
        }
    }

    Ok(SectionStats {
        table: SectionTable {
            headers,
            rows: sampled_rows,
        },
        total_rows,
        value_sum,
        top_rows,
        has_value_col: value_idx.is_some(),
    })
}

fn push_top_5(top: &mut Vec<(String, f64)>, label: String, val: f64) {
    if top.len() < 5 {
        top.push((label, val));
        top.sort_by(|a, b| b.1.total_cmp(&a.1));
        return;
    }
    if let Some(last) = top.last() {
        if val > last.1 {
            top.pop();
            top.push((label, val));
            top.sort_by(|a, b| b.1.total_cmp(&a.1));
        }
    }
}

fn build_summary_txt(spec: &ReportSpec, stats: &[SectionStats]) -> String {
    let mut out = String::new();
    out.push_str(&spec.title);
    out.push('\n');

    if let Some(intro) = &spec.intro {
        out.push('\n');
        out.push_str(intro);
        out.push('\n');
    }

    for (sec, st) in spec.section.iter().zip(stats.iter()) {
        out.push('\n');
        out.push_str(&sec.heading);
        out.push('\n');
        if let Some(text) = &sec.text {
            out.push_str(text);
            out.push('\n');
        }
        if st.has_value_col {
            for (label, val) in &st.top_rows {
                let pct = if st.value_sum > 0.0 {
                    (*val / st.value_sum) * 100.0
                } else {
                    0.0
                };
                let _ = writeln!(out, "{label}: {} ({pct:.1}%)", format_number(*val));
            }
        }
        let _ = writeln!(out, "Total rows: {}", format_number(st.total_rows as f64));
    }

    out
}

/// Build `report.html`, copied CSV files, and `summary.txt` in `out_dir`.
pub fn build_report(
    spec: &ReportSpec,
    analysis_dir: &Path,
    out_dir: &Path,
) -> Result<ReportSummary, ReportError> {
    spec.validate()?;
    fs::create_dir_all(out_dir)?;

    let mut stats = Vec::with_capacity(spec.section.len());
    let mut tables = Vec::with_capacity(spec.section.len());
    let mut files = Vec::new();
    let mut copied_queries = HashSet::new();

    for sec in &spec.section {
        let csv_name = format!("{}.csv", sec.query);
        let src_csv = analysis_dir.join(&csv_name);
        let st = stream_section_csv(
            &src_csv,
            sec.max_rows,
            sec.label_col.as_deref(),
            sec.value_col.as_deref(),
        )?;

        if copied_queries.insert(sec.query.clone()) {
            let dst_csv = out_dir.join(&csv_name);
            fs::copy(&src_csv, &dst_csv)?;
            files.push(csv_name);
        }

        tables.push(st.table.clone());
        stats.push(st);
    }

    let html_content = build_html(spec, &tables);
    fs::write(out_dir.join("report.html"), html_content)?;
    files.push("report.html".to_string());

    let summary_content = build_summary_txt(spec, &stats);
    fs::write(out_dir.join("summary.txt"), summary_content)?;
    files.push("summary.txt".to_string());

    Ok(ReportSummary {
        sections: spec.section.len(),
        files,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn build_report_end_to_end_with_quoted_csv_and_percentages() {
        let dir = tempdir().unwrap();
        let analysis_dir = dir.path().join("analysis");
        let out_dir = dir.path().join("out");
        fs::create_dir_all(&analysis_dir).unwrap();

        let csv_data = "\
policy,sites\n\
\"-all, strict\n\"\"quoted\"\"\",3\n\
\"~all\",1\n";
        fs::write(analysis_dir.join("spf-by-policy.csv"), csv_data).unwrap();

        let spec = ReportSpec::from_toml(
            r#"
title = "Email security"
intro = "Summary of SPF records."
[[section]]
heading = "SPF policy"
text = "Most sites use -all."
query = "spf-by-policy"
chart = "bar"
label_col = "policy"
value_col = "sites"
"#,
        )
        .unwrap();

        let summary = build_report(&spec, &analysis_dir, &out_dir).unwrap();
        assert_eq!(summary.sections, 1);
        assert!(out_dir.join("report.html").is_file());
        assert!(out_dir.join("summary.txt").is_file());
        assert!(out_dir.join("spf-by-policy.csv").is_file());

        // Copied CSV is byte-identical.
        assert_eq!(
            fs::read_to_string(out_dir.join("spf-by-policy.csv")).unwrap(),
            csv_data
        );

        let txt = fs::read_to_string(out_dir.join("summary.txt")).unwrap();
        assert!(txt.contains("Email security"));
        assert!(txt.contains("Summary of SPF records."));
        assert!(txt.contains("SPF policy"));
        assert!(txt.contains(": 3 (75.0%)"));
        assert!(txt.contains("~all: 1 (25.0%)"));
        assert!(txt.contains("Total rows: 2"));
    }

    #[test]
    fn missing_csv_returns_error_naming_file() {
        let dir = tempdir().unwrap();
        let spec = ReportSpec::from_toml(
            r#"
title = "Test"
[[section]]
heading = "Missing"
query = "does-not-exist"
"#,
        )
        .unwrap();

        let err = build_report(&spec, dir.path(), &dir.path().join("out")).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("does-not-exist.csv"),
            "expected missing filename in error, got: {msg}"
        );
    }

    #[test]
    fn large_csv_300k_rows_truncates_table_to_max_rows() {
        let dir = tempdir().unwrap();
        let analysis_dir = dir.path().join("analysis");
        let out_dir = dir.path().join("out");
        fs::create_dir_all(&analysis_dir).unwrap();

        let csv_path = analysis_dir.join("big-query.csv");
        {
            use std::io::{BufWriter, Write};
            let mut w = BufWriter::new(File::create(&csv_path).unwrap());
            writeln!(w, "label,count").unwrap();
            for i in 0..300_000 {
                writeln!(w, "item-{i},1").unwrap();
            }
            w.flush().unwrap();
        }

        let spec = ReportSpec::from_toml(
            r#"
title = "Big study"
[[section]]
heading = "Items"
query = "big-query"
chart = "column"
label_col = "label"
value_col = "count"
max_rows = 20
"#,
        )
        .unwrap();

        let summary = build_report(&spec, &analysis_dir, &out_dir).unwrap();
        assert_eq!(summary.sections, 1);

        let html = fs::read_to_string(out_dir.join("report.html")).unwrap();
        let tbody_start = html.find("<tbody>").unwrap();
        let tbody_end = html.find("</tbody>").unwrap();
        let tbody = &html[tbody_start..tbody_end];
        assert_eq!(tbody.matches("<tr>").count(), 20);

        let txt = fs::read_to_string(out_dir.join("summary.txt")).unwrap();
        assert!(txt.contains("Total rows: 300,000"));
    }
}
