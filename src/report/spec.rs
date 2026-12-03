//! Report specification TOML parsing and validation.

use std::fs;
use std::path::Path;

use serde::Deserialize;

use super::ReportError;

/// Default maximum number of rows shown in a section table and chart.
pub const DEFAULT_MAX_ROWS: usize = 20;

/// Maximum allowed `max_rows` value per section.
pub const MAX_ALLOWED_ROWS: usize = 1_000;

/// Chart type for a report section.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChartKind {
    /// Horizontal bar chart.
    Bar,
    /// Vertical column chart.
    Column,
    /// No chart rendered for this section.
    #[default]
    None,
}

/// One section inside a [`ReportSpec`].
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportSection {
    /// Section heading shown in HTML and summary output.
    pub heading: String,
    /// Optional explanatory paragraph for the section.
    pub text: Option<String>,
    /// CSV file stem (without `.csv`) in the analysis directory.
    pub query: String,
    /// Chart type to render for this section.
    #[serde(default)]
    pub chart: ChartKind,
    /// Column name providing category labels when a chart is enabled.
    pub label_col: Option<String>,
    /// Column name providing numeric values for charts and summaries.
    pub value_col: Option<String>,
    /// Whether to include an HTML data table for this section.
    #[serde(default = "default_true")]
    pub table: bool,
    /// Maximum number of rows shown in the table and chart.
    #[serde(default = "default_max_rows")]
    pub max_rows: usize,
}

/// Top-level report specification loaded from a TOML file.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportSpec {
    /// Report title shown as the document heading.
    pub title: String,
    /// Optional introductory paragraph in plain text.
    pub intro: Option<String>,
    /// Ordered list of report sections.
    #[serde(default)]
    pub section: Vec<ReportSection>,
}

fn default_true() -> bool {
    true
}

fn default_max_rows() -> usize {
    DEFAULT_MAX_ROWS
}

/// Return true if `s` is a non-empty safe file stem matching `[a-z0-9-]+`.
pub fn is_safe_query_stem(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

impl ReportSpec {
    /// Parse and validate a report specification from a TOML string.
    pub fn from_toml(input: &str) -> Result<Self, ReportError> {
        let spec: ReportSpec = toml::from_str(input)
            .map_err(|err| ReportError::InvalidSpec(format!("invalid report TOML: {err}")))?;
        spec.validate()?;
        Ok(spec)
    }

    /// Load, parse, and validate a report specification from disk.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, ReportError> {
        let content = fs::read_to_string(path)?;
        Self::from_toml(&content)
    }

    /// Validate all report specification fields and constraints.
    pub fn validate(&self) -> Result<(), ReportError> {
        if self.title.trim().is_empty() {
            return Err(ReportError::InvalidSpec(
                "title must not be empty".to_string(),
            ));
        }
        if self.section.is_empty() {
            return Err(ReportError::InvalidSpec(
                "report must define at least one [[section]]".to_string(),
            ));
        }

        for (idx, sec) in self.section.iter().enumerate() {
            let num = idx + 1;
            if sec.heading.trim().is_empty() {
                return Err(ReportError::InvalidSpec(format!(
                    "section {num} heading must not be empty"
                )));
            }
            if !is_safe_query_stem(&sec.query) {
                return Err(ReportError::InvalidSpec(format!(
                    "section {num} query '{}' must match [a-z0-9-]+",
                    sec.query
                )));
            }
            if sec.chart != ChartKind::None {
                let has_label = sec
                    .label_col
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty());
                let has_value = sec
                    .value_col
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty());
                if !has_label || !has_value {
                    return Err(ReportError::InvalidSpec(format!(
                        "section {num} requires both label_col and value_col when chart is enabled"
                    )));
                }
            }
            if sec.max_rows == 0 || sec.max_rows > MAX_ALLOWED_ROWS {
                return Err(ReportError::InvalidSpec(format!(
                    "section {num} max_rows must be between 1 and {MAX_ALLOWED_ROWS}"
                )));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_spec_parses_with_defaults() {
        let toml = r#"
title = "Email security"
[[section]]
heading = "SPF"
query = "spf-by-policy"
"#;
        let spec = ReportSpec::from_toml(toml).unwrap();
        assert_eq!(spec.title, "Email security");
        assert_eq!(spec.section.len(), 1);
        assert_eq!(spec.section[0].chart, ChartKind::None);
        assert!(spec.section[0].table);
        assert_eq!(spec.section[0].max_rows, 20);
    }

    #[test]
    fn rejects_unknown_fields() {
        let toml = r#"
title = "Test"
extra = 1
[[section]]
heading = "H"
query = "q1"
"#;
        assert!(ReportSpec::from_toml(toml).is_err());

        let sec_toml = r#"
title = "Test"
[[section]]
heading = "H"
query = "q1"
unknown_sec = true
"#;
        assert!(ReportSpec::from_toml(sec_toml).is_err());
    }

    #[test]
    fn rejects_invalid_fields() {
        let empty_title = r#"
title = "   "
[[section]]
heading = "H"
query = "q1"
"#;
        assert!(ReportSpec::from_toml(empty_title).is_err());

        let no_sections = r#"title = "Test""#;
        assert!(ReportSpec::from_toml(no_sections).is_err());

        let empty_heading = r#"
title = "Test"
[[section]]
heading = ""
query = "q1"
"#;
        assert!(ReportSpec::from_toml(empty_heading).is_err());

        let bad_query = r#"
title = "Test"
[[section]]
heading = "H"
query = "../secret"
"#;
        assert!(ReportSpec::from_toml(bad_query).is_err());

        let missing_cols = r#"
title = "Test"
[[section]]
heading = "H"
query = "q1"
chart = "bar"
label_col = "a"
"#;
        assert!(ReportSpec::from_toml(missing_cols).is_err());

        let zero_rows = r#"
title = "Test"
[[section]]
heading = "H"
query = "q1"
max_rows = 0
"#;
        assert!(ReportSpec::from_toml(zero_rows).is_err());

        let too_many_rows = r#"
title = "Test"
[[section]]
heading = "H"
query = "q1"
max_rows = 1001
"#;
        assert!(ReportSpec::from_toml(too_many_rows).is_err());
    }
}
