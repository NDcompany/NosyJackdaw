//! Self-contained HTML report rendering.

use std::fmt::Write;

use super::spec::{ChartKind, ReportSpec};
use super::svg::{bar_chart, column_chart, escape_xml};

/// Tabular data for one report section, bounded to `max_rows` rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SectionTable {
    /// CSV column headers in order.
    pub headers: Vec<String>,
    /// Sampled rows up to `max_rows`.
    pub rows: Vec<Vec<String>>,
}

const STYLESHEET: &str = "\
body{font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif;color:#1b1b1f;background:#fff;margin:0;padding:2rem 1.25rem;line-height:1.55}\
main{max-width:860px;margin:0 auto}\
h1{font-size:1.75rem;margin:0 0 .5rem}\
h2{font-size:1.25rem;margin:2rem 0 .5rem;border-bottom:1px solid #e2e4ea;padding-bottom:.25rem}\
p{margin:.5rem 0 1rem}\
svg{display:block;max-width:100%;height:auto;margin:1rem 0}\
table{width:100%;border-collapse:collapse;margin:1rem 0;font-size:.92rem}\
caption{text-align:left;font-weight:600;margin-bottom:.4rem}\
th,td{border:1px solid #d7dae2;padding:.4rem .6rem;text-align:left;vertical-align:top}\
th{background:#f5f6fa}\
a{color:#333446}\
footer{margin-top:3rem;padding-top:1rem;border-top:1px solid #e2e4ea;font-size:.85rem;color:#555}\
";

/// Render a complete, self-contained HTML5 report document.
pub fn build_html(spec: &ReportSpec, tables: &[SectionTable]) -> String {
    let mut out = String::new();
    let esc_title = escape_xml(&spec.title);

    let _ = write!(
        out,
        "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">\
         <meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\
         <title>{esc_title}</title><style>{STYLESHEET}</style></head>\
         <body><main><h1>{esc_title}</h1>"
    );

    if let Some(intro) = &spec.intro {
        let _ = write!(out, "<p>{}</p>", escape_xml(intro));
    }

    for (sec, table) in spec.section.iter().zip(tables.iter()) {
        let esc_heading = escape_xml(&sec.heading);
        let _ = write!(out, "<section><h2>{esc_heading}</h2>");

        if let Some(text) = &sec.text {
            let _ = write!(out, "<p>{}</p>", escape_xml(text));
        }

        if sec.chart != ChartKind::None {
            if let (Some(label_col), Some(value_col)) = (&sec.label_col, &sec.value_col) {
                let (labels, values) = extract_chart_series(table, label_col, value_col);
                let chart_svg = match sec.chart {
                    ChartKind::Bar => bar_chart(&labels, &values, &sec.heading),
                    ChartKind::Column => column_chart(&labels, &values, &sec.heading),
                    ChartKind::None => String::new(),
                };
                out.push_str(&chart_svg);
            }
        }

        if sec.table {
            let _ = write!(out, "<table><caption>{esc_heading}</caption><thead><tr>");
            for col in &table.headers {
                let _ = write!(out, "<th scope=\"col\">{}</th>", escape_xml(col));
            }
            out.push_str("</tr></thead><tbody>");
            for row in &table.rows {
                out.push_str("<tr>");
                for cell in row {
                    let _ = write!(out, "<td>{}</td>", escape_xml(cell));
                }
                out.push_str("</tr>");
            }
            out.push_str("</tbody></table>");
        }

        let _ = write!(
            out,
            "<p><a href=\"{}.csv\">Download CSV</a></p></section>",
            escape_xml(&sec.query)
        );
    }

    out.push_str("<footer>Made with NosyJackdaw</footer></main></body></html>");
    out
}

fn extract_chart_series(
    table: &SectionTable,
    label_col: &str,
    value_col: &str,
) -> (Vec<String>, Vec<f64>) {
    let Some(label_idx) = table.headers.iter().position(|h| h == label_col) else {
        return (Vec::new(), Vec::new());
    };
    let Some(value_idx) = table.headers.iter().position(|h| h == value_col) else {
        return (Vec::new(), Vec::new());
    };

    let mut labels = Vec::with_capacity(table.rows.len());
    let mut values = Vec::with_capacity(table.rows.len());
    for row in &table.rows {
        let label = row.get(label_idx).cloned().unwrap_or_default();
        let val = row
            .get(value_idx)
            .and_then(|s| s.trim().parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .unwrap_or(0.0);
        labels.push(label);
        values.push(val);
    }
    (labels, values)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn html_contains_required_elements_escapes_script_and_is_self_contained() {
        let spec = ReportSpec::from_toml(
            r#"
title = "Sample Report"
intro = "Intro text."
[[section]]
heading = "<script>alert(1)</script>"
text = "Section body."
query = "spf-by-policy"
chart = "bar"
label_col = "policy"
value_col = "sites"
"#,
        )
        .unwrap();

        let tables = vec![SectionTable {
            headers: vec!["policy".to_string(), "sites".to_string()],
            rows: vec![vec!["-all".to_string(), "12".to_string()]],
        }];

        let html = build_html(&spec, &tables);
        assert!(html.contains("<h1>Sample Report</h1>"));
        assert!(html.contains("<h2>&lt;script&gt;alert(1)&lt;/script&gt;</h2>"));
        assert!(html.contains("<caption>&lt;script&gt;alert(1)&lt;/script&gt;</caption>"));
        assert!(html.contains("<th scope=\"col\">policy</th>"));
        assert!(html.contains("href=\"spf-by-policy.csv\""));
        assert!(html.contains("Made with NosyJackdaw"));
        assert!(!html.contains("<script"));
        assert!(!html.contains("http://"));
        assert!(!html.contains("https://"));
    }
}
