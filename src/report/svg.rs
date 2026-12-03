//! Pure SVG chart generation for bar and column charts.

use std::fmt::Write;

const PALETTE: &str = "#333446";
const MAX_LABEL_CHARS: usize = 28;

/// Escape XML special characters (`&`, `<`, `>`, `"`, `'`).
pub fn escape_xml(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

/// Format a number as an integer when whole, else with at most 2 decimals, with thousands separators.
pub fn format_number(value: f64) -> String {
    if !value.is_finite() {
        return "0".to_string();
    }
    let clean = if value == 0.0 { 0.0 } else { value };
    let formatted = format!("{clean:.2}");
    let formatted = if formatted == "-0.00" {
        "0.00".to_string()
    } else {
        formatted
    };

    let (neg, unsigned) = if let Some(rest) = formatted.strip_prefix('-') {
        (true, rest)
    } else {
        (false, formatted.as_str())
    };

    let (int_part, dec_part) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let dec_trimmed = dec_part.trim_end_matches('0');
    let grouped_int = insert_thousands_commas(int_part);

    let mut out = String::new();
    if neg && !(grouped_int == "0" && dec_trimmed.is_empty()) {
        out.push('-');
    }
    out.push_str(&grouped_int);
    if !dec_trimmed.is_empty() {
        out.push('.');
        out.push_str(dec_trimmed);
    }
    out
}

fn insert_thousands_commas(digits: &str) -> String {
    let len = digits.len();
    if len <= 3 {
        return digits.to_string();
    }
    let mut out = String::with_capacity(len + len / 3);
    for (idx, ch) in digits.chars().enumerate() {
        if idx > 0 && (len - idx).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

fn truncate_label(label: &str) -> String {
    let count = label.chars().count();
    if count <= MAX_LABEL_CHARS {
        label.to_string()
    } else {
        let mut out: String = label.chars().take(MAX_LABEL_CHARS - 3).collect();
        out.push_str("...");
        out
    }
}

fn sanitize_values(labels: &[String], values: &[f64]) -> (Vec<(String, f64)>, f64) {
    let n = labels.len().min(values.len());
    let mut items = Vec::with_capacity(n);
    let mut max_val = 0.0_f64;

    for i in 0..n {
        let v = values[i];
        let clean = if v.is_finite() && v > 0.0 { v } else { 0.0 };
        if clean > max_val {
            max_val = clean;
        }
        items.push((truncate_label(&labels[i]), clean));
    }

    (items, max_val)
}

fn empty_chart(title: &str) -> String {
    let esc_title = escape_xml(title);
    format!(
        "<svg viewBox=\"0 0 400 80\" role=\"img\" aria-label=\"{esc_title}\">\
         <title>{esc_title}</title>\
         <text x=\"200\" y=\"45\" text-anchor=\"middle\" font-family=\"system-ui, sans-serif\" font-size=\"14\" fill=\"{PALETTE}\">No data</text>\
         </svg>"
    )
}

/// Render a horizontal bar chart as a self-contained SVG string.
pub fn bar_chart(labels: &[String], values: &[f64], title: &str) -> String {
    let (items, max_val) = sanitize_values(labels, values);
    if items.is_empty() || max_val <= 0.0 {
        return empty_chart(title);
    }

    let width = 720.0_f64;
    let label_x = 180.0_f64;
    let bar_x = 190.0_f64;
    let max_bar_w = 430.0_f64;
    let row_h = 28.0_f64;
    let bar_h = 18.0_f64;
    let top_pad = 16.0_f64;
    let bottom_pad = 16.0_f64;
    let height = top_pad + bottom_pad + (items.len() as f64) * row_h;

    let esc_title = escape_xml(title);
    let mut svg = String::new();
    let _ = write!(
        svg,
        "<svg viewBox=\"0 0 {width:.0} {height:.0}\" role=\"img\" aria-label=\"{esc_title}\"><title>{esc_title}</title>"
    );

    for (idx, (label, val)) in items.iter().enumerate() {
        let y = top_pad + (idx as f64) * row_h;
        let bar_w = (val / max_val) * max_bar_w;
        let text_y = y + 13.5;
        let val_x = bar_x + bar_w + 6.0;
        let esc_label = escape_xml(label);
        let esc_val = escape_xml(&format_number(*val));

        let _ = write!(
            svg,
            "<text x=\"{label_x:.1}\" y=\"{text_y:.1}\" text-anchor=\"end\" font-family=\"system-ui, sans-serif\" font-size=\"12\" fill=\"#222\">{esc_label}</text>\
             <rect x=\"{bar_x:.1}\" y=\"{y:.1}\" width=\"{bar_w:.2}\" height=\"{bar_h:.1}\" fill=\"{PALETTE}\"/>\
             <text x=\"{val_x:.1}\" y=\"{text_y:.1}\" font-family=\"system-ui, sans-serif\" font-size=\"12\" fill=\"#222\">{esc_val}</text>"
        );
    }

    svg.push_str("</svg>");
    svg
}

/// Render a vertical column chart as a self-contained SVG string.
pub fn column_chart(labels: &[String], values: &[f64], title: &str) -> String {
    let (items, max_val) = sanitize_values(labels, values);
    if items.is_empty() || max_val <= 0.0 {
        return empty_chart(title);
    }

    let n = items.len() as f64;
    let left_pad = 24.0_f64;
    let right_pad = 24.0_f64;
    let top_pad = 28.0_f64;
    let plot_h = 180.0_f64;
    let bottom_pad = 54.0_f64;
    let col_step = (672.0_f64 / n).clamp(36.0, 96.0);
    let col_w = col_step * 0.65;
    let width = left_pad + right_pad + n * col_step;
    let height = top_pad + plot_h + bottom_pad;
    let base_y = top_pad + plot_h;

    let esc_title = escape_xml(title);
    let mut svg = String::new();
    let _ = write!(
        svg,
        "<svg viewBox=\"0 0 {width:.0} {height:.0}\" role=\"img\" aria-label=\"{esc_title}\"><title>{esc_title}</title>"
    );

    for (idx, (label, val)) in items.iter().enumerate() {
        let x = left_pad + (idx as f64) * col_step + (col_step - col_w) * 0.5;
        let col_h = (val / max_val) * plot_h;
        let y = base_y - col_h;
        let cx = x + col_w * 0.5;
        let val_y = y - 6.0;
        let label_y = base_y + 16.0;
        let esc_label = escape_xml(label);
        let esc_val = escape_xml(&format_number(*val));

        let _ = write!(
            svg,
            "<rect x=\"{x:.1}\" y=\"{y:.2}\" width=\"{col_w:.1}\" height=\"{col_h:.2}\" fill=\"{PALETTE}\"/>\
             <text x=\"{cx:.1}\" y=\"{val_y:.1}\" text-anchor=\"middle\" font-family=\"system-ui, sans-serif\" font-size=\"11\" fill=\"#222\">{esc_val}</text>\
             <text x=\"{cx:.1}\" y=\"{label_y:.1}\" text-anchor=\"middle\" font-family=\"system-ui, sans-serif\" font-size=\"11\" fill=\"#222\">{esc_label}</text>"
        );
    }

    svg.push_str("</svg>");
    svg
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extract_rect_widths(svg: &str) -> Vec<f64> {
        let mut widths = Vec::new();
        for part in svg.split("<rect ") {
            if let Some(after) = part.split("width=\"").nth(1) {
                if let Some(num_str) = after.split('"').next() {
                    if let Ok(w) = num_str.parse::<f64>() {
                        widths.push(w);
                    }
                }
            }
        }
        widths
    }

    #[test]
    fn number_formatting_table() {
        assert_eq!(format_number(1_234_567.0), "1,234,567");
        assert_eq!(format_number(0.5), "0.5");
        assert_eq!(format_number(12.25), "12.25");
        let rounded = format_number(12.255);
        assert!(rounded == "12.25" || rounded == "12.26", "got {rounded}");
        assert_eq!(format_number(0.0), "0");
    }

    #[test]
    fn bar_and_column_escape_truncate_and_scale() {
        let labels = vec![
            "a & b < c > \"d\"".to_string(),
            "this_label_is_definitely_much_longer_than_twenty_eight_chars".to_string(),
        ];
        let values = vec![100.0, 50.0];

        let bar = bar_chart(&labels, &values, "SPF & <Test>");
        assert!(bar.contains("role=\"img\""));
        assert!(bar.contains("<title>SPF &amp; &lt;Test&gt;</title>"));
        assert!(bar.contains("a &amp; b &lt; c &gt; &quot;d&quot;"));
        assert!(bar.contains("this_label_is_definitely_..."));
        assert!(!bar.contains("much_longer_than"));
        assert!(bar.contains("#333446"));
        assert!(!bar.contains("NaN"));
        assert!(!bar.contains("inf"));

        let widths = extract_rect_widths(&bar);
        assert_eq!(widths.len(), 2);
        let ratio = widths[0] / widths[1];
        assert!(
            (ratio - 2.0).abs() < 0.01,
            "expected 2:1 ratio, got {ratio}"
        );

        let col = column_chart(&labels, &values, "Col & <Test>");
        assert!(col.contains("a &amp; b &lt; c &gt; &quot;d&quot;"));
        assert!(col.contains("this_label_is_definitely_..."));
        assert!(col.contains("#333446"));
    }

    #[test]
    fn empty_and_all_zero_give_no_data_without_nan_or_inf() {
        for svg in [
            bar_chart(&[], &[], "Empty"),
            column_chart(&[], &[], "Empty"),
            bar_chart(&["a".to_string()], &[0.0], "Zeros"),
            column_chart(&["a".to_string()], &[0.0], "Zeros"),
        ] {
            assert!(svg.contains("No data"));
            assert!(!svg.contains("NaN"));
            assert!(!svg.contains("inf"));
        }
    }
}
