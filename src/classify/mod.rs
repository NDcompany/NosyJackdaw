//! Classify stored homepages into classes (industries, kinds of business) with regex rules, so a
//! fix to the rules is re-run on pages already crawled, with no re-crawl.
//!
//! A rules file (TOML) holds `common_not` (rules a page out for every class), an optional
//! `parked` pattern (default below) tested on the first 300 characters of the page text, and one
//! `[[class]]` per class with `page` (must match the page's ident: title, description and h1),
//! optional `not` (must not match the ident), optional `need` (must match the ident or the first
//! 3,000 characters of text) and optional `siblings`, tried before the class itself (civil-law
//! notaries before lawyers). Learned on the 2026-12 industries study: titles of parked or
//! for-sale pages still look like a business, only their text says so.

pub mod st_pages;

use std::collections::HashMap;
use std::fs;
use std::path::Path;

use regex::{Regex, RegexBuilder};
use serde::Deserialize;

use crate::store::dataset::{
    ColType, Column, Dataset, DatasetSummary, DatasetWriter, Schema, Value, WriterOptions,
};
use crate::store::html::HtmlStore;
use crate::store::StoreError;

/// Default pattern for parked and for-sale pages, tested on the first 300 characters of text.
pub const DEFAULT_PARKED: &str = r"parked (free|domain)|domain (name )?(is )?for sale|buy (it|this domain) (here|now)|this domain (may be|is) for sale|n.est pas disponible [aà] la vente|registered by a user|deze domeinnaam is te koop|diese domain (steht zum verkauf|kaufen)";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RulesFile {
    #[serde(default)]
    common_not: String,
    parked: Option<String>,
    #[serde(rename = "class")]
    classes: Vec<ClassFile>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ClassFile {
    id: String,
    page: String,
    #[serde(default)]
    not: String,
    #[serde(default)]
    need: String,
    #[serde(default)]
    siblings: Vec<String>,
}

struct Class {
    page: Regex,
    not: Option<Regex>,
    need: Option<Regex>,
    siblings: Vec<String>,
}

/// Compiled classification rules.
pub struct Rules {
    common_not: Option<Regex>,
    parked: Regex,
    order: Vec<String>,
    classes: HashMap<String, Class>,
}

fn words(pat: &str) -> Result<Option<Regex>, String> {
    if pat.trim().is_empty() {
        return Ok(None);
    }
    RegexBuilder::new(&format!(r"\b({pat})\b"))
        .case_insensitive(true)
        .build()
        .map(Some)
        .map_err(|e| format!("bad pattern '{pat}': {e}"))
}

impl Rules {
    /// Parse rules from TOML text.
    pub fn from_toml(text: &str) -> Result<Self, String> {
        let file: RulesFile = toml::from_str(text).map_err(|e| e.to_string())?;
        let parked = RegexBuilder::new(file.parked.as_deref().unwrap_or(DEFAULT_PARKED))
            .case_insensitive(true)
            .build()
            .map_err(|e| format!("bad parked pattern: {e}"))?;
        let mut order = Vec::new();
        let mut classes = HashMap::new();
        for c in file.classes {
            let page = words(&c.page)?.ok_or(format!("class {}: page is empty", c.id))?;
            order.push(c.id.clone());
            classes.insert(
                c.id,
                Class {
                    page,
                    not: words(&c.not)?,
                    need: words(&c.need)?,
                    siblings: c.siblings,
                },
            );
        }
        for c in classes.values() {
            if let Some(s) = c.siblings.iter().find(|s| !classes.contains_key(*s)) {
                return Err(format!("unknown sibling class '{s}'"));
            }
        }
        Ok(Self {
            common_not: words(&file.common_not)?,
            parked,
            order,
            classes,
        })
    }

    /// Load rules from a TOML file.
    pub fn load(path: &Path) -> Result<Self, String> {
        Self::from_toml(&fs::read_to_string(path).map_err(|e| e.to_string())?)
    }

    /// The first candidate class the page confirms, or `None`. With no candidates every class is
    /// tried in file order.
    pub fn classify(&self, ident: &str, cands: &[&str], text: &str) -> Option<String> {
        if self.common_not.as_ref().is_some_and(|r| r.is_match(ident))
            || self.parked.is_match(head(text, 300))
        {
            return None;
        }
        let all: Vec<&str> = self.order.iter().map(String::as_str).collect();
        let cands = if cands.is_empty() { &all[..] } else { cands };
        let near = format!("{ident} {}", head(text, 3000));
        for cand in cands {
            let Some(c) = self.classes.get(*cand) else {
                continue;
            };
            for k in c.siblings.iter().map(String::as_str).chain([*cand]) {
                let x = &self.classes[k];
                if x.page.is_match(ident)
                    && !x.not.as_ref().is_some_and(|r| r.is_match(ident))
                    && x.need.as_ref().is_none_or(|r| r.is_match(&near))
                {
                    return Some(k.to_string());
                }
            }
        }
        None
    }
}

fn head(s: &str, chars: usize) -> &str {
    s.char_indices().nth(chars).map_or(s, |(i, _)| &s[..i])
}

/// The parts of a page that classification and hand checks read.
#[derive(Debug, PartialEq, Eq)]
pub struct Page {
    /// Title, meta description and first h1, joined with " | ".
    pub ident: String,
    /// Visible text, whitespace collapsed.
    pub text: String,
}

/// Pull the ident and visible text out of HTML. Regex based on purpose: enough for titles and
/// opening text, not a full parser.
pub fn extract(html: &str) -> Page {
    use std::sync::OnceLock;
    static RX: OnceLock<[Regex; 6]> = OnceLock::new();
    let [title, desc, h1, drop, tag, ws] = RX.get_or_init(|| {
        let r = |p: &str| RegexBuilder::new(p).case_insensitive(true).dot_matches_new_line(true).build().unwrap();
        [
            r(r"<title[^>]*>(.*?)</title>"),
            r(r#"<meta[^>]+name=["']description["'][^>]*content=["']([^"']*)"#),
            r(r"<h1[^>]*>(.*?)</h1>"),
            r(r"<(script|style|noscript|template|head)\b.*?</(script|style|noscript|template|head)>"),
            r(r"<[^>]+>"),
            r(r"\s+"),
        ]
    });
    let clean = |s: &str| {
        ws.replace_all(&unescape(&tag.replace_all(s, " ")), " ")
            .trim()
            .to_string()
    };
    let parts: Vec<String> = [title, desc, h1]
        .iter()
        .filter_map(|r| r.captures(html).map(|c| clean(&c[1])))
        .filter(|s| !s.is_empty())
        .collect();
    let body = drop.replace_all(html, " ");
    Page {
        ident: parts.join(" | "),
        text: clean(&body),
    }
}

fn unescape(s: &str) -> String {
    s.replace("&amp;", "&")
        .replace("&nbsp;", " ")
        .replace("&#39;", "'")
        .replace("&quot;", "\"")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
}

/// Schema of a classify dataset: one row per stored homepage.
pub fn classify_schema() -> Schema {
    let col = |name: &str, nullable| Column {
        name: name.to_string(),
        ty: ColType::Str,
        nullable,
    };
    Schema {
        columns: vec![
            col("host", false),
            col("url", false),
            col("class", true),
            col("ident", false),
            col("text", false),
        ],
    }
}

/// Frame labels (candidate classes, comma-separated) by `key(host)`.
// ponytail: the host -> label map is the one thing held in memory (about 100 bytes a host);
// stream a sorted join if a frame ever passes ~20 million labelled hosts.
fn load_labels(
    frame_dir: &Path,
    key: fn(&str) -> String,
) -> Result<HashMap<String, String>, StoreError> {
    let mut labels = HashMap::new();
    for row in Dataset::open(frame_dir)?.rows()? {
        if let [Value::Str(h), Value::Str(l), ..] = &row?[..] {
            labels.insert(key(h), l.clone());
        }
    }
    Ok(labels)
}

fn cands_of<'a>(labels: &'a HashMap<String, String>, key: &str) -> Vec<&'a str> {
    labels
        .get(key)
        .map(|l| {
            l.split(',')
                .map(str::trim)
                .filter(|c| !c.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

/// Classify the homepages in ShoutingToad crawl files (`.shoutingtoad`, `.ndjson`, `.ndjson.gz`)
/// into `out_dir`, rewritten each run. Sites are keyed by registered domain, in the frame and in
/// the output's `host` column, as in the 2026-12 study. Each file is read whole, one at a time.
pub fn run_classify_st(
    rules: &Rules,
    frame_dir: &Path,
    files: &[&Path],
    out_dir: &Path,
) -> Result<DatasetSummary, StoreError> {
    let labels = load_labels(frame_dir, st_pages::site_key)?;
    if out_dir.exists() {
        fs::remove_dir_all(out_dir)?;
    }
    let mut w = DatasetWriter::create(out_dir, classify_schema(), WriterOptions::default())?;
    for f in files {
        for p in st_pages::homepages(f).map_err(|e| StoreError::Io(std::io::Error::other(e)))? {
            let class = rules.classify(&p.ident, &cands_of(&labels, &p.key), &p.text);
            w.append(vec![
                Value::Str(p.key),
                Value::Str(p.url),
                class.map_or(Value::Null, Value::Str),
                Value::Str(p.ident),
                Value::Str(head(&p.text, 300).to_string()),
            ])?;
        }
    }
    w.finish()
}

/// Classify every stored homepage of `crawl_dir` into `out_dir` (rewritten each run: it is
/// derived data). Candidates come from the frame's labels (`frame_dir`); unlabelled hosts try
/// every class. Rows are streamed, never held in memory.
pub fn run_classify(
    rules: &Rules,
    frame_dir: &Path,
    crawl_dir: &Path,
    html_root: &Path,
    out_dir: &Path,
) -> Result<DatasetSummary, StoreError> {
    let labels = load_labels(frame_dir, str::to_string)?;
    if out_dir.exists() {
        fs::remove_dir_all(out_dir)?;
    }
    let html = HtmlStore::new(html_root);
    let mut w = DatasetWriter::create(out_dir, classify_schema(), WriterOptions::default())?;
    for row in Dataset::open(crawl_dir)?.rows()? {
        let row = row?;
        let (Value::Str(host), Value::Str(url), Value::Str(kind), Value::Str(hash)) =
            (&row[0], &row[1], &row[2], &row[4])
        else {
            continue;
        };
        if kind != "homepage" {
            continue;
        }
        let page = extract(&String::from_utf8_lossy(&html.get(hash)?));
        let cands = cands_of(&labels, host);
        let class = rules.classify(&page.ident, &cands, &page.text);
        w.append(vec![
            Value::Str(host.clone()),
            Value::Str(url.clone()),
            class.map_or(Value::Null, Value::Str),
            Value::Str(page.ident),
            Value::Str(head(&page.text, 300).to_string()),
        ])?;
    }
    w.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    const RULES: &str = r#"
common_not = "software|directory"
[[class]]
id = "lawyer"
page = "lawyers?|law firm|attorney"
siblings = ["notary"]
[[class]]
id = "notary"
page = "notaris\\w*|notar\\b|notaire"
[[class]]
id = "cafe"
page = "caf[eé]|coffee shop"
not = "vending"
need = "menu|breakfast|espresso|opening hours"
"#;

    #[test]
    fn rules_classify_with_not_need_siblings_and_parked() {
        let r = Rules::from_toml(RULES).unwrap();
        assert_eq!(
            r.classify("Smith Law Firm | Lawyers in Austin", &["lawyer"], "")
                .as_deref(),
            Some("lawyer")
        );
        assert_eq!(
            r.classify("Notariskantoor Jansen | Notaris en lawyer", &["lawyer"], "")
                .as_deref(),
            Some("notary")
        );
        assert_eq!(
            r.classify("Lawyer directory | Find one", &["lawyer"], ""),
            None
        );
        assert_eq!(
            r.classify("Cafe Rosa", &["cafe"], "Breakfast menu from 8")
                .as_deref(),
            Some("cafe")
        );
        assert_eq!(r.classify("Cafe Rosa", &["cafe"], "Welcome"), None);
        assert_eq!(
            r.classify("Cafe vending machines", &["cafe"], "espresso"),
            None
        );
        assert_eq!(
            r.classify(
                "Cool Cafe | Coffee shop",
                &[],
                "This domain may be for sale. Buy it here. menu"
            ),
            None
        );
        assert_eq!(
            r.classify("Cool Cafe | Coffee shop", &[], "Our menu and opening hours")
                .as_deref(),
            Some("cafe")
        );
        assert!(Rules::from_toml("[[class]]\nid='a'\npage='x'\nsiblings=['b']").is_err());
    }

    /// The study's own rules (examples/industries/rules.toml, generated from its Python) pass the
    /// Python script's self-test.
    #[test]
    fn industries_rules_match_the_python_self_test() {
        let r = Rules::from_toml(include_str!("../../examples/industries/rules.toml")).unwrap();
        assert_eq!(r.order.len(), 116);
        let cases: &[(&str, &[&str], &str, Option<&str>)] = &[
            (
                "Smith Family Dentistry | Your dentist in Austin",
                &["dentist"],
                "",
                Some("dentist"),
            ),
            (
                "Tandartspraktijk De Molen | Tandarts in Utrecht",
                &["dentist"],
                "",
                Some("dentist"),
            ),
            ("Dental Supplies Wholesale", &["dentist"], "", None),
            (
                "Joe the Plumber | No job too small, plumber near me",
                &["plumber"],
                "",
                Some("plumber"),
            ),
            ("Cafeteria software for schools", &["cafe"], "", None),
            ("Start your journey | Coaching", &["artist"], "", None),
            (
                "Jane Doe | Contemporary artist, original paintings",
                &["painter", "artist"],
                "",
                Some("artist"),
            ),
            (
                "Elektro Müller GmbH | Elektroinstallation Köln",
                &["electrician"],
                "",
                Some("electrician"),
            ),
            (
                "Cool Air HVAC | Heating and cooling",
                &["hvac"],
                "This domain may be for sale. Buy it here",
                None,
            ),
            (
                "Smith Mechanical | HVAC and plumbing contractor",
                &["car_repair"],
                "",
                None,
            ),
            (
                "Joe's Auto Repair | Car mechanic in Austin",
                &["car_repair"],
                "brakes, tyres, MOT",
                Some("car_repair"),
            ),
            ("Lee & Co CPA | Insurance broker", &["accountant"], "", None),
            (
                "Lee & Co CPAs | Tax preparation and bookkeeping",
                &["accountant"],
                "",
                Some("accountant"),
            ),
            ("Grand Ballroom Dance School", &["wedding_venue"], "", None),
            (
                "Gelateria Da Marco | Gelato artigianale",
                &["icecream"],
                "",
                Some("icecream"),
            ),
            (
                "Notariskantoor Jansen | Uw notaris in Utrecht",
                &["lawyer"],
                "",
                Some("notary"),
            ),
            (
                "Notariat Mariazell | Ihr Notar in Mariazell",
                &["lawyer"],
                "",
                Some("notary"),
            ),
            (
                "Tan & Chan | Lawyer Malaysia - Attorney & Notary Public",
                &["lawyer"],
                "",
                Some("lawyer"),
            ),
            (
                "Notaría 7 | Escrituras y poderes notariales",
                &["lawyer"],
                "",
                Some("notary"),
            ),
        ];
        for (ident, cands, text, want) in cases {
            assert_eq!(r.classify(ident, cands, text).as_deref(), *want, "{ident}");
        }
    }

    #[test]
    fn extract_reads_ident_and_text() {
        let p = extract(
            r#"<html><head><title>Joe &amp; Co</title><meta name="description" content="Plumbers in Leeds"><style>p{}</style></head>
            <body><script>var x=1</script><h1>No job <b>too</b> small</h1><p>Call   us</p></body></html>"#,
        );
        assert_eq!(p.ident, "Joe & Co | Plumbers in Leeds | No job too small");
        assert_eq!(p.text, "No job too small Call us");
        assert_eq!(head("héllo", 2), "hé");
    }
}
