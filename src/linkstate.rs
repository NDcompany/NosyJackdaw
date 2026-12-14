//! Link states from ShoutingToad list-mode output: is each listed URL alive, parked, gone,
//! blocked, an error, or a local hiccup to rerun? Learned on the 2026-12 ScriptXeno studies:
//! a 200 is not "alive" when the page says the domain is for sale, a single-page app answers
//! `/llms.txt` with its HTML page, and a resolver hiccup must never be counted as a dead site.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;

use regex::RegexBuilder;

use crate::classify::DEFAULT_PARKED;
use crate::store::dataset::{
    ColType, Column, DatasetSummary, DatasetWriter, Schema, Value, WriterOptions,
};

const EXTRA_PARKED: &str =
    "hugedomains|sedo|dan\\.com|afternic|domain has expired|website expired|account suspended";

/// One crawled address, as much of its `internal.csv` row as the states need.
#[derive(Debug, Clone, Default)]
struct Rec {
    status: u16,
    kind: String,
    status_text: String,
    redirect: String,
    title: String,
    error_class: String,
}

/// Schema of a link-state dataset.
pub fn linkstate_schema() -> Schema {
    let col = |name: &str, ty, nullable| Column {
        name: name.to_string(),
        ty,
        nullable,
    };
    Schema {
        columns: vec![
            col("url", ColType::Str, false),
            col("final_url", ColType::Str, false),
            col("state", ColType::Str, false),
            col("status_code", ColType::Int, false),
            col("reason", ColType::Str, false),
        ],
    }
}

fn read_internal(files: &[&Path]) -> Result<(HashMap<String, Rec>, Vec<String>), String> {
    let mut map = HashMap::new();
    let mut order = Vec::new();
    for f in files {
        let err = |e: &dyn std::fmt::Display| format!("{}: {e}", f.display());
        let mut r = csv::Reader::from_path(f).map_err(|e| err(&e))?;
        let h = r.headers().map_err(|e| err(&e))?.clone();
        let at = |name: &str| h.iter().position(|c| c == name);
        let address = at("Address").ok_or_else(|| err(&"no Address column"))?;
        let col = |rec: &csv::StringRecord, name: &str| {
            at(name)
                .and_then(|i| rec.get(i))
                .unwrap_or_default()
                .to_string()
        };
        for rec in r.records() {
            let rec = rec.map_err(|e| err(&e))?;
            let url = rec.get(address).unwrap_or_default().to_string();
            let mut title = col(&rec, "Title 1");
            if let Some((i, _)) = title.char_indices().nth(200) {
                title.truncate(i);
            }
            let x = Rec {
                status: col(&rec, "Status Code").trim().parse().unwrap_or(0),
                kind: col(&rec, "Type"),
                status_text: col(&rec, "Status"),
                redirect: col(&rec, "Redirect URL"),
                title,
                error_class: col(&rec, "Error Class"),
            };
            if map.insert(url.clone(), x).is_none() {
                order.push(url);
            }
        }
    }
    Ok((map, order))
}

/// The state of `url`: (state, final url, final status, reason).
fn state_of(
    url: &str,
    map: &HashMap<String, Rec>,
    parked: &regex::Regex,
    text_only: &[String],
) -> (&'static str, String, u16, String) {
    let mut cur = url.to_string();
    for hop in 0..=5 {
        let Some(r) = map.get(&cur) else {
            return if hop == 0 {
                ("missing", cur, 0, "not in the crawl files".into())
            } else {
                (
                    "redirect_off_list",
                    cur,
                    0,
                    "redirects to an address not crawled".into(),
                )
            };
        };
        let s = r.status;
        if (300..400).contains(&s) && !r.redirect.is_empty() {
            if hop == 5 {
                return ("error", cur, s, "more than 5 redirects".into());
            }
            cur = r.redirect.clone();
            continue;
        }
        let low = r.status_text.to_lowercase();
        let reason = if r.error_class.is_empty() {
            r.status_text.clone()
        } else {
            format!("{} ({})", r.status_text, r.error_class)
        };
        let state = match s {
            0 if matches!(r.error_class.as_str(), "dns_temporary" | "local_io")
                || low.contains("temporary failure in name resolution")
                || low.contains("os error 22") =>
            {
                "temp_fail"
            }
            0 if low.contains("robots")
                || matches!(r.error_class.as_str(), "rate_limited" | "bot_check") =>
            {
                "blocked"
            }
            0 => "gone",
            401 | 403 | 429 | 503 => "blocked",
            200..=299 => {
                let head: String = format!("{} {}", r.title, r.status_text)
                    .chars()
                    .take(300)
                    .collect();
                let path = url.split(['?', '#']).next().unwrap_or(url).to_lowercase();
                if parked.is_match(&head) {
                    "parked"
                } else if text_only.iter().any(|x| path.ends_with(&x.to_lowercase()))
                    && r.kind != "Text"
                {
                    return ("wrong_type", cur, s, format!("served as {}", r.kind));
                } else {
                    "alive"
                }
            }
            _ => "error",
        };
        return (state, cur, s, reason);
    }
    unreachable!("the loop returns by its last hop")
}

/// Classify the URLs of `urls` (or every address in the files) into `out_dir`, rewritten each
/// run. Returns the dataset summary and the count per state.
pub fn run_linkstate(
    internal: &[&Path],
    urls: Option<&Path>,
    text_only: &[String],
    out_dir: &Path,
) -> Result<(DatasetSummary, BTreeMap<&'static str, u64>), String> {
    let (map, order) = read_internal(internal)?;
    let listed: Vec<String> = match urls {
        Some(p) => fs::read_to_string(p)
            .map_err(|e| format!("{}: {e}", p.display()))?
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .map(str::to_string)
            .collect(),
        None => order,
    };
    let parked = RegexBuilder::new(&format!("{DEFAULT_PARKED}|{EXTRA_PARKED}"))
        .case_insensitive(true)
        .build()
        .map_err(|e| e.to_string())?;
    if out_dir.exists() {
        fs::remove_dir_all(out_dir).map_err(|e| e.to_string())?;
    }
    let mut w = DatasetWriter::create(out_dir, linkstate_schema(), WriterOptions::default())
        .map_err(|e| e.to_string())?;
    let mut counts = BTreeMap::new();
    for url in listed {
        let (state, fin, status, reason) = state_of(&url, &map, &parked, text_only);
        *counts.entry(state).or_insert(0) += 1;
        w.append(vec![
            Value::Str(url),
            Value::Str(fin),
            Value::Str(state.to_string()),
            Value::Int(i64::from(status)),
            Value::Str(reason),
        ])
        .map_err(|e| e.to_string())?;
    }
    Ok((w.finish().map_err(|e| e.to_string())?, counts))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::dataset::Dataset;

    #[test]
    fn every_state_redirects_and_text_only_urls() {
        let dir = tempfile::tempdir().unwrap();
        let csv = dir.path().join("internal.csv");
        fs::write(
            &csv,
            "Address,Type,Status Code,Status,Title 1,Redirect URL,Error Class\n\
             https://a.com/,HTML,200,OK,A shop,,\n\
             https://p.com/,HTML,200,OK,This domain is for sale on HugeDomains,,\n\
             https://g.com/,,0,DNS lookup failed,,,dns_nxdomain\n\
             https://t.com/,,0,Temporary failure in name resolution,,,dns_temporary\n\
             https://r.com/,,0,Blocked by robots.txt,,,\n\
             https://f.com/,HTML,403,Forbidden,,,\n\
             https://e.com/,HTML,404,Not Found,,,\n\
             https://x.com/,HTML,301,Moved,,https://y.com/,\n\
             https://y.com/,HTML,302,Found,,https://a.com/,\n\
             https://o.com/,HTML,301,Moved,,https://elsewhere.com/,\n\
             https://s.com/llms.txt,HTML,200,OK,My app,,\n\
             https://k.com/llms.txt,Text,200,OK,,,\n",
        )
        .unwrap();
        let out = dir.path().join("states");
        let (sum, counts) =
            run_linkstate(&[csv.as_path()], None, &[".txt".to_string()], &out).unwrap();
        assert_eq!(sum.rows, 12);
        let rows: Vec<(String, String, String)> = Dataset::open(&out)
            .unwrap()
            .rows()
            .unwrap()
            .map(|r| match &r.unwrap()[..] {
                [Value::Str(u), Value::Str(f), Value::Str(s), ..] => {
                    (u.clone(), f.clone(), s.clone())
                }
                other => panic!("{other:?}"),
            })
            .collect();
        let state = |u: &str| rows.iter().find(|r| r.0 == u).unwrap().2.clone();
        assert_eq!(state("https://a.com/"), "alive");
        assert_eq!(state("https://p.com/"), "parked");
        assert_eq!(state("https://g.com/"), "gone");
        assert_eq!(state("https://t.com/"), "temp_fail");
        assert_eq!(state("https://r.com/"), "blocked");
        assert_eq!(state("https://f.com/"), "blocked");
        assert_eq!(state("https://e.com/"), "error");
        assert_eq!(state("https://x.com/"), "alive");
        assert_eq!(
            rows.iter().find(|r| r.0 == "https://x.com/").unwrap().1,
            "https://a.com/"
        );
        assert_eq!(state("https://o.com/"), "redirect_off_list");
        assert_eq!(state("https://s.com/llms.txt"), "wrong_type");
        assert_eq!(state("https://k.com/llms.txt"), "alive");
        assert_eq!(counts["alive"], 4);

        let list = dir.path().join("urls.txt");
        fs::write(&list, "https://a.com/\nhttps://new.com/\n").unwrap();
        let (_, counts) = run_linkstate(&[csv.as_path()], Some(&list), &[], &out).unwrap();
        assert_eq!((counts["alive"], counts["missing"]), (1, 1));
    }
}
