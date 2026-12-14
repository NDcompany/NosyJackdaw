//! Homepages read straight from ShoutingToad crawl files, so a study crawled by ShoutingToad in
//! list mode (the 2026-12 industries study) is classified here with the same results as its
//! Python scripts. A `crawl.shoutingtoad` file is gzip JSON with a `pages` list (or map); a
//! `pages.ndjson` file (plain or `.gz`) has one page per line. Only the fields classification
//! reads are kept, with the text cut to 3,000 characters while it is read.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use flate2::read::MultiGzDecoder;
use serde::de::{self, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;

use super::head;

/// Registered domain of a host, the study's own rule: `www.` dropped, three labels kept for
/// `co`, `com`, `org`, `net` and `ac` under a two-letter ending (`x.co.uk`), else two.
pub fn reg_domain(host: &str) -> String {
    let h = host.to_lowercase();
    let mut p: Vec<&str> = h.trim_matches('.').split('.').collect();
    if p.first() == Some(&"www") {
        p.remove(0);
    }
    let n = p.len();
    let keep = if n > 2
        && ["co", "com", "org", "net", "ac"].contains(&p[n - 2])
        && p[n - 1].chars().count() == 2
    {
        3
    } else {
        2
    };
    p[n.saturating_sub(keep)..].join(".")
}

/// Host of a URL (or the text itself when it has no scheme), lower case, without port or user.
pub fn host_of(url: &str) -> String {
    let rest = url.split_once("://").map_or(url, |(_, r)| r);
    let auth = rest.split(['/', '?', '#']).next().unwrap_or("");
    let auth = auth.rsplit_once('@').map_or(auth, |(_, h)| h);
    auth.split(':').next().unwrap_or("").to_lowercase()
}

/// The key a site is matched on in frames and hand checks: the registered domain of its host.
pub fn site_key(url_or_host: &str) -> String {
    reg_domain(&host_of(url_or_host.trim()))
}

#[derive(Default)]
struct Html {
    present: bool,
    titles: Vec<String>,
    metas: Vec<String>,
    h1: Vec<String>,
    text: String,
}

fn strs(v: serde_json::Value) -> Vec<String> {
    let v = match v {
        serde_json::Value::String(s) => serde_json::from_str(&s).unwrap_or_default(),
        other => other,
    };
    match v {
        serde_json::Value::Array(a) => a
            .into_iter()
            .map(|x| match x {
                serde_json::Value::String(s) => s,
                other => other.to_string(),
            })
            .collect(),
        _ => Vec::new(),
    }
}

impl<'de> Deserialize<'de> for Html {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Html;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an html object")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Html, E> {
                Ok(Html::default())
            }
            fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<Html, A::Error> {
                let mut h = Html::default();
                while let Some(k) = m.next_key::<String>()? {
                    h.present = true;
                    match k.as_str() {
                        "titles" => h.titles = strs(m.next_value()?),
                        "meta_descriptions" => h.metas = strs(m.next_value()?),
                        "h1" => h.h1 = strs(m.next_value()?),
                        "text" => {
                            let t: Option<String> = m.next_value()?;
                            h.text = head(&t.unwrap_or_default(), 3000).to_string();
                        }
                        _ => {
                            m.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(h)
            }
        }
        d.deserialize_any(V)
    }
}

#[derive(Deserialize)]
struct Page {
    #[serde(default)]
    url: String,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    status: Option<serde_json::Number>,
    #[serde(default)]
    depth: Option<serde_json::Number>,
    #[serde(default)]
    redirect_to: Option<String>,
    #[serde(default)]
    html: Option<Html>,
}

struct Pages(Vec<Page>);

impl<'de> Deserialize<'de> for Pages {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Pages;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a list or map of pages")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut s: A) -> Result<Pages, A::Error> {
                let mut v = Vec::new();
                while let Some(p) = s.next_element()? {
                    v.push(p);
                }
                Ok(Pages(v))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<Pages, A::Error> {
                let mut v = Vec::new();
                while let Some((_, p)) = m.next_entry::<IgnoredAny, Page>()? {
                    v.push(p);
                }
                Ok(Pages(v))
            }
        }
        d.deserialize_any(V)
    }
}

#[derive(Deserialize)]
struct CrawlFile {
    pages: Pages,
}

/// A homepage read from a ShoutingToad file.
#[derive(Debug, PartialEq, Eq)]
pub struct StHome {
    /// Registered domain of the seed it came from.
    pub key: String,
    /// The page's own URL.
    pub url: String,
    /// Titles, descriptions and h1s, joined as `titles | descriptions | h1s`, whitespace collapsed.
    pub ident: String,
    /// Visible text, first 3,000 characters.
    pub text: String,
}

fn reader(path: &Path) -> std::io::Result<Box<dyn BufRead>> {
    let f = File::open(path)?;
    let name = path.to_string_lossy();
    let gz = name.ends_with(".gz") || name.ends_with(".shoutingtoad");
    Ok(if gz {
        Box::new(BufReader::new(MultiGzDecoder::new(BufReader::new(f))))
    } else {
        Box::new(BufReader::new(f))
    })
}

fn load(path: &Path) -> Result<Vec<Page>, String> {
    let err = |e: &dyn fmt::Display| format!("{}: {e}", path.display());
    let r = reader(path).map_err(|e| err(&e))?;
    if path.to_string_lossy().ends_with(".shoutingtoad") {
        let f: CrawlFile = serde_json::from_reader(r).map_err(|e| err(&e))?;
        return Ok(f.pages.0);
    }
    let mut out = Vec::new();
    for line in r.lines() {
        let line = line.map_err(|e| err(&e))?;
        if !line.trim().is_empty() {
            out.push(serde_json::from_str(&line).map_err(|e| err(&e))?);
        }
    }
    Ok(out)
}

fn is_int(n: &Option<serde_json::Number>, v: i64) -> bool {
    n.as_ref().and_then(serde_json::Number::as_f64) == Some(v as f64)
}

/// Homepages of one file: once per seed domain, the 200 page its seed (or the seed's redirect
/// chain, up to four hops) ended on. The file's kept fields are held while it is read.
pub fn homepages(path: &Path) -> Result<Vec<StHome>, String> {
    let pages = load(path)?;
    let mut seed_of: HashMap<String, String> = pages
        .iter()
        .filter(|p| p.source.as_deref() == Some("Seed"))
        .map(|p| (p.url.clone(), p.url.clone()))
        .collect();
    for _ in 0..4 {
        for p in &pages {
            if let (Some(to), Some(seed)) = (&p.redirect_to, seed_of.get(&p.url).cloned()) {
                if !to.is_empty() {
                    seed_of.entry(to.clone()).or_insert(seed);
                }
            }
        }
    }
    let mut done = HashSet::new();
    let mut out = Vec::new();
    for p in pages {
        let depth_ok = p.depth.is_none() || is_int(&p.depth, 0);
        let Some(html) = p.html.filter(|h| h.present) else {
            continue;
        };
        let Some(seed) = seed_of.get(&p.url) else {
            continue;
        };
        if !is_int(&p.status, 200) || !depth_ok {
            continue;
        }
        let key = reg_domain(&host_of(seed));
        if !done.insert(key.clone()) {
            continue;
        }
        let raw = format!(
            "{} | {} | {}",
            html.titles.join(" "),
            html.metas.join(" "),
            html.h1.join(" ")
        );
        out.push(StHome {
            key,
            url: p.url,
            ident: raw.split_whitespace().collect::<Vec<_>>().join(" "),
            text: html.text,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn gz(bytes: &[u8]) -> Vec<u8> {
        use std::io::Write;
        let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        e.write_all(bytes).unwrap();
        e.finish().unwrap()
    }

    #[test]
    fn reg_domain_matches_the_study_rule() {
        assert_eq!(reg_domain("www.Example.com"), "example.com");
        assert_eq!(reg_domain("shop.x.co.uk"), "x.co.uk");
        assert_eq!(reg_domain("a.b.com.au"), "b.com.au");
        assert_eq!(reg_domain("a.b.c.de"), "c.de");
        assert_eq!(reg_domain("example.com."), "example.com");
        assert_eq!(site_key("https://www.x.co.uk/path?q=1"), "x.co.uk");
        assert_eq!(site_key("x.co.uk"), "x.co.uk");
    }

    const PAGES: &str = r#"[
 {"url":"https://a.com/","source":"Seed","status":301,"depth":0,"redirect_to":"https://www.a.com/","html":null},
 {"url":"https://www.a.com/","source":"Redirect","status":200,"depth":0,"html":{"titles":["A  Dental"],"meta_descriptions":"[\"Teeth\"]","h1":[],"text":"Hello there","links":[{"url":"x"}]}},
 {"url":"https://b.com/","source":"Seed","status":404,"depth":0,"html":{"titles":["B"]}},
 {"url":"https://c.com/","source":"Seed","status":200,"depth":1,"html":{"titles":["C"]}},
 {"url":"https://d.com/","source":"Seed","status":200,"depth":null,"html":{}},
 {"url":"https://e.com/","source":"Seed","status":200,"html":{"titles":["E one"],"text":null}},
 {"url":"https://www.e.com/","source":"Seed","status":200,"depth":0,"html":{"titles":["E two"]}}
]"#;

    #[test]
    fn homepages_follow_seeds_and_skip_what_the_study_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let list = dir.path().join("l.shoutingtoad");
        std::fs::write(
            &list,
            gz(format!(r#"{{"site":{{"x":1}},"pages":{PAGES}}}"#).as_bytes()),
        )
        .unwrap();
        let got = homepages(&list).unwrap();
        // ShoutingToad may write several gzip members one after another.
        let json = format!(r#"{{"pages":{PAGES}}}"#);
        let (a, b) = json.split_at(json.len() / 2);
        let multi = dir.path().join("multi.shoutingtoad");
        std::fs::write(&multi, [gz(a.as_bytes()), gz(b.as_bytes())].concat()).unwrap();
        assert_eq!(homepages(&multi).unwrap().len(), 2);
        assert_eq!(got.len(), 2);
        assert_eq!(got[0].key, "a.com");
        assert_eq!(got[0].url, "https://www.a.com/");
        assert_eq!(got[0].ident, "A Dental | Teeth |");
        assert_eq!(got[0].text, "Hello there");
        assert_eq!(got[1].ident, "E one | |");

        let map: serde_json::Value = serde_json::from_str(PAGES).unwrap();
        let obj: serde_json::Map<String, serde_json::Value> = map
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
            .map(|(i, p)| (i.to_string(), p.clone()))
            .collect();
        let m = dir.path().join("m.shoutingtoad");
        std::fs::write(
            &m,
            gz(format!(r#"{{"pages":{}}}"#, serde_json::Value::Object(obj)).as_bytes()),
        )
        .unwrap();
        assert_eq!(homepages(&m).unwrap(), got);

        let nd = dir.path().join("pages.ndjson");
        let lines: Vec<String> = map
            .as_array()
            .unwrap()
            .iter()
            .map(|p| p.to_string())
            .collect();
        std::fs::write(&nd, lines.join("\n")).unwrap();
        assert_eq!(homepages(&nd).unwrap(), got);
    }
}
