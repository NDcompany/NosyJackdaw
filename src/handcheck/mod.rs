//! Precision hand checks: draw N random confirmed items per class with a recorded seed, leave out
//! items already judged in earlier draws, judge them by hand in a CSV, then score every class
//! against a pass mark. When all classes pass, the job's gate file is written, which lets a gated
//! job (see `job run`) go on. Learned on the 2026-12 industries study: 25 per class, pass at 22,
//! a fresh seed (2027, 2028) for each later draw, fixes re-run on stored pages.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::path::Path;

use crate::store::dataset::{Dataset, Value};

/// Columns of a hand-check CSV. `correct` is filled in by the person judging: y or n.
pub const HEADER: [&str; 5] = ["class", "host", "ident", "text", "correct"];

/// Small seeded generator (splitmix64), so a draw is reproducible from its seed alone.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
}

/// Hosts already judged in earlier check files, to leave out of a new draw.
pub fn judged_hosts(files: &[&Path]) -> Result<HashSet<String>, String> {
    let mut out = HashSet::new();
    for f in files {
        let mut r = csv::Reader::from_path(f).map_err(|e| format!("{}: {e}", f.display()))?;
        for rec in r.records() {
            let rec = rec.map_err(|e| e.to_string())?;
            out.insert(rec.get(1).unwrap_or_default().to_string());
        }
    }
    Ok(out)
}

/// Draw up to `n` confirmed rows per class from a classify dataset (reservoir sampling, so memory
/// is classes x n) and write them to `out` as a hand-check CSV. Returns rows written.
pub fn draw(
    classify_dir: &Path,
    n: usize,
    seed: u64,
    exclude: &HashSet<String>,
    out: &Path,
) -> Result<usize, String> {
    let mut rng = Rng(seed);
    let mut seen: HashMap<String, u64> = HashMap::new();
    let mut pick: BTreeMap<String, Vec<[String; 3]>> = BTreeMap::new();
    let ds = Dataset::open(classify_dir).map_err(|e| e.to_string())?;
    for row in ds.rows().map_err(|e| e.to_string())? {
        let row = row.map_err(|e| e.to_string())?;
        let (Value::Str(host), Value::Str(class), Value::Str(ident), Value::Str(text)) =
            (&row[0], &row[2], &row[3], &row[4])
        else {
            continue;
        };
        if exclude.contains(host) {
            continue;
        }
        let c = seen.entry(class.clone()).or_default();
        let slot = pick.entry(class.clone()).or_default();
        let item = [host.clone(), ident.clone(), text.clone()];
        if slot.len() < n {
            slot.push(item);
        } else {
            let j = rng.below(*c + 1) as usize;
            if j < n {
                slot[j] = item;
            }
        }
        *c += 1;
    }
    let mut w = csv::Writer::from_path(out).map_err(|e| e.to_string())?;
    w.write_record(HEADER).map_err(|e| e.to_string())?;
    let mut rows = 0;
    for (class, items) in pick {
        for [host, ident, text] in items {
            w.write_record([class.as_str(), &host, &ident, &text, ""])
                .map_err(|e| e.to_string())?;
            rows += 1;
        }
    }
    w.flush().map_err(|e| e.to_string())?;
    Ok(rows)
}

/// One class's hand-check result.
#[derive(Debug, PartialEq, Eq)]
pub struct ClassScore {
    /// Class id.
    pub class: String,
    /// Items drawn for it in the deciding file.
    pub drawn: usize,
    /// Items judged so far.
    pub judged: usize,
    /// Items judged correct.
    pub correct: usize,
    /// Correct items needed: `pass` of every `of`, scaled to `drawn` and rounded up.
    pub needed: usize,
}

impl ClassScore {
    /// Whether every item is judged and enough are correct.
    pub fn passed(&self) -> bool {
        self.drawn > 0 && self.judged == self.drawn && self.correct >= self.needed
    }
}

/// Score `classes` from check files; for each class the last file that has it decides (a second
/// draw replaces the first). A class with no file scores as not drawn.
pub fn score(
    classes: &[String],
    files: &[&Path],
    pass: usize,
    of: usize,
) -> Result<Vec<ClassScore>, String> {
    let mut by: HashMap<String, (usize, usize, usize)> = HashMap::new();
    for f in files {
        let mut here: HashMap<String, (usize, usize, usize)> = HashMap::new();
        let file = File::open(f).map_err(|e| format!("{}: {e}", f.display()))?;
        for rec in csv::Reader::from_reader(file).records() {
            let rec = rec.map_err(|e| e.to_string())?;
            let e = here
                .entry(rec.get(0).unwrap_or_default().to_string())
                .or_default();
            e.0 += 1;
            match rec
                .get(4)
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase()
                .as_str()
            {
                "y" | "yes" | "1" | "true" => {
                    e.1 += 1;
                    e.2 += 1;
                }
                "n" | "no" | "0" | "false" => e.1 += 1,
                _ => {}
            }
        }
        by.extend(here);
    }
    Ok(classes
        .iter()
        .map(|c| {
            let (drawn, judged, correct) = by.get(c).copied().unwrap_or_default();
            ClassScore {
                class: c.clone(),
                drawn,
                judged,
                correct,
                needed: (drawn * pass).div_ceil(of.max(1)),
            }
        })
        .collect())
}

/// Classes with at least one confirmed row in a classify dataset.
pub fn classes_in(classify_dir: &Path) -> Result<Vec<String>, String> {
    let mut set = std::collections::BTreeSet::new();
    let ds = Dataset::open(classify_dir).map_err(|e| e.to_string())?;
    for row in ds.rows().map_err(|e| e.to_string())? {
        if let Value::Str(c) = &row.map_err(|e| e.to_string())?[2] {
            set.insert(c.clone());
        }
    }
    Ok(set.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::classify::classify_schema;
    use crate::store::dataset::{DatasetWriter, WriterOptions};

    fn dataset(dir: &Path) {
        let mut w =
            DatasetWriter::create(dir, classify_schema(), WriterOptions::default()).unwrap();
        for i in 0..100 {
            let class = if i % 2 == 0 {
                Value::Str("a".into())
            } else if i % 5 == 0 {
                Value::Null
            } else {
                Value::Str("b".into())
            };
            w.append(vec![
                Value::Str(format!("h{i}.com")),
                Value::Str(format!("https://h{i}.com/")),
                class,
                Value::Str("Ident".into()),
                Value::Str("text".into()),
            ])
            .unwrap();
        }
        w.finish().unwrap();
    }

    #[test]
    fn draw_is_seeded_excludes_judged_and_scores_with_later_files_winning() {
        let tmp = tempfile::TempDir::new().unwrap();
        let ds = tmp.path().join("classify");
        dataset(&ds);
        assert_eq!(classes_in(&ds).unwrap(), vec!["a", "b"]);

        let first = tmp.path().join("first.csv");
        let again = tmp.path().join("again.csv");
        assert_eq!(draw(&ds, 25, 2026, &HashSet::new(), &first).unwrap(), 50);
        draw(&ds, 25, 2026, &HashSet::new(), &again).unwrap();
        assert_eq!(
            std::fs::read(&first).unwrap(),
            std::fs::read(&again).unwrap()
        );

        let judged = judged_hosts(&[first.as_path()]).unwrap();
        let second = tmp.path().join("second.csv");
        assert_eq!(draw(&ds, 25, 2027, &judged, &second).unwrap(), 25 + 15);
        let hosts = judged_hosts(&[second.as_path()]).unwrap();
        assert!(hosts.is_disjoint(&judged));

        // Judge: first draw, class a 22 right, 3 wrong; class b only 20 right.
        let mut text = String::from("class,host,ident,text,correct\n");
        for i in 0..25 {
            text += &format!("a,x{i},i,t,{}\n", if i < 22 { "y" } else { "n" });
            text += &format!("b,y{i},i,t,{}\n", if i < 20 { "y" } else { "n" });
        }
        std::fs::write(&first, &text).unwrap();
        let classes = vec!["a".to_string(), "b".to_string()];
        let s = score(&classes, &[first.as_path()], 22, 25).unwrap();
        assert!(s[0].passed() && !s[1].passed());

        // Second draw for b, 15 items, 14 right: needs ceil(15 * 22 / 25) = 14.
        let mut text = String::from("class,host,ident,text,correct\n");
        for i in 0..15 {
            text += &format!("b,z{i},i,t,{}\n", if i < 14 { "y" } else { "n" });
        }
        std::fs::write(&second, &text).unwrap();
        let s = score(&classes, &[first.as_path(), second.as_path()], 22, 25).unwrap();
        assert_eq!(s[1].needed, 14);
        assert!(s.iter().all(ClassScore::passed));
    }
}
