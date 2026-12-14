//! Month-end snapshots of files in a git repository, for public data repositories whose history
//! is the data. Learned on the 2026-12 ScriptXeno studies, which took the state of a data repo
//! at the end of each month. Runs the system `git`, never a shell.

use std::fs;
use std::path::Path;
use std::process::Command;

fn git(dir: Option<&Path>, args: &[&str]) -> Result<String, String> {
    let mut c = Command::new("git");
    if let Some(d) = dir {
        c.arg("--git-dir").arg(d);
    }
    let out = c
        .args(args)
        .output()
        .map_err(|e| format!("could not run git: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "git {}: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn month(s: &str) -> Result<(i32, u32), String> {
    let bad = || format!("'{s}' is not a month (YYYY-MM)");
    let (y, m) = s.split_once('-').ok_or_else(bad)?;
    let (y, m): (i32, u32) = (y.parse().map_err(|_| bad())?, m.parse().map_err(|_| bad())?);
    if !(1..=12).contains(&m) || y < 1970 {
        return Err(bad());
    }
    Ok((y, m))
}

/// One month's snapshot.
#[derive(Debug, PartialEq, Eq)]
pub struct Snapshot {
    /// The month, YYYY-MM.
    pub month: String,
    /// The last commit before the next month began.
    pub commit: String,
    /// That commit's date (ISO 8601).
    pub date: String,
    /// The tar written for it.
    pub file: String,
    /// Whether this run wrote the tar (false when it was there already).
    pub new: bool,
}

/// Take a snapshot of `paths` at the end of every month from `from` to `to` (YYYY-MM) into
/// `out`: a bare clone at `out/repo.git`, one `out/<YYYY-MM>.tar` per month with a commit, and
/// `out/snapshots.csv`. Months already written are skipped.
pub fn snapshot_git(
    repo: &str,
    paths: &[String],
    from: &str,
    to: &str,
    branch: Option<&str>,
    out: &Path,
) -> Result<Vec<Snapshot>, String> {
    let (mut y, mut m) = month(from)?;
    let end = month(to)?;
    if (y, m) > end {
        return Err("--from must not be after --to".to_string());
    }
    fs::create_dir_all(out).map_err(|e| e.to_string())?;
    let bare = out.join("repo.git");
    if bare.exists() {
        git(
            Some(&bare),
            &["fetch", "--quiet", "origin", "+refs/heads/*:refs/heads/*"],
        )?;
    } else {
        git(
            None,
            &["clone", "--quiet", "--bare", repo, &bare.to_string_lossy()],
        )?;
    }
    let rev = branch.unwrap_or("HEAD");
    let mut snaps = Vec::new();
    while (y, m) <= end {
        let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
        let name = format!("{y:04}-{m:02}");
        let before = format!("--before={ny:04}-{nm:02}-01T00:00:00Z");
        let commit = git(Some(&bare), &["rev-list", "-1", &before, rev])?;
        if !commit.is_empty() {
            let date = git(Some(&bare), &["show", "-s", "--format=%cI", &commit])?;
            let file = out.join(format!("{name}.tar"));
            let new = !file.exists();
            if new {
                let tmp = out.join(format!("{name}.tar.part"));
                let mut args = vec![
                    "archive".to_string(),
                    format!("--output={}", tmp.display()),
                    commit.clone(),
                    "--".to_string(),
                ];
                args.extend(paths.iter().cloned());
                let args: Vec<&str> = args.iter().map(String::as_str).collect();
                git(Some(&bare), &args)?;
                fs::rename(&tmp, &file).map_err(|e| e.to_string())?;
            }
            snaps.push(Snapshot {
                month: name.clone(),
                commit,
                date,
                file: format!("{name}.tar"),
                new,
            });
        }
        (y, m) = (ny, nm);
    }
    let mut w = csv::Writer::from_path(out.join("snapshots.csv")).map_err(|e| e.to_string())?;
    w.write_record(["month", "commit", "commit_date", "file"])
        .map_err(|e| e.to_string())?;
    for s in &snaps {
        w.write_record([&s.month, &s.commit, &s.date, &s.file])
            .map_err(|e| e.to_string())?;
    }
    w.flush().map_err(|e| e.to_string())?;
    Ok(snaps)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(dir: &Path, args: &[&str], date: &str) {
        let ok = Command::new("git")
            .current_dir(dir)
            .args(args)
            .env("GIT_AUTHOR_DATE", date)
            .env("GIT_COMMITTER_DATE", date)
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@example.com")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@example.com")
            .status()
            .unwrap()
            .success();
        assert!(ok, "git {args:?}");
    }

    #[test]
    fn picks_month_end_commits_writes_tars_and_resumes() {
        if Command::new("git").arg("--version").output().is_err() {
            eprintln!("skipped: git is not on PATH");
            return;
        }
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        fs::create_dir(&src).unwrap();
        run(&src, &["init", "-q", "-b", "main"], "2026-01-01T00:00:00Z");
        for (day, text) in [
            ("2026-01-10", "a"),
            ("2026-01-20", "b"),
            ("2026-03-05", "c"),
        ] {
            fs::write(src.join("data.csv"), text).unwrap();
            fs::write(src.join("other.txt"), text).unwrap();
            run(&src, &["add", "."], &format!("{day}T12:00:00Z"));
            run(
                &src,
                &["commit", "-q", "-m", text],
                &format!("{day}T12:00:00Z"),
            );
        }
        let out = tmp.path().join("out");
        let repo = src.to_string_lossy().to_string();
        let paths = ["data.csv".to_string()];
        let snaps = snapshot_git(&repo, &paths, "2025-12", "2026-03", None, &out).unwrap();
        let months: Vec<&str> = snaps.iter().map(|s| s.month.as_str()).collect();
        // December has no commit yet; February keeps January's last commit.
        assert_eq!(months, ["2026-01", "2026-02", "2026-03"]);
        assert_eq!(snaps[0].commit, snaps[1].commit);
        assert_ne!(snaps[1].commit, snaps[2].commit);
        assert!(snaps.iter().all(|s| s.new && out.join(&s.file).is_file()));
        let csv = fs::read_to_string(out.join("snapshots.csv")).unwrap();
        assert_eq!(csv.lines().count(), 4);

        let again = snapshot_git(&repo, &paths, "2025-12", "2026-03", None, &out).unwrap();
        assert!(again.iter().all(|s| !s.new));
    }
}
