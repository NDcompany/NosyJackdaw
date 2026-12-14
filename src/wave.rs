//! Recurring waves: a scheduled job keeps its frame frozen (`<data>/<job>/frame`, built once) and
//! writes each run's stages to a dated snapshot, `<data>/<job>/waves/<YYYY-MM-DD>/<stage>`, so a
//! monthly tracker appends a new wave and never rewrites an old one. Manual jobs keep
//! `<data>/<job>/<stage>`.

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::job::{Job, ScheduleEvery};

/// Environment variable that pins the wave date (YYYY-MM-DD), e.g. to resume yesterday's wave.
pub const WAVE_ENV: &str = "NOSYJACKDAW_WAVE";

/// UTC calendar date of a Unix timestamp, as YYYY-MM-DD.
pub fn utc_date(secs: u64) -> String {
    // Howard Hinnant's civil_from_days.
    let z = (secs / 86_400) as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

/// UTC date and time of a Unix timestamp, as `YYYY-MM-DD HH:MM:SS UTC`.
pub fn utc_datetime(secs: u64) -> String {
    let date = utc_date(secs);
    let day_secs = secs % 86_400;
    let h = day_secs / 3_600;
    let m = (day_secs % 3_600) / 60;
    let s = day_secs % 60;
    format!("{date} {h:02}:{m:02}:{s:02} UTC")
}

/// The wave this run writes to: `None` for a manual job, else `NOSYJACKDAW_WAVE` or today (UTC).
pub fn current_wave(job: &Job) -> Option<String> {
    if job.schedule.every == ScheduleEvery::Manual {
        return None;
    }
    let pinned = std::env::var(WAVE_ENV).ok().filter(|w| is_wave(w));
    Some(pinned.unwrap_or_else(|| {
        utc_date(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
        )
    }))
}

/// Output directory of a non-frame stage for this run.
pub fn stage_dir(data_dir: &Path, job: &Job, stage: &str) -> PathBuf {
    stage_dir_for(data_dir, &job.id, current_wave(job).as_deref(), stage)
}

/// Output directory of `stage` for `job_id` in `wave` (or the unwaved layout).
pub fn stage_dir_for(data_dir: &Path, job_id: &str, wave: Option<&str>, stage: &str) -> PathBuf {
    match wave {
        Some(w) => data_dir.join(job_id).join("waves").join(w).join(stage),
        None => data_dir.join(job_id).join(stage),
    }
}

/// Resolve a dataset directory for reading: if `wave` is unset, `stage` is not `frame`, and
/// `<data>/<job>/<stage>` is missing, pick the newest complete wave under `<data>/<job>/waves/`.
pub fn resolve_stage_dir(
    data_dir: &Path,
    job_id: &str,
    wave: Option<&str>,
    stage: &str,
) -> PathBuf {
    let direct = stage_dir_for(data_dir, job_id, wave, stage);
    if wave.is_some() || stage == "frame" || direct.exists() {
        return direct;
    }

    let waves_dir = data_dir.join(job_id).join("waves");
    let Ok(entries) = std::fs::read_dir(&waves_dir) else {
        return direct;
    };

    let newest = entries
        .filter_map(Result::ok)
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            if is_wave(&name) && entry.path().join(stage).join("DONE").is_file() {
                Some(name)
            } else {
                None
            }
        })
        .max();

    match newest {
        Some(w) => waves_dir.join(w).join(stage),
        None => direct,
    }
}

/// Whether `s` looks like a wave name (YYYY-MM-DD).
pub fn is_wave(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b.iter()
            .enumerate()
            .all(|(i, c)| i == 4 || i == 7 || c.is_ascii_digit())
}

/// Free space in GB on the filesystem holding `path`, where the platform can tell.
#[cfg(unix)]
pub fn free_disk_gb(path: &Path) -> Option<f64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let c = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut st) } != 0 {
        return None;
    }
    Some(st.f_bavail as f64 * st.f_frsize as f64 / 1e9)
}

/// Free space in GB on the filesystem holding `path`, where the platform can tell.
#[cfg(not(unix))]
pub fn free_disk_gb(_path: &Path) -> Option<f64> {
    None // ponytail: the floor is a ThinkPad (Linux) guard; add GetDiskFreeSpaceExW if Windows runs studies
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn utc_dates() {
        assert_eq!(utc_date(0), "1970-01-01");
        assert_eq!(utc_date(951_782_400), "2000-02-29");
        assert_eq!(utc_date(1_798_761_600), "2027-01-01");
        assert_eq!(utc_date(1_798_761_599), "2026-12-31");
        assert_eq!(utc_datetime(1_797_264_375), "2026-12-14 16:06:15 UTC");
        assert_eq!(utc_datetime(0), "1970-01-01 00:00:00 UTC");
    }

    #[test]
    fn resolve_stage_dir_picks_newest_complete_wave() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        let w1 = stage_dir_for(data, "j", Some("2026-12-01"), "dns");
        let w2 = stage_dir_for(data, "j", Some("2026-12-08"), "dns");
        std::fs::create_dir_all(&w1).unwrap();
        std::fs::create_dir_all(&w2).unwrap();
        std::fs::write(w1.join("DONE"), "{}").unwrap();
        std::fs::write(w2.join("DONE"), "{}").unwrap();

        assert_eq!(resolve_stage_dir(data, "j", None, "dns"), w2);

        // Incomplete newer wave falls back to older complete wave.
        std::fs::remove_file(w2.join("DONE")).unwrap();
        assert_eq!(resolve_stage_dir(data, "j", None, "dns"), w1);

        // Frame always resolves to <data>/<job>/frame.
        assert_eq!(
            resolve_stage_dir(data, "j", None, "frame"),
            data.join("j").join("frame")
        );
    }

    #[test]
    fn wave_layout_and_names() {
        let d = Path::new("data");
        assert_eq!(stage_dir_for(d, "j", None, "dns"), d.join("j").join("dns"));
        assert_eq!(
            stage_dir_for(d, "j", Some("2027-01-02"), "dns"),
            d.join("j").join("waves").join("2027-01-02").join("dns")
        );
        assert!(is_wave("2027-01-02"));
        assert!(!is_wave("2027-1-02") && !is_wave("../../etc/x"));
    }

    #[cfg(unix)]
    #[test]
    fn free_disk_reads_something() {
        assert!(free_disk_gb(Path::new(".")).is_some_and(|g| g > 0.0));
    }
}
