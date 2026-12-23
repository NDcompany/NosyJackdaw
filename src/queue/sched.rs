//! Deterministic job scheduler with resource and thermal limits.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::analyze::study::is_kebab_id;
use crate::job::{Job, ResourceClass, ScheduleEvery};
use crate::queue::thermal::Thermal;
use crate::queue::{QueueError, RunId, Runner};

const SECS_PER_DAY: u64 = 86_400;
const STATE_FILE_NAME: &str = "queue-state.json";
const RUNNING_FILE_NAME: &str = "running.json";
const CONTROLS_FILE_NAME: &str = "controls.txt";

/// Machine-safety limits enforced by [`Scheduler`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Limits {
    /// Maximum temperature in C at or below which new jobs may start.
    pub start_below_c: f64,
    /// Temperature in C above which running heavy jobs are paused.
    pub pause_above_c: f64,
    /// Temperature in C below which paused heavy jobs are resumed.
    pub resume_below_c: f64,
    /// Maximum number of concurrent light jobs.
    pub max_light: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            start_below_c: 85.0,
            pause_above_c: 90.0,
            resume_below_c: 80.0,
            max_light: 2,
        }
    }
}

/// Persistent execution timestamps and outcome for a single job.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobState {
    /// Unix timestamp in seconds when the job was last started.
    pub last_started: Option<u64>,
    /// Unix timestamp in seconds when the job last finished.
    pub last_finished: Option<u64>,
    /// Whether the most recent finished run succeeded.
    pub last_ok: Option<bool>,
    /// Set when the last run stopped at a human gate (exit code 3); cleared by the next normal finish.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting: Option<String>,
}

/// Exit code a job run uses to say it is waiting on a human (a gate file is missing).
pub const EXIT_WAITING: i32 = 3;
/// A job waiting on a human is retried this often, so it resumes soon after the sign-off.
const WAITING_RETRY_SECS: u64 = 3600;

/// Events emitted by [`Scheduler::tick`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// A job was started.
    Started(String),
    /// A running job finished.
    Finished {
        /// Identifier of the finished job.
        id: String,
        /// Whether the job exited with success.
        ok: bool,
    },
    /// A running heavy job was paused due to temperature.
    Paused(String),
    /// A paused heavy job was resumed after cooling down.
    Resumed(String),
    /// A job stopped at a human gate; its slot is free for other jobs meanwhile.
    Waiting {
        /// Identifier of the waiting job.
        id: String,
    },
    /// A due job was not started because a scheduling rule blocked it.
    Skipped {
        /// Identifier of the skipped job.
        id: String,
        /// Human-readable reason naming the rule that blocked it.
        reason: String,
    },
}

impl fmt::Display for Event {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Event::Started(id) => write!(f, "started: {id}"),
            Event::Finished { id, ok } => write!(f, "finished: {id} (ok={ok})"),
            Event::Paused(id) => write!(f, "paused: {id}"),
            Event::Resumed(id) => write!(f, "resumed: {id}"),
            Event::Skipped { id, reason } => write!(f, "skipped: {id} ({reason})"),
            Event::Waiting { id } => write!(f, "WAITING ON A HUMAN: {id} (gate file missing)"),
        }
    }
}

/// Snapshot of a currently running job persisted in `running.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunningInfo {
    /// Job identifier.
    pub id: String,
    /// Unix timestamp in seconds when this run started.
    pub started_at: u64,
    /// Whether the job is currently paused.
    pub paused: bool,
    /// Whether the job was paused manually rather than by thermal limits.
    pub manual_paused: bool,
    /// Resource class of the job.
    pub class: ResourceClass,
}

#[derive(Debug)]
struct RunningJob {
    id: String,
    run_id: RunId,
    started_at: u64,
    resource_class: ResourceClass,
    uses_common_crawl: bool,
    paused: bool,
    manual_paused: bool,
    _heavy_lock: Option<fs::File>,
}

/// Schedules validated jobs while enforcing concurrency and thermal limits.
pub struct Scheduler<T: Thermal, R: Runner> {
    thermal: T,
    runner: R,
    limits: Limits,
    jobs: Vec<(PathBuf, Job)>,
    running: Vec<RunningJob>,
    state: BTreeMap<String, JobState>,
    requests: HashSet<String>,
    last_now: Option<u64>,
    heavy_lock: Option<PathBuf>,
}

impl<T: Thermal, R: Runner> Scheduler<T, R> {
    /// Build a scheduler from `jobs`, rejecting any that fail `Job::validate`.
    pub fn new(
        thermal: T,
        runner: R,
        limits: Limits,
        mut jobs: Vec<(PathBuf, Job)>,
    ) -> Result<Self, QueueError> {
        let mut invalid = Vec::new();
        for (path, job) in &jobs {
            let errs = job.validate();
            if !errs.is_empty() {
                invalid.push(format!("{}: {}", path.display(), errs.join(", ")));
            }
        }
        if !invalid.is_empty() {
            return Err(QueueError::InvalidJobs(invalid));
        }

        // Heavy jobs first, then by job id for deterministic ordering.
        jobs.sort_by(|(_, a), (_, b)| {
            class_rank(a.resource_class)
                .cmp(&class_rank(b.resource_class))
                .then_with(|| a.id.cmp(&b.id))
        });

        Ok(Self {
            thermal,
            runner,
            limits,
            jobs,
            running: Vec::new(),
            state: BTreeMap::new(),
            requests: HashSet::new(),
            last_now: None,
            heavy_lock: None,
        })
    }

    /// Configure an optional exclusive lock file held while a heavy job runs (2026-12 studies).
    pub fn with_heavy_lock(mut self, path: Option<PathBuf>) -> Self {
        self.heavy_lock = path;
        self
    }

    /// Request a job by ID to run as soon as scheduling rules allow.
    pub fn request(&mut self, id: &str) {
        self.requests.insert(id.to_string());
    }

    /// Return the current in-memory per-job state map.
    pub fn state(&self) -> &BTreeMap<String, JobState> {
        &self.state
    }

    /// Return a reference to the runner.
    pub fn runner(&self) -> &R {
        &self.runner
    }

    /// Load persisted job state from `<state_dir>/queue-state.json` if present.
    pub fn load_state(&mut self, state_dir: &Path) -> Result<(), QueueError> {
        self.state = load_state_file(state_dir)?;
        Ok(())
    }

    /// Save job state and running jobs atomically to `<state_dir>/queue-state.json` and `running.json`.
    pub fn save_state(&self, state_dir: &Path) -> Result<(), QueueError> {
        fs::create_dir_all(state_dir)?;
        let target = state_dir.join(STATE_FILE_NAME);
        let tmp = state_dir.join("queue-state.json.tmp");
        let json = serde_json::to_string_pretty(&self.state)?;
        fs::write(&tmp, json)?;
        fs::rename(&tmp, &target)?;

        let running: Vec<RunningInfo> = self
            .running
            .iter()
            .map(|r| RunningInfo {
                id: r.id.clone(),
                started_at: r.started_at,
                paused: r.paused,
                manual_paused: r.manual_paused,
                class: r.resource_class,
            })
            .collect();
        let running_target = state_dir.join(RUNNING_FILE_NAME);
        let running_tmp = state_dir.join("running.json.tmp");
        let running_json = serde_json::to_string_pretty(&running)?;
        fs::write(&running_tmp, running_json)?;
        fs::rename(&running_tmp, &running_target)?;
        Ok(())
    }

    /// Manually pause a running job by ID; thermal resume will not unpause it.
    pub fn manual_pause(&mut self, id: &str) -> Event {
        let Some(rj) = self.running.iter_mut().find(|r| r.id == id) else {
            return Event::Skipped {
                id: id.to_string(),
                reason: "not running".to_string(),
            };
        };
        if !rj.paused {
            if let Err(err) = self.runner.pause(rj.run_id) {
                return Event::Skipped {
                    id: rj.id.clone(),
                    reason: format!("failed to pause: {err}"),
                };
            }
            rj.paused = true;
        }
        rj.manual_paused = true;
        Event::Paused(rj.id.clone())
    }

    /// Manually resume a paused job by ID unless a heavy job is above `pause_above_c`.
    pub fn manual_resume(&mut self, id: &str) -> Event {
        let Some(rj) = self.running.iter_mut().find(|r| r.id == id) else {
            return Event::Skipped {
                id: id.to_string(),
                reason: "not running".to_string(),
            };
        };
        rj.manual_paused = false;
        if rj.resource_class == ResourceClass::Heavy {
            if let Some(t) = self.thermal.max_temp_c() {
                if t > self.limits.pause_above_c {
                    return Event::Skipped {
                        id: rj.id.clone(),
                        reason: format!("too hot ({t:.1} C)"),
                    };
                }
            }
        }
        if !rj.paused {
            return Event::Skipped {
                id: rj.id.clone(),
                reason: "not paused".to_string(),
            };
        }
        if let Err(err) = self.runner.resume(rj.run_id) {
            return Event::Skipped {
                id: rj.id.clone(),
                reason: format!("failed to resume: {err}"),
            };
        }
        rj.paused = false;
        Event::Resumed(rj.id.clone())
    }

    /// Stop a running job by ID and record `last_ok = Some(false)`.
    pub fn stop(&mut self, id: &str) -> Event {
        let Some(idx) = self.running.iter().position(|r| r.id == id) else {
            return Event::Skipped {
                id: id.to_string(),
                reason: "not running".to_string(),
            };
        };
        let run_id = self.running[idx].run_id;
        if let Err(err) = self.runner.stop(run_id) {
            return Event::Skipped {
                id: id.to_string(),
                reason: format!("failed to stop: {err}"),
            };
        }
        let rj = self.running.remove(idx);
        let entry = self.state.entry(rj.id.clone()).or_default();
        if let Some(now) = self.last_now {
            entry.last_finished = Some(now);
        }
        entry.last_ok = Some(false);
        Event::Finished {
            id: rj.id,
            ok: false,
        }
    }

    /// Advance the scheduler by one tick at `now` (Unix seconds) and return emitted events.
    pub fn tick(&mut self, now: u64) -> Vec<Event> {
        self.last_now = Some(now);
        let mut events = Vec::new();

        // 1. Poll running jobs first so finished ones stop counting toward limits in this tick.
        let mut finished_indices = Vec::new();
        for (idx, rj) in self.running.iter().enumerate() {
            if let Some(ok) = self.runner.is_finished(rj.run_id) {
                let waiting = !ok && self.runner.exit_code(rj.run_id) == Some(EXIT_WAITING);
                finished_indices.push((idx, ok, waiting));
            }
        }
        for (idx, ok, waiting) in finished_indices.into_iter().rev() {
            let rj = self.running.remove(idx);
            let entry = self.state.entry(rj.id.clone()).or_default();
            entry.last_finished = Some(now);
            if waiting {
                entry.waiting = Some("gate file missing".to_string());
                events.push(Event::Waiting { id: rj.id });
            } else {
                entry.waiting = None;
                entry.last_ok = Some(ok);
                events.push(Event::Finished { id: rj.id, ok });
            }
        }

        // 2. Enforce thermal pause and resume hysteresis on running heavy jobs.
        let temp = self.thermal.max_temp_c();
        if let Some(t) = temp {
            if t > self.limits.pause_above_c {
                for rj in &mut self.running {
                    if rj.resource_class == ResourceClass::Heavy
                        && !rj.paused
                        && self.runner.pause(rj.run_id).is_ok()
                    {
                        rj.paused = true;
                        events.push(Event::Paused(rj.id.clone()));
                    }
                }
            } else if t < self.limits.resume_below_c {
                for rj in &mut self.running {
                    if rj.resource_class == ResourceClass::Heavy
                        && rj.paused
                        && !rj.manual_paused
                        && self.runner.resume(rj.run_id).is_ok()
                    {
                        rj.paused = false;
                        events.push(Event::Resumed(rj.id.clone()));
                    }
                }
            }
        }

        // 3. Evaluate due jobs in deterministic order and start or skip them.
        for idx in 0..self.jobs.len() {
            let (path, job) = &self.jobs[idx];
            if self.running.iter().any(|r| r.id == job.id) {
                continue;
            }
            if !self.is_due(job, now) {
                continue;
            }

            if let Some(reason) = self.blocking_reason(job, temp) {
                events.push(Event::Skipped {
                    id: job.id.clone(),
                    reason,
                });
                continue;
            }

            let heavy_lock_guard = if job.resource_class == ResourceClass::Heavy {
                if let Some(lock_path) = &self.heavy_lock {
                    match try_acquire_heavy_lock(lock_path) {
                        Ok(HeavyLockResult::Acquired(file)) => file,
                        Ok(HeavyLockResult::Held) => {
                            events.push(Event::Skipped {
                                id: job.id.clone(),
                                reason: format!(
                                    "held: another crawl holds {}",
                                    lock_path.display()
                                ),
                            });
                            continue;
                        }
                        Err(err) => {
                            events.push(Event::Skipped {
                                id: job.id.clone(),
                                reason: format!("heavy lock error: {err}"),
                            });
                            continue;
                        }
                    }
                } else {
                    None
                }
            } else {
                None
            };

            match self.runner.start(job, path) {
                Ok(run_id) => {
                    self.running.push(RunningJob {
                        id: job.id.clone(),
                        run_id,
                        started_at: now,
                        resource_class: job.resource_class,
                        uses_common_crawl: job.uses_common_crawl,
                        paused: false,
                        manual_paused: false,
                        _heavy_lock: heavy_lock_guard,
                    });
                    self.requests.remove(&job.id);
                    let entry = self.state.entry(job.id.clone()).or_default();
                    entry.last_started = Some(now);
                    events.push(Event::Started(job.id.clone()));
                }
                Err(err) => {
                    events.push(Event::Skipped {
                        id: job.id.clone(),
                        reason: format!("failed to start: {err}"),
                    });
                }
            }
        }

        events
    }

    fn is_due(&self, job: &Job, now: u64) -> bool {
        if let Some(start) = job.schedule.start.as_deref() {
            if let Some(start_ts) = parse_date_utc_midnight(start) {
                if now < start_ts {
                    return false;
                }
            }
        }

        if self.requests.contains(&job.id) {
            return true;
        }

        if let Some(state) = self.state.get(&job.id) {
            if state.waiting.is_some() {
                return match state.last_started {
                    Some(last_started) => now.saturating_sub(last_started) >= WAITING_RETRY_SECS,
                    None => true,
                };
            }
        }

        let interval_days = match job.schedule.every {
            ScheduleEvery::Manual => return false,
            ScheduleEvery::Daily => 1,
            ScheduleEvery::Weekly => 7,
            ScheduleEvery::Monthly => 30,
            ScheduleEvery::Quarterly => 91,
        };

        let Some(last_started) = self.state.get(&job.id).and_then(|s| s.last_started) else {
            return true;
        };

        now.saturating_sub(last_started) >= interval_days * SECS_PER_DAY
    }

    fn blocking_reason(&self, job: &Job, temp: Option<f64>) -> Option<String> {
        if let Some(t) = temp {
            if t > self.limits.start_below_c {
                return Some(format!("too hot ({t:.1} C)"));
            }
        }

        if job.resource_class == ResourceClass::Heavy
            && self
                .running
                .iter()
                .any(|r| r.resource_class == ResourceClass::Heavy)
        {
            return Some("another heavy job is running".to_string());
        }

        if job.uses_common_crawl && self.running.iter().any(|r| r.uses_common_crawl) {
            return Some("another Common Crawl reader is running".to_string());
        }

        if job.resource_class == ResourceClass::Light {
            let light_count = self
                .running
                .iter()
                .filter(|r| r.resource_class == ResourceClass::Light)
                .count();
            if light_count >= self.limits.max_light {
                return Some("light job limit reached".to_string());
            }
        }

        None
    }
}

/// Read `<state_dir>/queue-state.json`, returning an empty map if the file does not exist.
pub fn load_state_file(state_dir: &Path) -> Result<BTreeMap<String, JobState>, QueueError> {
    let path = state_dir.join(STATE_FILE_NAME);
    if !path.exists() {
        return Ok(BTreeMap::new());
    }
    let raw = fs::read_to_string(path)?;
    Ok(serde_json::from_str(&raw)?)
}

/// Read `<state_dir>/running.json`, returning an empty vector if the file does not exist.
pub fn read_running(state_dir: &Path) -> Result<Vec<RunningInfo>, QueueError> {
    let path = state_dir.join(RUNNING_FILE_NAME);
    if !path.exists() {
        return Ok(Vec::new());
    }
    let raw = fs::read_to_string(path)?;
    Ok(serde_json::from_str(&raw)?)
}

/// Read, apply, and remove `<state_dir>/controls.txt`, returning emitted events.
pub fn apply_controls<T: Thermal, R: Runner>(
    scheduler: &mut Scheduler<T, R>,
    state_dir: &Path,
) -> Vec<Event> {
    let ctrl_path = state_dir.join(CONTROLS_FILE_NAME);
    let Ok(content) = fs::read_to_string(&ctrl_path) else {
        return Vec::new();
    };
    let mut events = Vec::new();
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let (Some(verb), Some(id), None) = (parts.next(), parts.next(), parts.next()) else {
            eprintln!("warning: ignoring malformed control line: {trimmed}");
            continue;
        };
        if !is_kebab_id(id) {
            eprintln!("warning: ignoring invalid control id '{id}'");
            continue;
        }
        match verb {
            "pause" => events.push(scheduler.manual_pause(id)),
            "resume" => events.push(scheduler.manual_resume(id)),
            "stop" => events.push(scheduler.stop(id)),
            _ => eprintln!("warning: ignoring unknown control command: {trimmed}"),
        }
    }
    if let Err(err) = fs::remove_file(&ctrl_path) {
        eprintln!("warning: failed to remove {}: {err}", ctrl_path.display());
    }
    events
}

#[cfg_attr(not(unix), allow(dead_code))]
enum HeavyLockResult {
    Acquired(Option<fs::File>),
    Held,
}

#[cfg(unix)]
fn try_acquire_heavy_lock(path: &Path) -> std::io::Result<HeavyLockResult> {
    use std::os::unix::io::AsRawFd;
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
    // Safety: `file` owns a valid open file descriptor for the duration of this call.
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc == 0 {
        Ok(HeavyLockResult::Acquired(Some(file)))
    } else {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EWOULDBLOCK) || err.raw_os_error() == Some(libc::EAGAIN)
        {
            Ok(HeavyLockResult::Held)
        } else {
            Err(err)
        }
    }
}

#[cfg(not(unix))]
fn try_acquire_heavy_lock(_path: &Path) -> std::io::Result<HeavyLockResult> {
    Ok(HeavyLockResult::Acquired(None))
}

fn class_rank(class: ResourceClass) -> u8 {
    match class {
        ResourceClass::Heavy => 0,
        ResourceClass::Light => 1,
    }
}

/// Convert a proleptic Gregorian calendar date to days since 1970-01-01.
pub(crate) fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn parse_date_utc_midnight(date: &str) -> Option<u64> {
    let mut parts = date.split('-');
    let y: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next()?.parse().ok()?;
    let d: i64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    let days = days_from_civil(y, m, d);
    u64::try_from(days.saturating_mul(SECS_PER_DAY as i64)).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::{Frame, FrameSource, Output, OutputFormat, Schedule, Stage};
    use std::cell::Cell;
    use std::collections::HashMap;
    use tempfile::TempDir;

    struct FakeThermal {
        temp: Cell<Option<f64>>,
    }

    impl FakeThermal {
        fn new(temp: Option<f64>) -> Self {
            Self {
                temp: Cell::new(temp),
            }
        }

        fn set(&self, temp: Option<f64>) {
            self.temp.set(temp);
        }
    }

    impl Thermal for FakeThermal {
        fn max_temp_c(&self) -> Option<f64> {
            self.temp.get()
        }
    }

    #[derive(Default)]
    struct FakeRunner {
        next_id: RunId,
        started: Vec<String>,
        finished: HashMap<RunId, bool>,
        codes: HashMap<RunId, i32>,
        paused: Vec<RunId>,
        resumed: Vec<RunId>,
        stopped: Vec<RunId>,
    }

    impl FakeRunner {
        fn finish(&mut self, run_id: RunId, ok: bool) {
            self.finished.insert(run_id, ok);
        }
    }

    impl Runner for FakeRunner {
        fn start(&mut self, job: &Job, _job_path: &Path) -> Result<RunId, QueueError> {
            self.next_id += 1;
            self.started.push(job.id.clone());
            Ok(self.next_id)
        }

        fn is_finished(&mut self, id: RunId) -> Option<bool> {
            self.finished.remove(&id)
        }

        fn exit_code(&self, id: RunId) -> Option<i32> {
            self.codes.get(&id).copied()
        }

        fn pause(&mut self, id: RunId) -> Result<(), QueueError> {
            self.paused.push(id);
            Ok(())
        }

        fn resume(&mut self, id: RunId) -> Result<(), QueueError> {
            self.resumed.push(id);
            Ok(())
        }

        fn stop(&mut self, id: RunId) -> Result<(), QueueError> {
            self.stopped.push(id);
            Ok(())
        }
    }

    fn make_job(
        id: &str,
        class: ResourceClass,
        uses_cc: bool,
        every: ScheduleEvery,
        start: Option<&str>,
    ) -> (PathBuf, Job) {
        let job = Job {
            id: id.to_string(),
            owner: "tester".to_string(),
            question: "test question".to_string(),
            resource_class: class,
            uses_common_crawl: uses_cc,
            retention_days: 30,
            stages: vec![Stage::Frame],
            checks: vec!["ok".to_string()],
            frame: Frame {
                source: FrameSource::File,
                path: Some("domains.txt".to_string()),
                job: None,
                rules: None,
                areas: None,
                select: None,
                endpoints: None,
                min_interval_secs: None,
                max_split_depth: None,
                label_column: None,
                url: None,
                range: None,
                per_page: None,
                max_page: None,
                items: None,
                url_field: None,
                label_field: None,
                limit: None,
            },
            schedule: Schedule {
                every,
                start: start.map(str::to_string),
            },
            output: Output {
                dir: "out".to_string(),
                formats: vec![OutputFormat::Parquet],
            },
            gate: None,
        };
        (PathBuf::from(format!("{id}.toml")), job)
    }

    #[test]
    fn invalid_jobs_are_rejected() {
        let (_, mut bad) = make_job(
            "Bad_Id",
            ResourceClass::Light,
            false,
            ScheduleEvery::Daily,
            None,
        );
        bad.owner = "   ".to_string();
        let err = Scheduler::new(
            FakeThermal::new(None),
            FakeRunner::default(),
            Limits::default(),
            vec![(PathBuf::from("bad.toml"), bad)],
        )
        .err()
        .unwrap();
        assert!(err.to_string().contains("bad.toml"));
    }

    #[test]
    fn rule_only_one_heavy_and_deterministic_order() {
        let jobs = vec![
            make_job(
                "light-a",
                ResourceClass::Light,
                false,
                ScheduleEvery::Daily,
                None,
            ),
            make_job(
                "heavy-b",
                ResourceClass::Heavy,
                false,
                ScheduleEvery::Weekly,
                None,
            ),
            make_job(
                "heavy-a",
                ResourceClass::Heavy,
                false,
                ScheduleEvery::Weekly,
                None,
            ),
        ];
        let mut sched = Scheduler::new(
            FakeThermal::new(Some(60.0)),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap();

        let events = sched.tick(1_000_000);
        assert_eq!(
            events,
            vec![
                Event::Started("heavy-a".to_string()),
                Event::Skipped {
                    id: "heavy-b".to_string(),
                    reason: "another heavy job is running".to_string(),
                },
                Event::Started("light-a".to_string()),
            ]
        );
        assert_eq!(sched.runner().started, vec!["heavy-a", "light-a"]);
    }

    #[test]
    fn rule_common_crawl_across_heavy_and_light() {
        let jobs = vec![
            make_job(
                "heavy-cc",
                ResourceClass::Heavy,
                true,
                ScheduleEvery::Weekly,
                None,
            ),
            make_job(
                "light-cc",
                ResourceClass::Light,
                true,
                ScheduleEvery::Daily,
                None,
            ),
        ];
        let mut sched = Scheduler::new(
            FakeThermal::new(Some(60.0)),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap();

        let events = sched.tick(1_000_000);
        assert_eq!(
            events,
            vec![
                Event::Started("heavy-cc".to_string()),
                Event::Skipped {
                    id: "light-cc".to_string(),
                    reason: "another Common Crawl reader is running".to_string(),
                },
            ]
        );
    }

    #[test]
    fn rule_light_limit_two_with_three_due() {
        let jobs = vec![
            make_job(
                "light-1",
                ResourceClass::Light,
                false,
                ScheduleEvery::Daily,
                None,
            ),
            make_job(
                "light-2",
                ResourceClass::Light,
                false,
                ScheduleEvery::Daily,
                None,
            ),
            make_job(
                "light-3",
                ResourceClass::Light,
                false,
                ScheduleEvery::Daily,
                None,
            ),
        ];
        let mut sched = Scheduler::new(
            FakeThermal::new(Some(60.0)),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap();

        let events = sched.tick(1_000_000);
        assert_eq!(
            events,
            vec![
                Event::Started("light-1".to_string()),
                Event::Started("light-2".to_string()),
                Event::Skipped {
                    id: "light-3".to_string(),
                    reason: "light job limit reached".to_string(),
                },
            ]
        );
    }

    #[test]
    fn thermal_start_threshold_and_unknown_allows() {
        let jobs = vec![make_job(
            "light-1",
            ResourceClass::Light,
            false,
            ScheduleEvery::Daily,
            None,
        )];
        let mut sched = Scheduler::new(
            FakeThermal::new(Some(85.1)),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap();

        let events = sched.tick(1_000_000);
        assert_eq!(
            events,
            vec![Event::Skipped {
                id: "light-1".to_string(),
                reason: "too hot (85.1 C)".to_string(),
            }]
        );

        sched.thermal.set(Some(85.0));
        assert_eq!(
            sched.tick(1_000_010),
            vec![Event::Started("light-1".to_string())]
        );

        let jobs2 = vec![make_job(
            "light-2",
            ResourceClass::Light,
            false,
            ScheduleEvery::Daily,
            None,
        )];
        let mut sched_unknown = Scheduler::new(
            FakeThermal::new(None),
            FakeRunner::default(),
            Limits::default(),
            jobs2,
        )
        .unwrap();
        assert_eq!(
            sched_unknown.tick(1_000_000),
            vec![Event::Started("light-2".to_string())]
        );
    }

    #[test]
    fn thermal_pause_hysteresis_and_resume_heavy_only() {
        let jobs = vec![
            make_job(
                "heavy-1",
                ResourceClass::Heavy,
                false,
                ScheduleEvery::Weekly,
                None,
            ),
            make_job(
                "light-1",
                ResourceClass::Light,
                false,
                ScheduleEvery::Daily,
                None,
            ),
        ];
        let mut sched = Scheduler::new(
            FakeThermal::new(Some(70.0)),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap();

        sched.tick(100);
        // Above 90.0: pause heavy only, once.
        sched.thermal.set(Some(90.1));
        assert_eq!(sched.tick(110), vec![Event::Paused("heavy-1".to_string())]);
        assert_eq!(sched.runner().paused, vec![1]);

        // Second tick above 90 does not pause twice.
        assert!(sched.tick(120).is_empty());
        assert_eq!(sched.runner().paused, vec![1]);

        // At 85.0 (between 80 and 90): stays paused.
        sched.thermal.set(Some(85.0));
        assert!(sched.tick(130).is_empty());
        assert!(sched.runner().resumed.is_empty());

        // Below 80.0: resumed.
        sched.thermal.set(Some(79.9));
        assert_eq!(sched.tick(140), vec![Event::Resumed("heavy-1".to_string())]);
        assert_eq!(sched.runner().resumed, vec![1]);
    }

    #[test]
    fn finished_job_frees_slot_in_same_tick() {
        let jobs = vec![
            make_job(
                "heavy-a",
                ResourceClass::Heavy,
                false,
                ScheduleEvery::Weekly,
                None,
            ),
            make_job(
                "heavy-b",
                ResourceClass::Heavy,
                false,
                ScheduleEvery::Weekly,
                None,
            ),
        ];
        let mut sched = Scheduler::new(
            FakeThermal::new(Some(60.0)),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap();

        let e1 = sched.tick(100);
        assert_eq!(e1[0], Event::Started("heavy-a".to_string()));

        sched.runner.finish(1, true);
        let e2 = sched.tick(200);
        assert_eq!(
            e2,
            vec![
                Event::Finished {
                    id: "heavy-a".to_string(),
                    ok: true,
                },
                Event::Started("heavy-b".to_string()),
            ]
        );
    }

    #[test]
    fn due_boundaries_start_date_and_manual_request() {
        // 2026-01-02 00:00:00 UTC
        let jan2 = parse_date_utc_midnight("2026-01-02").unwrap();
        let jan1 = parse_date_utc_midnight("2026-01-01").unwrap();
        assert_eq!(jan2 - jan1, SECS_PER_DAY);

        for (every, days) in [
            (ScheduleEvery::Daily, 1),
            (ScheduleEvery::Weekly, 7),
            (ScheduleEvery::Monthly, 30),
            (ScheduleEvery::Quarterly, 91),
        ] {
            let jobs = vec![make_job(
                "j1",
                ResourceClass::Light,
                false,
                every,
                Some("2026-01-02"),
            )];
            let mut sched = Scheduler::new(
                FakeThermal::new(None),
                FakeRunner::default(),
                Limits::default(),
                jobs,
            )
            .unwrap();

            // Before start date: not due.
            assert!(sched.tick(jan2 - 1).is_empty());
            // At start date: due.
            assert_eq!(sched.tick(jan2), vec![Event::Started("j1".to_string())]);
            sched.runner.finish(1, true);
            sched.tick(jan2 + 10);

            // 1 second before boundary: not due.
            let boundary = jan2 + days * SECS_PER_DAY;
            assert!(sched.tick(boundary - 1).is_empty());
            // At boundary: due.
            assert_eq!(sched.tick(boundary), vec![Event::Started("j1".to_string())]);
        }

        // Manual job: only due after request.
        let manual_jobs = vec![make_job(
            "m1",
            ResourceClass::Light,
            false,
            ScheduleEvery::Manual,
            None,
        )];
        let mut sched = Scheduler::new(
            FakeThermal::new(None),
            FakeRunner::default(),
            Limits::default(),
            manual_jobs,
        )
        .unwrap();
        assert!(sched.tick(jan2).is_empty());
        sched.request("m1");
        assert_eq!(sched.tick(jan2 + 1), vec![Event::Started("m1".to_string())]);
        sched.runner.finish(1, true);
        assert_eq!(
            sched.tick(jan2 + 2),
            vec![Event::Finished {
                id: "m1".to_string(),
                ok: true
            }]
        );
        // Does not re-run without another request.
        assert!(sched.tick(jan2 + 100 * SECS_PER_DAY).is_empty());
    }

    #[test]
    fn gate_exit_marks_waiting_frees_slot_and_retries_hourly() {
        let jobs = vec![make_job(
            "monthly-gated",
            ResourceClass::Heavy,
            false,
            ScheduleEvery::Monthly,
            None,
        )];
        let mut sched = Scheduler::new(
            FakeThermal::new(None),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap();
        let t0 = 1_800_000_000;
        assert_eq!(
            sched.tick(t0),
            vec![Event::Started("monthly-gated".to_string())]
        );
        sched.runner.finish(1, false);
        sched.runner.codes.insert(1, EXIT_WAITING);
        assert_eq!(
            sched.tick(t0 + 60),
            vec![Event::Waiting {
                id: "monthly-gated".to_string()
            }]
        );
        let st = sched.state().get("monthly-gated").unwrap();
        assert!(st.waiting.is_some());
        assert_eq!(st.last_ok, None);
        assert!(sched.running.is_empty());
        // Retried an hour after it started, not a month.
        assert!(sched.tick(t0 + 1800).is_empty());
        assert_eq!(
            sched.tick(t0 + WAITING_RETRY_SECS),
            vec![Event::Started("monthly-gated".to_string())]
        );
        sched.runner.finish(2, true);
        sched.tick(t0 + WAITING_RETRY_SECS + 60);
        assert_eq!(sched.state().get("monthly-gated").unwrap().waiting, None);
    }

    #[test]
    fn state_file_round_trip_prevents_restart_after_reload() {
        let dir = TempDir::new().unwrap();
        let jobs = vec![make_job(
            "daily-1",
            ResourceClass::Light,
            false,
            ScheduleEvery::Daily,
            None,
        )];
        let mut sched = Scheduler::new(
            FakeThermal::new(None),
            FakeRunner::default(),
            Limits::default(),
            jobs.clone(),
        )
        .unwrap();

        let t0 = 1_700_000_000;
        assert_eq!(sched.tick(t0), vec![Event::Started("daily-1".to_string())]);
        sched.runner.finish(1, true);
        assert_eq!(
            sched.tick(t0 + 60),
            vec![Event::Finished {
                id: "daily-1".to_string(),
                ok: true,
            }]
        );
        sched.save_state(dir.path()).unwrap();

        let mut reloaded = Scheduler::new(
            FakeThermal::new(None),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap();
        reloaded.load_state(dir.path()).unwrap();

        // One hour later: still not due for a daily job.
        assert!(reloaded.tick(t0 + 3600).is_empty());
    }

    #[test]
    fn manual_pause_resume_stop_and_unknown_id() {
        let jobs = vec![
            make_job(
                "heavy-a",
                ResourceClass::Heavy,
                false,
                ScheduleEvery::Weekly,
                None,
            ),
            make_job(
                "light-a",
                ResourceClass::Light,
                false,
                ScheduleEvery::Daily,
                None,
            ),
        ];
        let mut sched = Scheduler::new(
            FakeThermal::new(Some(60.0)),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap();

        sched.tick(100);
        assert_eq!(
            sched.manual_pause("heavy-a"),
            Event::Paused("heavy-a".to_string())
        );
        assert_eq!(sched.runner().paused, vec![1]);

        // Cool tick must NOT thermally resume a manually paused job.
        let events = sched.tick(105);
        assert!(events.is_empty());
        assert!(sched.runner().resumed.is_empty());

        // Manual resume while hot (> pause_above_c) stays paused, then next cool tick resumes it.
        sched.thermal.set(Some(95.0));
        let hot_resume = sched.manual_resume("heavy-a");
        assert_eq!(
            hot_resume,
            Event::Skipped {
                id: "heavy-a".to_string(),
                reason: "too hot (95.0 C)".to_string(),
            }
        );
        assert!(sched.runner().resumed.is_empty());

        sched.thermal.set(Some(70.0));
        let cool_events = sched.tick(110);
        assert_eq!(cool_events, vec![Event::Resumed("heavy-a".to_string())]);
        assert_eq!(sched.runner().resumed, vec![1]);

        // Manual pause + manual resume directly while cool.
        assert_eq!(
            sched.manual_pause("light-a"),
            Event::Paused("light-a".to_string())
        );
        assert_eq!(
            sched.manual_resume("light-a"),
            Event::Resumed("light-a".to_string())
        );

        // Stop kills the job and records last_ok = Some(false).
        assert_eq!(
            sched.stop("heavy-a"),
            Event::Finished {
                id: "heavy-a".to_string(),
                ok: false,
            }
        );
        assert_eq!(sched.runner().stopped, vec![1]);
        assert_eq!(sched.state().get("heavy-a").unwrap().last_ok, Some(false));

        // Unknown id emits Skipped.
        assert_eq!(
            sched.manual_pause("missing"),
            Event::Skipped {
                id: "missing".to_string(),
                reason: "not running".to_string(),
            }
        );
        assert_eq!(
            sched.manual_resume("missing"),
            Event::Skipped {
                id: "missing".to_string(),
                reason: "not running".to_string(),
            }
        );
        assert_eq!(
            sched.stop("missing"),
            Event::Skipped {
                id: "missing".to_string(),
                reason: "not running".to_string(),
            }
        );
    }

    #[test]
    fn running_json_round_trip_and_disappears_on_finish() {
        let dir = TempDir::new().unwrap();
        let jobs = vec![make_job(
            "light-a",
            ResourceClass::Light,
            false,
            ScheduleEvery::Daily,
            None,
        )];
        let mut sched = Scheduler::new(
            FakeThermal::new(None),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap();

        sched.tick(500);
        sched.manual_pause("light-a");
        sched.save_state(dir.path()).unwrap();

        let running = read_running(dir.path()).unwrap();
        assert_eq!(
            running,
            vec![RunningInfo {
                id: "light-a".to_string(),
                started_at: 500,
                paused: true,
                manual_paused: true,
                class: ResourceClass::Light,
            }]
        );

        sched.runner.finish(1, true);
        sched.tick(520);
        sched.save_state(dir.path()).unwrap();
        assert!(read_running(dir.path()).unwrap().is_empty());
    }

    #[test]
    fn controls_file_parsing_ignores_bad_lines_and_path_tricks() {
        let dir = TempDir::new().unwrap();
        let jobs = vec![make_job(
            "light-a",
            ResourceClass::Light,
            false,
            ScheduleEvery::Daily,
            None,
        )];
        let mut sched = Scheduler::new(
            FakeThermal::new(None),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap();
        sched.tick(100);

        let ctrl_path = dir.path().join(CONTROLS_FILE_NAME);
        fs::write(
            &ctrl_path,
            "badline\nunknowncmd light-a\npause ../escape\npause light-a extra\npause light-a\n",
        )
        .unwrap();

        let events = apply_controls(&mut sched, dir.path());
        assert_eq!(events, vec![Event::Paused("light-a".to_string())]);
        assert!(!ctrl_path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn heavy_lock_holds_heavy_job_until_released_and_allows_light_job() {
        use std::os::unix::io::AsRawFd;

        let dir = TempDir::new().unwrap();
        let lock_path = dir.path().join(".heavy.lock");
        let holder = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .unwrap();
        let rc = unsafe { libc::flock(holder.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        assert_eq!(rc, 0);

        let jobs = vec![
            make_job(
                "heavy-a",
                ResourceClass::Heavy,
                false,
                ScheduleEvery::Weekly,
                None,
            ),
            make_job(
                "light-a",
                ResourceClass::Light,
                false,
                ScheduleEvery::Daily,
                None,
            ),
        ];
        let mut sched = Scheduler::new(
            FakeThermal::new(None),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap()
        .with_heavy_lock(Some(lock_path.clone()));

        let ev1 = sched.tick(100);
        assert!(ev1.iter().any(|e| matches!(
            e,
            Event::Skipped { id, reason } if id == "heavy-a" && reason.starts_with("held: another crawl holds ")
        )));
        assert!(ev1
            .iter()
            .any(|e| matches!(e, Event::Started(id) if id == "light-a")));

        drop(holder);

        let ev2 = sched.tick(110);
        assert!(ev2
            .iter()
            .any(|e| matches!(e, Event::Started(id) if id == "heavy-a")));
    }

    #[test]
    fn waiting_manual_job_is_retried_after_delay() {
        let jobs = vec![
            make_job(
                "manual-waiting",
                ResourceClass::Light,
                false,
                ScheduleEvery::Manual,
                None,
            ),
            make_job(
                "manual-idle",
                ResourceClass::Light,
                false,
                ScheduleEvery::Manual,
                None,
            ),
        ];
        let mut sched = Scheduler::new(
            FakeThermal::new(None),
            FakeRunner::default(),
            Limits::default(),
            jobs,
        )
        .unwrap();

        sched.state.insert(
            "manual-waiting".to_string(),
            JobState {
                last_started: Some(1_000),
                last_finished: Some(1_010),
                last_ok: Some(false),
                waiting: Some("gate missing".to_string()),
            },
        );
        sched.state.insert(
            "manual-idle".to_string(),
            JobState {
                last_started: Some(1_000),
                last_finished: Some(1_010),
                last_ok: Some(true),
                waiting: None,
            },
        );

        let now = 1_000 + WAITING_RETRY_SECS + 60;
        let waiting_job = &sched
            .jobs
            .iter()
            .find(|(_, j)| j.id == "manual-waiting")
            .unwrap()
            .1;
        let idle_job = &sched
            .jobs
            .iter()
            .find(|(_, j)| j.id == "manual-idle")
            .unwrap()
            .1;
        assert!(sched.is_due(waiting_job, now));
        assert!(!sched.is_due(idle_job, now));
    }
}
