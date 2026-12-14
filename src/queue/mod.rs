//! Job queue scheduler, process runner, thermal guard, and systemd unit generation.

pub mod sched;
pub mod thermal;
pub mod units;

use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::analyze::study::is_kebab_id;
use crate::job::Job;

/// Opaque identifier for a running job process.
pub type RunId = u64;

/// Errors returned by queue operations and process runners.
#[derive(Debug)]
pub enum QueueError {
    /// Filesystem or process I/O failed.
    Io(std::io::Error),
    /// Serializing or parsing queue state failed.
    Json(serde_json::Error),
    /// One or more job definitions failed validation.
    InvalidJobs(Vec<String>),
    /// Referenced run ID is not currently tracked.
    UnknownRun(RunId),
    /// Job ID failed kebab-case validation.
    InvalidJobId(String),
    /// Operation is not supported on this platform.
    Unsupported,
}

impl fmt::Display for QueueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueueError::Io(err) => write!(f, "I/O error: {err}"),
            QueueError::Json(err) => write!(f, "JSON error: {err}"),
            QueueError::InvalidJobs(errs) => {
                write!(f, "invalid job definitions: {}", errs.join("; "))
            }
            QueueError::UnknownRun(id) => write!(f, "unknown run id: {id}"),
            QueueError::InvalidJobId(id) => {
                write!(f, "invalid job id '{id}': must be kebab-case")
            }
            QueueError::Unsupported => write!(f, "operation is not supported on this platform"),
        }
    }
}

impl std::error::Error for QueueError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            QueueError::Io(err) => Some(err),
            QueueError::Json(err) => Some(err),
            QueueError::InvalidJobs(_)
            | QueueError::UnknownRun(_)
            | QueueError::InvalidJobId(_)
            | QueueError::Unsupported => None,
        }
    }
}

impl From<std::io::Error> for QueueError {
    fn from(err: std::io::Error) -> Self {
        QueueError::Io(err)
    }
}

impl From<serde_json::Error> for QueueError {
    fn from(err: serde_json::Error) -> Self {
        QueueError::Json(err)
    }
}

/// Execution backend for starting, polling, pausing, and resuming jobs.
pub trait Runner {
    /// Start `job` located at `job_path` and return its run ID.
    fn start(&mut self, job: &Job, job_path: &Path) -> Result<RunId, QueueError>;

    /// Return `Some(success)` if the run has finished, or `None` if still running.
    fn is_finished(&mut self, id: RunId) -> Option<bool>;

    /// Pause a running job.
    fn pause(&mut self, id: RunId) -> Result<(), QueueError>;

    /// Resume a paused job.
    fn resume(&mut self, id: RunId) -> Result<(), QueueError>;

    /// Stop a running job.
    fn stop(&mut self, id: RunId) -> Result<(), QueueError>;

    /// Exit code of a finished run, when the runner knows it.
    fn exit_code(&self, _id: RunId) -> Option<i32> {
        None
    }
}

/// Spawns external commands for jobs and tracks their child processes.
#[derive(Debug)]
pub struct ProcessRunner {
    /// Executable path to invoke for each job.
    pub program: PathBuf,
    /// Fixed arguments passed before the job file path.
    pub args: Vec<String>,
    log_dir: Option<PathBuf>,
    children: HashMap<RunId, Child>,
    exit_codes: HashMap<RunId, i32>,
    next_id: RunId,
}

impl ProcessRunner {
    /// Create a process runner invoking `program` with `args` followed by the job path.
    pub fn new(program: impl Into<PathBuf>, args: Vec<String>) -> Self {
        Self {
            program: program.into(),
            args,
            log_dir: None,
            children: HashMap::new(),
            exit_codes: HashMap::new(),
            next_id: 1,
        }
    }

    /// Direct each job's stdout and stderr to `<dir>/<job id>.log`.
    pub fn with_log_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.log_dir = Some(dir.into());
        self
    }
}

impl Runner for ProcessRunner {
    fn start(&mut self, job: &Job, job_path: &Path) -> Result<RunId, QueueError> {
        let mut cmd = Command::new(&self.program);
        cmd.args(&self.args).arg(job_path).stdin(Stdio::null());

        if let Some(ref log_dir) = self.log_dir {
            if !is_kebab_id(&job.id) {
                return Err(QueueError::InvalidJobId(job.id.clone()));
            }
            fs::create_dir_all(log_dir)?;
            let log_path = log_dir.join(format!("{}.log", job.id));
            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&log_path)?;
            let secs = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs());
            writeln!(file, "--- started {} ---", crate::wave::utc_datetime(secs))?;
            let stdout_file = file.try_clone()?;
            cmd.stdout(Stdio::from(stdout_file))
                .stderr(Stdio::from(file));
        }

        let child = cmd.spawn()?;

        let id = self.next_id;
        self.next_id = self.next_id.saturating_add(1);
        self.children.insert(id, child);
        Ok(id)
    }

    fn is_finished(&mut self, id: RunId) -> Option<bool> {
        let child = self.children.get_mut(&id)?;
        match child.try_wait() {
            Ok(Some(status)) => {
                self.children.remove(&id);
                if let Some(code) = status.code() {
                    self.exit_codes.insert(id, code);
                }
                Some(status.success())
            }
            Ok(None) => None,
            Err(_) => {
                self.children.remove(&id);
                Some(false)
            }
        }
    }

    fn exit_code(&self, id: RunId) -> Option<i32> {
        self.exit_codes.get(&id).copied()
    }

    #[cfg(unix)]
    fn pause(&mut self, id: RunId) -> Result<(), QueueError> {
        let child = self.children.get(&id).ok_or(QueueError::UnknownRun(id))?;
        let pid = child.id() as libc::pid_t;
        let rc = unsafe { libc::kill(pid, libc::SIGSTOP) };
        if rc != 0 {
            return Err(QueueError::Io(std::io::Error::last_os_error()));
        }
        Ok(())
    }

    #[cfg(not(unix))]
    fn pause(&mut self, _id: RunId) -> Result<(), QueueError> {
        Err(QueueError::Unsupported)
    }

    #[cfg(unix)]
    fn resume(&mut self, id: RunId) -> Result<(), QueueError> {
        let child = self.children.get(&id).ok_or(QueueError::UnknownRun(id))?;
        let pid = child.id() as libc::pid_t;
        let rc = unsafe { libc::kill(pid, libc::SIGCONT) };
        if rc != 0 {
            return Err(QueueError::Io(std::io::Error::last_os_error()));
        }
        Ok(())
    }

    #[cfg(not(unix))]
    fn resume(&mut self, _id: RunId) -> Result<(), QueueError> {
        Err(QueueError::Unsupported)
    }

    fn stop(&mut self, id: RunId) -> Result<(), QueueError> {
        let mut child = self
            .children
            .remove(&id)
            .ok_or(QueueError::UnknownRun(id))?;
        child.kill()?;
        let _ = child.wait();
        Ok(())
    }
}

/// Return the last `lines` lines from `<log_dir>/<job_id>.log` using bounded memory.
pub fn tail_log(log_dir: &Path, job_id: &str, lines: usize) -> Result<Vec<String>, QueueError> {
    const CHUNK_SIZE: usize = 64 * 1024;

    if !is_kebab_id(job_id) {
        return Err(QueueError::InvalidJobId(job_id.to_string()));
    }
    if lines == 0 {
        return Ok(Vec::new());
    }

    let path = log_dir.join(format!("{job_id}.log"));
    let mut file = match File::open(&path) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(QueueError::Io(err)),
    };

    let file_len = file.metadata()?.len();
    if file_len == 0 {
        return Ok(Vec::new());
    }

    let mut buf = vec![0u8; CHUNK_SIZE];
    let mut pos = file_len;
    let mut end = file_len;
    let mut start_offset = 0u64;
    let mut newline_count = 0usize;

    while pos > 0 {
        let chunk_len = usize::try_from(pos.min(CHUNK_SIZE as u64)).unwrap_or(CHUNK_SIZE);
        let chunk_start = pos - chunk_len as u64;
        file.seek(SeekFrom::Start(chunk_start))?;
        file.read_exact(&mut buf[..chunk_len])?;

        let mut scan_end = chunk_len;
        if pos == file_len && buf[chunk_len - 1] == b'\n' {
            end = file_len - 1;
            scan_end = chunk_len - 1;
        }

        let mut found = false;
        for i in (0..scan_end).rev() {
            if buf[i] == b'\n' {
                newline_count += 1;
                if newline_count == lines {
                    start_offset = chunk_start + i as u64 + 1;
                    found = true;
                    break;
                }
            }
        }
        if found {
            break;
        }
        pos = chunk_start;
    }

    let tail_len = usize::try_from(end.saturating_sub(start_offset)).unwrap_or(usize::MAX);
    let mut tail_bytes = vec![0u8; tail_len];
    file.seek(SeekFrom::Start(start_offset))?;
    file.read_exact(&mut tail_bytes)?;

    let text = String::from_utf8_lossy(&tail_bytes);
    Ok(text
        .split('\n')
        .map(|line| line.strip_suffix('\r').unwrap_or(line).to_string())
        .collect())
}

#[cfg(all(test, unix))]
mod unix_tests {
    use super::*;
    use crate::job::{
        Frame, FrameSource, Output, OutputFormat, ResourceClass, Schedule, ScheduleEvery, Stage,
    };
    use std::thread;
    use std::time::Duration;

    fn dummy_job() -> Job {
        Job {
            id: "dummy".to_string(),
            owner: "tester".to_string(),
            question: "test".to_string(),
            resource_class: ResourceClass::Light,
            uses_common_crawl: false,
            retention_days: 7,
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
                every: ScheduleEvery::Daily,
                start: None,
            },
            output: Output {
                dir: "out".to_string(),
                formats: vec![OutputFormat::Parquet],
            },
            gate: None,
        }
    }

    fn wait_for_finish(runner: &mut ProcessRunner, id: RunId) -> bool {
        for _ in 0..200 {
            if let Some(ok) = runner.is_finished(id) {
                return ok;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("process did not finish in time");
    }

    #[test]
    fn process_runner_exit_zero_and_nonzero() {
        let job = dummy_job();

        let mut ok_runner = ProcessRunner::new("sh", vec!["-c".to_string(), "exit 0".to_string()]);
        let id1 = ok_runner.start(&job, Path::new("ignored")).unwrap();
        assert!(wait_for_finish(&mut ok_runner, id1));

        let mut fail_runner =
            ProcessRunner::new("sh", vec!["-c".to_string(), "exit 3".to_string()]);
        let id2 = fail_runner.start(&job, Path::new("ignored")).unwrap();
        assert!(!wait_for_finish(&mut fail_runner, id2));
    }

    #[test]
    fn process_runner_writes_child_output_to_log_dir() {
        let dir = tempfile::TempDir::new().unwrap();
        let job = dummy_job();
        let mut runner = ProcessRunner::new("sh", vec!["-c".to_string(), "echo hi".to_string()])
            .with_log_dir(dir.path().join("logs"));
        let id = runner.start(&job, Path::new("ignored")).unwrap();
        assert!(wait_for_finish(&mut runner, id));

        let lines = tail_log(&dir.path().join("logs"), &job.id, 10).unwrap();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].starts_with("--- started "));
        assert!(lines[0].ends_with(" ---"));
        assert_eq!(lines[1], "hi");
    }
}

#[cfg(test)]
mod tail_tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn tail_log_edge_cases() {
        let dir = TempDir::new().unwrap();
        let logs = dir.path();

        // Missing log returns empty vec.
        assert!(tail_log(logs, "missing-job", 10).unwrap().is_empty());

        // Invalid job id is rejected.
        assert!(matches!(
            tail_log(logs, "../escape", 10),
            Err(QueueError::InvalidJobId(_))
        ));

        // Empty file returns empty vec.
        fs::write(logs.join("empty.log"), "").unwrap();
        assert!(tail_log(logs, "empty", 10).unwrap().is_empty());

        // Trailing newline.
        fs::write(logs.join("trail.log"), "a\nb\nc\n").unwrap();
        assert_eq!(tail_log(logs, "trail", 2).unwrap(), vec!["b", "c"]);
        assert_eq!(tail_log(logs, "trail", 10).unwrap(), vec!["a", "b", "c"]);

        // No trailing newline.
        fs::write(logs.join("notrail.log"), "a\nb\nc").unwrap();
        assert_eq!(tail_log(logs, "notrail", 2).unwrap(), vec!["b", "c"]);
        assert_eq!(tail_log(logs, "notrail", 10).unwrap(), vec!["a", "b", "c"]);

        // One very long line (> 64 KB chunk).
        let long_line = "x".repeat(150_000);
        fs::write(logs.join("long.log"), &long_line).unwrap();
        assert_eq!(tail_log(logs, "long", 5).unwrap(), vec![long_line]);
    }
}
