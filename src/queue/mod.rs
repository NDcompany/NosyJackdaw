//! Job queue scheduler, process runner, thermal guard, and systemd unit generation.

pub mod sched;
pub mod thermal;
pub mod units;

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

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
            QueueError::Unsupported => write!(f, "operation is not supported on this platform"),
        }
    }
}

impl std::error::Error for QueueError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            QueueError::Io(err) => Some(err),
            QueueError::Json(err) => Some(err),
            QueueError::InvalidJobs(_) | QueueError::UnknownRun(_) | QueueError::Unsupported => {
                None
            }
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
}

/// Spawns external commands for jobs and tracks their child processes.
#[derive(Debug)]
pub struct ProcessRunner {
    /// Executable path to invoke for each job.
    pub program: PathBuf,
    /// Fixed arguments passed before the job file path.
    pub args: Vec<String>,
    children: HashMap<RunId, Child>,
    next_id: RunId,
}

impl ProcessRunner {
    /// Create a process runner invoking `program` with `args` followed by the job path.
    pub fn new(program: impl Into<PathBuf>, args: Vec<String>) -> Self {
        Self {
            program: program.into(),
            args,
            children: HashMap::new(),
            next_id: 1,
        }
    }
}

impl Runner for ProcessRunner {
    fn start(&mut self, _job: &Job, job_path: &Path) -> Result<RunId, QueueError> {
        let child = Command::new(&self.program)
            .args(&self.args)
            .arg(job_path)
            .stdin(Stdio::null())
            .spawn()?;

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
                Some(status.success())
            }
            Ok(None) => None,
            Err(_) => {
                self.children.remove(&id);
                Some(false)
            }
        }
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
}
