//! Command-line interface for NosyJackdaw.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::{Parser, Subcommand};

use crate::job::Job;
use crate::queue::sched::{load_state_file, Limits, Scheduler};
use crate::queue::thermal::SysfsThermal;
use crate::queue::units::{job_service, queue_service};
use crate::queue::ProcessRunner;

/// NosyJackdaw research engine CLI.
#[derive(Debug, Parser)]
#[command(
    name = "nosyjackdaw",
    version,
    about = "NosyJackdaw website research engine"
)]
pub struct Cli {
    /// Subcommand to run.
    #[command(subcommand)]
    pub command: Commands,
}

/// Top-level CLI subcommands.
#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Manage and validate job files.
    Job {
        /// Job subcommand to run.
        #[command(subcommand)]
        command: JobCommands,
    },
    /// Run and inspect the job queue scheduler.
    Queue {
        /// Queue subcommand to run.
        #[command(subcommand)]
        command: QueueCommands,
    },
}

/// Subcommands under `nosyjackdaw queue`.
#[derive(Debug, Subcommand)]
pub enum QueueCommands {
    /// Run the queue scheduler loop or a single tick.
    Run {
        /// Directory containing job TOML files.
        #[arg(long, value_name = "DIR")]
        jobs_dir: PathBuf,
        /// Directory for queue state and request files.
        #[arg(long, value_name = "DIR")]
        state_dir: PathBuf,
        /// Poll interval in seconds.
        #[arg(long, default_value_t = 30, value_name = "SECS")]
        interval: u64,
        /// Run a single scheduler tick and exit.
        #[arg(long)]
        once: bool,
    },
    /// Request a job to run as soon as scheduling rules allow.
    Request {
        /// Job ID to request.
        #[arg(value_name = "ID")]
        id: String,
        /// Directory containing job TOML files.
        #[arg(long, value_name = "DIR")]
        jobs_dir: PathBuf,
        /// Directory for queue state and request files.
        #[arg(long, value_name = "DIR")]
        state_dir: PathBuf,
    },
    /// Print persisted state for each job.
    Status {
        /// Directory for queue state and request files.
        #[arg(long, value_name = "DIR")]
        state_dir: PathBuf,
    },
    /// Write systemd unit files to an output directory.
    Units {
        /// Path to the nosyjackdaw executable.
        #[arg(long, value_name = "PATH")]
        exe: String,
        /// Directory containing job TOML files.
        #[arg(long, value_name = "DIR")]
        jobs_dir: String,
        /// Directory for queue state and request files.
        #[arg(long, value_name = "DIR")]
        state_dir: String,
        /// Output directory for unit files.
        #[arg(long, value_name = "DIR")]
        out_dir: PathBuf,
    },
}

/// Subcommands under `nosyjackdaw job`.
#[derive(Debug, Subcommand)]
pub enum JobCommands {
    /// Validate one or more job TOML files.
    Validate {
        /// Paths to job files to validate.
        #[arg(required = true, value_name = "FILE")]
        files: Vec<PathBuf>,
    },
}

/// Execute the parsed CLI command and return the process exit code.
pub fn run(cli: Cli) -> ExitCode {
    match cli.command {
        Commands::Job { command } => match command {
            JobCommands::Validate { files } => validate_files(&files),
        },
        Commands::Queue { command } => match command {
            QueueCommands::Run {
                jobs_dir,
                state_dir,
                interval,
                once,
            } => queue_run(&jobs_dir, &state_dir, interval, once),
            QueueCommands::Request {
                id,
                jobs_dir: _,
                state_dir,
            } => queue_request(&id, &state_dir),
            QueueCommands::Status { state_dir } => queue_status(&state_dir),
            QueueCommands::Units {
                exe,
                jobs_dir,
                state_dir,
                out_dir,
            } => queue_units(&exe, &jobs_dir, &state_dir, &out_dir),
        },
    }
}

fn validate_files(files: &[PathBuf]) -> ExitCode {
    let mut all_valid = true;

    for path in files {
        let display_path = path.display();
        match Job::load(path) {
            Ok(job) => {
                let errors = job.validate();
                if errors.is_empty() {
                    println!("ok: {display_path} ({})", job.id);
                } else {
                    all_valid = false;
                    for msg in errors {
                        eprintln!("error: {display_path}: {msg}");
                    }
                }
            }
            Err(err) => {
                all_valid = false;
                eprintln!("error: {display_path}: {err}");
            }
        }
    }

    if all_valid {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn load_jobs_dir(jobs_dir: &Path) -> Result<Vec<(PathBuf, Job)>, Vec<String>> {
    let entries = match fs::read_dir(jobs_dir) {
        Ok(e) => e,
        Err(err) => {
            return Err(vec![format!("{}: {err}", jobs_dir.display())]);
        }
    };

    let mut paths: Vec<PathBuf> = entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("toml"))
        .collect();
    paths.sort();

    let mut jobs = Vec::new();
    let mut errors = Vec::new();

    for path in paths {
        match Job::load(&path) {
            Ok(job) => {
                let errs = job.validate();
                if errs.is_empty() {
                    jobs.push((path, job));
                } else {
                    for msg in errs {
                        errors.push(format!("{}: {msg}", path.display()));
                    }
                }
            }
            Err(err) => {
                errors.push(format!("{}: {err}", path.display()));
            }
        }
    }

    if errors.is_empty() {
        Ok(jobs)
    } else {
        Err(errors)
    }
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn apply_requests<T, R>(scheduler: &mut Scheduler<T, R>, state_dir: &Path)
where
    T: crate::queue::thermal::Thermal,
    R: crate::queue::Runner,
{
    let req_path = state_dir.join("requests.txt");
    let Ok(content) = fs::read_to_string(&req_path) else {
        return;
    };
    for line in content.lines() {
        let id = line.trim();
        if !id.is_empty() {
            scheduler.request(id);
        }
    }
    if let Err(err) = fs::remove_file(&req_path) {
        eprintln!("warning: failed to remove {}: {err}", req_path.display());
    }
}

fn queue_run(jobs_dir: &Path, state_dir: &Path, interval: u64, once: bool) -> ExitCode {
    let jobs = match load_jobs_dir(jobs_dir) {
        Ok(jobs) => jobs,
        Err(errors) => {
            for msg in errors {
                eprintln!("error: {msg}");
            }
            return ExitCode::FAILURE;
        }
    };

    let exe = match std::env::current_exe() {
        Ok(exe) => exe,
        Err(err) => {
            eprintln!("error: cannot locate current executable: {err}");
            return ExitCode::FAILURE;
        }
    };

    let runner = ProcessRunner::new(exe, vec!["job".to_string(), "run".to_string()]);
    let mut scheduler =
        match Scheduler::new(SysfsThermal::default(), runner, Limits::default(), jobs) {
            Ok(s) => s,
            Err(err) => {
                eprintln!("error: {err}");
                return ExitCode::FAILURE;
            }
        };

    if let Err(err) = scheduler.load_state(state_dir) {
        eprintln!("error: failed to load state: {err}");
        return ExitCode::FAILURE;
    }

    loop {
        apply_requests(&mut scheduler, state_dir);
        let events = scheduler.tick(now_unix_secs());
        for ev in events {
            println!("{ev}");
        }
        if let Err(err) = scheduler.save_state(state_dir) {
            eprintln!("error: failed to save state: {err}");
            return ExitCode::FAILURE;
        }
        if once {
            break;
        }
        thread::sleep(Duration::from_secs(interval));
    }

    ExitCode::SUCCESS
}

fn queue_request(id: &str, state_dir: &Path) -> ExitCode {
    if let Err(err) = fs::create_dir_all(state_dir) {
        eprintln!("error: failed to create {}: {err}", state_dir.display());
        return ExitCode::FAILURE;
    }
    let req_path = state_dir.join("requests.txt");
    let mut file = match OpenOptions::new().create(true).append(true).open(&req_path) {
        Ok(f) => f,
        Err(err) => {
            eprintln!("error: failed to open {}: {err}", req_path.display());
            return ExitCode::FAILURE;
        }
    };
    if let Err(err) = writeln!(file, "{id}") {
        eprintln!("error: failed to write {}: {err}", req_path.display());
        return ExitCode::FAILURE;
    }
    println!("requested: {id}");
    ExitCode::SUCCESS
}

fn queue_status(state_dir: &Path) -> ExitCode {
    let state = match load_state_file(state_dir) {
        Ok(s) => s,
        Err(err) => {
            eprintln!("error: failed to read state: {err}");
            return ExitCode::FAILURE;
        }
    };
    if state.is_empty() {
        println!("no queue state");
        return ExitCode::SUCCESS;
    }
    for (id, st) in state {
        println!(
            "{id}: last_started={:?} last_finished={:?} last_ok={:?}",
            st.last_started, st.last_finished, st.last_ok
        );
    }
    ExitCode::SUCCESS
}

fn queue_units(exe: &str, jobs_dir: &str, state_dir: &str, out_dir: &Path) -> ExitCode {
    if let Err(err) = fs::create_dir_all(out_dir) {
        eprintln!("error: failed to create {}: {err}", out_dir.display());
        return ExitCode::FAILURE;
    }
    let queue_path = out_dir.join("nosyjackdaw-queue.service");
    let job_path = out_dir.join("nosyjackdaw-job@.service");

    if let Err(err) = fs::write(&queue_path, queue_service(exe, jobs_dir, state_dir)) {
        eprintln!("error: failed to write {}: {err}", queue_path.display());
        return ExitCode::FAILURE;
    }
    if let Err(err) = fs::write(&job_path, job_service(exe)) {
        eprintln!("error: failed to write {}: {err}", job_path.display());
        return ExitCode::FAILURE;
    }
    println!("wrote {}", queue_path.display());
    println!("wrote {}", job_path.display());
    ExitCode::SUCCESS
}
