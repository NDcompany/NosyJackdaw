//! Command-line interface for NosyJackdaw.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::{Parser, Subcommand};

use crate::analyze::study::{is_kebab_id, run_study, Study, StudyStage};
use crate::analyze::{AnalyzeOptions, Analyzer};
#[cfg(feature = "shouting-toad")]
use crate::crawl::{run_crawl, CrawlError, CrawlOptions};
use crate::dns::lookup::{Limiter, LimiterOptions};
use crate::dns::run::{run_dns, DEFAULT_CHUNK_SIZE};
use crate::dns::HickoryBackend;
use crate::frame::{build_frame_source, write_frame};
use crate::history::validate_year_range;
#[cfg(feature = "shouting-toad")]
use crate::history::{run_history, HistoryError};
use crate::job::{Job, Stage};
use crate::mcp::transport::{serve_http, serve_stdio, DEFAULT_HTTP_ADDR};
use crate::mcp::McpContext;
use crate::queue::sched::{apply_controls, load_state_file, read_running, Limits, Scheduler};
use crate::queue::thermal::SysfsThermal;
use crate::queue::units::{job_service, queue_service};
use crate::queue::{tail_log, ProcessRunner};
use crate::report::build_report;
use crate::report::spec::ReportSpec;
use crate::tls::{run_tls, RustlsBackend, TlsRunOptions};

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
    /// Build and preview target frames for a job.
    Frame {
        /// Frame subcommand to run.
        #[command(subcommand)]
        command: FrameCommands,
    },
    /// Collect DNS records for a job's target frame.
    Dns {
        /// DNS subcommand to run.
        #[command(subcommand)]
        command: DnsCommands,
    },
    /// Inspect TLS certificates and handshakes for a job's target frame.
    Tls {
        /// TLS subcommand to run.
        #[command(subcommand)]
        command: TlsCommands,
    },
    /// Crawl homepages and key pages for a job's target frame.
    Crawl {
        /// Crawl subcommand to run.
        #[command(subcommand)]
        command: CrawlCommands,
    },
    /// Collect historical archive captures for a job's target frame.
    History {
        /// History subcommand to run.
        #[command(subcommand)]
        command: HistoryCommands,
    },
    /// Run DuckDB studies and queries over collected datasets.
    Analyze {
        /// Analyze subcommand to run.
        #[command(subcommand)]
        command: AnalyzeCommands,
    },
    /// Build HTML, SVG, CSV, and text reports from study outputs.
    Report {
        /// Report subcommand to run.
        #[command(subcommand)]
        command: ReportCommands,
    },
    /// Run the Model Context Protocol (MCP) server over stdio or HTTP.
    Mcp {
        /// Directory containing job TOML files.
        #[arg(long, value_name = "DIR")]
        jobs_dir: PathBuf,
        /// Directory for queue state, control files, and logs.
        #[arg(long, value_name = "DIR")]
        state_dir: PathBuf,
        /// Base directory where job datasets and outputs are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Directory containing job template TOML files (defaults to <jobs-dir>/../templates).
        #[arg(long, value_name = "DIR")]
        templates_dir: Option<PathBuf>,
        /// Directory containing report specification TOML files (defaults to <jobs-dir>/../reports).
        #[arg(long, value_name = "DIR")]
        reports_dir: Option<PathBuf>,
        /// Serve MCP over HTTP at ADDR instead of stdio (defaults to 127.0.0.1:8787 if omitted).
        #[arg(
            long,
            value_name = "ADDR",
            num_args = 0..=1,
            default_missing_value = DEFAULT_HTTP_ADDR
        )]
        http: Option<String>,
        /// Environment variable holding the HTTP bearer token.
        #[arg(long, default_value = "NOSYJACKDAW_MCP_TOKEN", value_name = "VAR")]
        token_env: String,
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
    /// Pause a running job on the next queue tick.
    Pause {
        /// Job ID to pause.
        #[arg(value_name = "ID")]
        id: String,
        /// Directory for queue state and control files.
        #[arg(long, value_name = "DIR")]
        state_dir: PathBuf,
    },
    /// Resume a paused job on the next queue tick.
    Resume {
        /// Job ID to resume.
        #[arg(value_name = "ID")]
        id: String,
        /// Directory for queue state and control files.
        #[arg(long, value_name = "DIR")]
        state_dir: PathBuf,
    },
    /// Stop a running job on the next queue tick.
    Stop {
        /// Job ID to stop.
        #[arg(value_name = "ID")]
        id: String,
        /// Directory for queue state and control files.
        #[arg(long, value_name = "DIR")]
        state_dir: PathBuf,
    },
    /// Print the last lines of a job's log file.
    Tail {
        /// Job ID whose log to read.
        #[arg(value_name = "ID")]
        id: String,
        /// Directory for queue state and log files.
        #[arg(long, value_name = "DIR")]
        state_dir: PathBuf,
        /// Number of trailing lines to print.
        #[arg(long, default_value_t = 50, value_name = "N")]
        lines: usize,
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

/// Subcommands under `nosyjackdaw frame`.
#[derive(Debug, Subcommand)]
pub enum FrameCommands {
    /// Build and store the target frame dataset for a job.
    Build {
        /// Path to the job TOML file.
        #[arg(value_name = "JOB")]
        job: PathBuf,
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Common Crawl web-graph vertex files (.txt or .txt.gz).
        #[arg(long = "graph", value_name = "FILE")]
        graph: Vec<PathBuf>,
        /// Keep roughly 1 in N hosts when sampling Common Crawl.
        #[arg(long, value_name = "N")]
        sample: Option<u32>,
    },
    /// Preview the first N frame entries without writing a dataset.
    Preview {
        /// Path to the job TOML file.
        #[arg(value_name = "JOB")]
        job: PathBuf,
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Common Crawl web-graph vertex files (.txt or .txt.gz).
        #[arg(long = "graph", value_name = "FILE")]
        graph: Vec<PathBuf>,
        /// Keep roughly 1 in N hosts when sampling Common Crawl.
        #[arg(long, value_name = "N")]
        sample: Option<u32>,
        /// Maximum number of entries to print.
        #[arg(long, default_value_t = 20, value_name = "N")]
        n: usize,
    },
}

/// Subcommands under `nosyjackdaw dns`.
#[derive(Debug, Subcommand)]
pub enum DnsCommands {
    /// Collect DNS records for hosts in a job's frame dataset.
    Run {
        /// Path to the job TOML file.
        #[arg(value_name = "JOB")]
        job: PathBuf,
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Maximum number of concurrent in-flight DNS queries.
        #[arg(long, default_value_t = 50, value_name = "N")]
        concurrency: usize,
        /// Maximum number of DNS queries per second.
        #[arg(long, default_value_t = 100, value_name = "N")]
        qps: u32,
        /// Upstream DNS resolver IP address (repeatable).
        #[arg(long = "resolver", value_name = "IP")]
        resolver: Vec<IpAddr>,
    },
}

/// Subcommands under `nosyjackdaw tls`.
#[derive(Debug, Subcommand)]
pub enum TlsCommands {
    /// Inspect TLS certificates for hosts in a job's frame dataset.
    Run {
        /// Path to the job TOML file.
        #[arg(value_name = "JOB")]
        job: PathBuf,
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Maximum number of concurrent in-flight TLS handshakes.
        #[arg(long, default_value_t = 20, value_name = "N")]
        concurrency: usize,
        /// Maximum number of TLS handshakes started per second.
        #[arg(long, default_value_t = 20, value_name = "N")]
        qps: u32,
        /// Target TCP port for TLS connections.
        #[arg(long, default_value_t = 443, value_name = "PORT")]
        port: u16,
    },
}

/// Subcommands under `nosyjackdaw crawl`.
#[derive(Debug, Subcommand)]
pub enum CrawlCommands {
    /// Crawl homepages and key pages for hosts in a job's frame dataset.
    Run {
        /// Path to the job TOML file.
        #[arg(value_name = "JOB")]
        job: PathBuf,
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Maximum number of pages to fetch per host.
        #[arg(long, default_value_t = 5, value_name = "N")]
        max_pages: usize,
    },
}

/// Subcommands under `nosyjackdaw history`.
#[derive(Debug, Subcommand)]
pub enum HistoryCommands {
    /// Collect historical page captures for hosts in a job's frame dataset.
    Run {
        /// Path to the job TOML file.
        #[arg(value_name = "JOB")]
        job: PathBuf,
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Start year (inclusive, 1996 to 2100).
        #[arg(long, value_name = "Y")]
        from_year: i32,
        /// End year (inclusive, 1996 to 2100).
        #[arg(long, value_name = "Y")]
        to_year: i32,
    },
}

/// Subcommands under `nosyjackdaw analyze`.
#[derive(Debug, Subcommand)]
pub enum AnalyzeCommands {
    /// Run all queries in a study TOML file and write CSV outputs.
    Run {
        /// Path to the study TOML file.
        #[arg(value_name = "STUDY")]
        study: PathBuf,
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Directory where query CSV files are written.
        #[arg(long, value_name = "DIR")]
        out_dir: PathBuf,
        /// DuckDB memory limit (for example, 1GB or 256MB).
        #[arg(long, default_value = "1GB", value_name = "SIZE")]
        memory_limit: String,
        /// Number of DuckDB worker threads.
        #[arg(long, default_value_t = 2, value_name = "N")]
        threads: usize,
    },
    /// Run a single read-only SQL query over named datasets.
    Query {
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Dataset binding in NAME=JOB/STAGE form (repeatable).
        #[arg(long = "dataset", value_name = "NAME=JOB/STAGE")]
        datasets: Vec<String>,
        /// SQL query to execute.
        #[arg(long, value_name = "SQL")]
        sql: String,
        /// Maximum number of rows to print.
        #[arg(long, default_value_t = 100, value_name = "N")]
        max_rows: usize,
    },
}

/// Subcommands under `nosyjackdaw report`.
#[derive(Debug, Subcommand)]
pub enum ReportCommands {
    /// Build HTML, CSV, and summary outputs from a report TOML file.
    Build {
        /// Path to the report TOML file.
        #[arg(value_name = "REPORT")]
        report: PathBuf,
        /// Directory containing analysis CSV files.
        #[arg(long, value_name = "DIR")]
        analysis_dir: PathBuf,
        /// Directory where report outputs are written.
        #[arg(long, value_name = "DIR")]
        out_dir: PathBuf,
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
            QueueCommands::Pause { id, state_dir } => queue_control("pause", &id, &state_dir),
            QueueCommands::Resume { id, state_dir } => queue_control("resume", &id, &state_dir),
            QueueCommands::Stop { id, state_dir } => queue_control("stop", &id, &state_dir),
            QueueCommands::Tail {
                id,
                state_dir,
                lines,
            } => queue_tail(&id, &state_dir, lines),
        },
        Commands::Frame { command } => match command {
            FrameCommands::Build {
                job,
                data_dir,
                graph,
                sample,
            } => frame_build(&job, &data_dir, &graph, sample),
            FrameCommands::Preview {
                job,
                data_dir,
                graph,
                sample,
                n,
            } => frame_preview(&job, &data_dir, &graph, sample, n),
        },
        Commands::Dns { command } => match command {
            DnsCommands::Run {
                job,
                data_dir,
                concurrency,
                qps,
                resolver,
            } => dns_run(&job, &data_dir, concurrency, qps, &resolver),
        },
        Commands::Tls { command } => match command {
            TlsCommands::Run {
                job,
                data_dir,
                concurrency,
                qps,
                port,
            } => tls_run(&job, &data_dir, concurrency, qps, port),
        },
        Commands::Crawl { command } => match command {
            CrawlCommands::Run {
                job,
                data_dir,
                max_pages,
            } => crawl_run(&job, &data_dir, max_pages),
        },
        Commands::History { command } => match command {
            HistoryCommands::Run {
                job,
                data_dir,
                from_year,
                to_year,
            } => history_run(&job, &data_dir, from_year, to_year),
        },
        Commands::Analyze { command } => match command {
            AnalyzeCommands::Run {
                study,
                data_dir,
                out_dir,
                memory_limit,
                threads,
            } => analyze_run(&study, &data_dir, &out_dir, memory_limit, threads),
            AnalyzeCommands::Query {
                data_dir,
                datasets,
                sql,
                max_rows,
            } => analyze_query(&data_dir, &datasets, &sql, max_rows),
        },
        Commands::Report { command } => match command {
            ReportCommands::Build {
                report,
                analysis_dir,
                out_dir,
            } => report_build(&report, &analysis_dir, &out_dir),
        },
        Commands::Mcp {
            jobs_dir,
            state_dir,
            data_dir,
            templates_dir,
            reports_dir,
            http,
            token_env,
        } => mcp_run(
            jobs_dir,
            state_dir,
            data_dir,
            templates_dir,
            reports_dir,
            http,
            &token_env,
        ),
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

    let runner = ProcessRunner::new(exe, vec!["job".to_string(), "run".to_string()])
        .with_log_dir(state_dir.join("logs"));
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
        for ev in apply_controls(&mut scheduler, state_dir) {
            println!("{ev}");
        }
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

fn queue_control(verb: &str, id: &str, state_dir: &Path) -> ExitCode {
    if !is_kebab_id(id) {
        eprintln!("error: invalid job id '{id}': must be kebab-case");
        return ExitCode::FAILURE;
    }
    if let Err(err) = fs::create_dir_all(state_dir) {
        eprintln!("error: failed to create {}: {err}", state_dir.display());
        return ExitCode::FAILURE;
    }
    let ctrl_path = state_dir.join("controls.txt");
    let mut file = match OpenOptions::new()
        .create(true)
        .append(true)
        .open(&ctrl_path)
    {
        Ok(f) => f,
        Err(err) => {
            eprintln!("error: failed to open {}: {err}", ctrl_path.display());
            return ExitCode::FAILURE;
        }
    };
    if let Err(err) = writeln!(file, "{verb} {id}") {
        eprintln!("error: failed to write {}: {err}", ctrl_path.display());
        return ExitCode::FAILURE;
    }
    println!("{verb}: {id}");
    ExitCode::SUCCESS
}

fn queue_tail(id: &str, state_dir: &Path, lines: usize) -> ExitCode {
    let logs_dir = state_dir.join("logs");
    match tail_log(&logs_dir, id, lines) {
        Ok(out) => {
            for line in out {
                println!("{line}");
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn queue_status(state_dir: &Path) -> ExitCode {
    let running = match read_running(state_dir) {
        Ok(r) => r,
        Err(err) => {
            eprintln!("error: failed to read running jobs: {err}");
            return ExitCode::FAILURE;
        }
    };
    let state = match load_state_file(state_dir) {
        Ok(s) => s,
        Err(err) => {
            eprintln!("error: failed to read state: {err}");
            return ExitCode::FAILURE;
        }
    };
    if running.is_empty() && state.is_empty() {
        println!("no queue state");
        return ExitCode::SUCCESS;
    }
    for r in running {
        if r.paused {
            println!("running: {} (paused)", r.id);
        } else {
            println!("running: {}", r.id);
        }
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

fn load_valid_job(job_path: &Path) -> Result<Job, ExitCode> {
    let job = match Job::load(job_path) {
        Ok(job) => job,
        Err(err) => {
            eprintln!("error: {}: {err}", job_path.display());
            return Err(ExitCode::FAILURE);
        }
    };
    let errors = job.validate();
    if !errors.is_empty() {
        for msg in errors {
            eprintln!("error: {}: {msg}", job_path.display());
        }
        return Err(ExitCode::FAILURE);
    }
    Ok(job)
}

fn sibling_dir(jobs_dir: &Path, name: &str) -> PathBuf {
    match jobs_dir.parent().filter(|p| !p.as_os_str().is_empty()) {
        Some(parent) => parent.join(name),
        None => jobs_dir.join("..").join(name),
    }
}

fn mcp_run(
    jobs_dir: PathBuf,
    state_dir: PathBuf,
    data_dir: PathBuf,
    templates_dir: Option<PathBuf>,
    reports_dir: Option<PathBuf>,
    http: Option<String>,
    token_env: &str,
) -> ExitCode {
    let templates_dir = templates_dir.unwrap_or_else(|| sibling_dir(&jobs_dir, "templates"));
    let reports_dir = reports_dir.unwrap_or_else(|| sibling_dir(&jobs_dir, "reports"));
    let ctx = McpContext {
        jobs_dir,
        state_dir,
        data_dir,
        templates_dir,
        reports_dir,
    };

    if let Some(addr) = http {
        let token = match std::env::var(token_env) {
            Ok(val) if !val.is_empty() => val,
            _ => {
                eprintln!("error: missing MCP bearer token in environment variable {token_env}");
                return ExitCode::FAILURE;
            }
        };
        if let Err(err) = serve_http(&ctx, &addr, &token) {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
        return ExitCode::SUCCESS;
    }

    if let Err(err) = serve_stdio(&ctx) {
        eprintln!("error: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn frame_build(
    job_path: &Path,
    data_dir: &Path,
    graph: &[PathBuf],
    sample: Option<u32>,
) -> ExitCode {
    let Ok(job) = load_valid_job(job_path) else {
        return ExitCode::FAILURE;
    };

    let frame_dir = data_dir.join(&job.id).join("frame");
    if frame_dir.join("DONE").is_file() {
        println!("frame already done");
        return ExitCode::SUCCESS;
    }

    let (iter, source_name) = match build_frame_source(&job, data_dir, graph, sample) {
        Ok(res) => res,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    match write_frame(iter, &frame_dir, source_name) {
        Ok(summary) => {
            println!("rows={} parts={}", summary.rows, summary.parts);
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn frame_preview(
    job_path: &Path,
    data_dir: &Path,
    graph: &[PathBuf],
    sample: Option<u32>,
    n: usize,
) -> ExitCode {
    let Ok(job) = load_valid_job(job_path) else {
        return ExitCode::FAILURE;
    };

    let (iter, _) = match build_frame_source(&job, data_dir, graph, sample) {
        Ok(res) => res,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    for entry_res in iter.take(n) {
        match entry_res {
            Ok(entry) => {
                println!("{}\t{}", entry.host, entry.label.as_deref().unwrap_or(""));
            }
            Err(err) => {
                eprintln!("error: {err}");
                return ExitCode::FAILURE;
            }
        }
    }

    ExitCode::SUCCESS
}

fn dns_run(
    job_path: &Path,
    data_dir: &Path,
    concurrency: usize,
    qps: u32,
    resolvers: &[IpAddr],
) -> ExitCode {
    let Ok(job) = load_valid_job(job_path) else {
        return ExitCode::FAILURE;
    };

    if !job.stages.contains(&Stage::Dns) {
        eprintln!(
            "error: {}: job stages do not include dns",
            job_path.display()
        );
        return ExitCode::FAILURE;
    }

    let backend = match HickoryBackend::new(resolvers) {
        Ok(b) => b,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let opts = LimiterOptions {
        max_in_flight: concurrency,
        qps,
        ..LimiterOptions::default()
    };
    let limiter = match Limiter::new(backend, opts) {
        Ok(l) => Arc::new(l),
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("error: failed to build tokio runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    let frame_dir = data_dir.join(&job.id).join("frame");
    let out_dir = data_dir.join(&job.id).join("dns");
    let now = i64::try_from(now_unix_secs()).unwrap_or(i64::MAX);

    match rt.block_on(run_dns(
        limiter,
        &frame_dir,
        &out_dir,
        now,
        DEFAULT_CHUNK_SIZE,
    )) {
        Ok(summary) => {
            println!("rows={} parts={}", summary.rows, summary.parts);
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn tls_run(job_path: &Path, data_dir: &Path, concurrency: usize, qps: u32, port: u16) -> ExitCode {
    let Ok(job) = load_valid_job(job_path) else {
        return ExitCode::FAILURE;
    };

    if !job.stages.contains(&Stage::Tls) {
        eprintln!(
            "error: {}: job stages do not include tls",
            job_path.display()
        );
        return ExitCode::FAILURE;
    }

    let backend = match RustlsBackend::with_default_timeout() {
        Ok(b) => Arc::new(b),
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("error: failed to build tokio runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    let frame_dir = data_dir.join(&job.id).join("frame");
    let out_dir = data_dir.join(&job.id).join("tls");
    let now = i64::try_from(now_unix_secs()).unwrap_or(i64::MAX);
    let opts = TlsRunOptions {
        max_in_flight: concurrency,
        qps,
        port,
        ..TlsRunOptions::default()
    };

    match rt.block_on(run_tls(backend, &frame_dir, &out_dir, now, opts)) {
        Ok(summary) => {
            println!("rows={} parts={}", summary.rows, summary.parts);
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn crawl_run(job_path: &Path, data_dir: &Path, max_pages: usize) -> ExitCode {
    let Ok(job) = load_valid_job(job_path) else {
        return ExitCode::FAILURE;
    };

    if !job.stages.contains(&Stage::Homepage) && !job.stages.contains(&Stage::KeyPages) {
        eprintln!(
            "error: {}: job stages do not include homepage or key_pages",
            job_path.display()
        );
        return ExitCode::FAILURE;
    }

    #[cfg(not(feature = "shouting-toad"))]
    {
        let _ = (data_dir, max_pages);
        eprintln!("crawl is not available in this build: build with --features shouting-toad");
        ExitCode::from(2)
    }

    #[cfg(feature = "shouting-toad")]
    {
        let frame_dir = data_dir.join(&job.id).join("frame");
        let out_dir = data_dir.join(&job.id).join("crawl");
        let html_root = data_dir.join("html");
        let now = i64::try_from(now_unix_secs()).unwrap_or(i64::MAX);
        let opts = CrawlOptions {
            max_pages,
            ..CrawlOptions::default()
        };

        match run_crawl(
            &crate::st::StCrawl::from_env(),
            &frame_dir,
            &out_dir,
            &html_root,
            &opts,
            now,
        ) {
            Ok(summary) => {
                println!("rows={} parts={}", summary.rows, summary.parts);
                ExitCode::SUCCESS
            }
            Err(CrawlError::NotAvailable(msg)) => {
                eprintln!("{msg}");
                ExitCode::from(2)
            }
            Err(err) => {
                eprintln!("error: {err}");
                ExitCode::FAILURE
            }
        }
    }
}

fn history_run(job_path: &Path, data_dir: &Path, from_year: i32, to_year: i32) -> ExitCode {
    let Ok(job) = load_valid_job(job_path) else {
        return ExitCode::FAILURE;
    };

    if !job.stages.contains(&Stage::History) {
        eprintln!(
            "error: {}: job stages do not include history",
            job_path.display()
        );
        return ExitCode::FAILURE;
    }

    if let Err(err) = validate_year_range(from_year, to_year) {
        eprintln!("error: {err}");
        return ExitCode::FAILURE;
    }

    #[cfg(not(feature = "shouting-toad"))]
    {
        let _ = data_dir;
        eprintln!("history is not available in this build: build with --features shouting-toad");
        ExitCode::from(2)
    }

    #[cfg(feature = "shouting-toad")]
    {
        let frame_dir = data_dir.join(&job.id).join("frame");
        let out_dir = data_dir.join(&job.id).join("history");
        let html_root = data_dir.join("html");

        match run_history(
            &crate::st::StHistory::from_env(),
            &frame_dir,
            &out_dir,
            &html_root,
            from_year,
            to_year,
        ) {
            Ok(summary) => {
                println!("rows={} parts={}", summary.rows, summary.parts);
                ExitCode::SUCCESS
            }
            Err(HistoryError::NotAvailable(msg)) => {
                eprintln!("{msg}");
                ExitCode::from(2)
            }
            Err(err) => {
                eprintln!("error: {err}");
                ExitCode::FAILURE
            }
        }
    }
}

fn analyze_run(
    study_path: &Path,
    data_dir: &Path,
    out_dir: &Path,
    memory_limit: String,
    threads: usize,
) -> ExitCode {
    let study = match Study::load(study_path) {
        Ok(s) => s,
        Err(err) => {
            eprintln!("error: {}: {err}", study_path.display());
            return ExitCode::FAILURE;
        }
    };

    let study_dir = study_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let opts = AnalyzeOptions {
        memory_limit,
        threads,
        temp_dir: None,
    };

    match run_study(&study, study_dir, data_dir, out_dir, opts) {
        Ok(summaries) => {
            for summary in summaries {
                println!("{}: {} rows", summary.name, summary.rows);
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn parse_dataset_spec(spec: &str) -> Result<(&str, &str, StudyStage), String> {
    let Some((name, target)) = spec.split_once('=') else {
        return Err(format!(
            "invalid --dataset '{spec}': expected NAME=JOB/STAGE"
        ));
    };
    let Some((job, stage_str)) = target.split_once('/') else {
        return Err(format!(
            "invalid --dataset '{spec}': expected NAME=JOB/STAGE"
        ));
    };
    if !is_kebab_id(job) {
        return Err(format!("invalid job id '{job}' in --dataset '{spec}'"));
    }
    let Some(stage) = StudyStage::parse(stage_str) else {
        return Err(format!(
            "invalid stage '{stage_str}' in --dataset '{spec}': expected frame, dns, tls, or crawl"
        ));
    };
    Ok((name, job, stage))
}

fn analyze_query(data_dir: &Path, datasets: &[String], sql: &str, max_rows: usize) -> ExitCode {
    let mut parsed = Vec::with_capacity(datasets.len());
    for spec in datasets {
        match parse_dataset_spec(spec) {
            Ok(item) => parsed.push(item),
            Err(msg) => {
                eprintln!("error: {msg}");
                return ExitCode::FAILURE;
            }
        }
    }

    let opts = AnalyzeOptions {
        temp_dir: Some(data_dir.join("duckdb-spill")),
        ..AnalyzeOptions::default()
    };
    let analyzer = match Analyzer::open(opts) {
        Ok(a) => a,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    for (name, job, stage) in parsed {
        let ds_dir = data_dir.join(job).join(stage.as_str());
        if let Err(err) = analyzer.register(name, &ds_dir) {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    }

    if let Err(err) = analyzer.lock_down() {
        eprintln!("error: {err}");
        return ExitCode::FAILURE;
    }

    let table = match analyzer.query(sql, max_rows) {
        Ok(t) => t,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    if !table.columns.is_empty() {
        println!("{}", table.columns.join("\t"));
    }
    for row in &table.rows {
        println!("{}", row.join("\t"));
    }
    if table.truncated {
        eprintln!("truncated at {} rows", table.rows.len());
    }

    ExitCode::SUCCESS
}

fn report_build(report_path: &Path, analysis_dir: &Path, out_dir: &Path) -> ExitCode {
    let spec = match ReportSpec::load(report_path) {
        Ok(s) => s,
        Err(err) => {
            eprintln!("error: {}: {err}", report_path.display());
            return ExitCode::FAILURE;
        }
    };

    match build_report(&spec, analysis_dir, out_dir) {
        Ok(summary) => {
            for file in summary.files {
                println!("{}", out_dir.join(file).display());
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}
