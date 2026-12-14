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
use crate::job::{FrameSource, Job, Stage};
use crate::mcp::transport::{serve_http, serve_stdio, DEFAULT_HTTP_ADDR};
use crate::mcp::McpContext;
use crate::queue::sched::{apply_controls, load_state_file, read_running, Limits, Scheduler};
use crate::queue::thermal::SysfsThermal;
use crate::queue::units::{job_service, queue_service};
use crate::queue::{tail_log, ProcessRunner};
use crate::report::build_report;
use crate::report::spec::ReportSpec;
use crate::tls::{run_tls, RustlsBackend, TlsRunOptions};

const DEFAULT_DNS_CONCURRENCY: usize = 32;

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
    /// Classify stored homepages with regex rules (re-run after every rule fix, no re-crawl).
    Classify {
        /// Classify subcommand to run.
        #[command(subcommand)]
        command: ClassifyCommands,
    },
    /// Precision hand checks: draw samples per class, then score them against a pass mark.
    Handcheck {
        /// Hand-check subcommand to run.
        #[command(subcommand)]
        command: HandcheckCommands,
    },
    /// Sort URLs into alive, parked, gone, blocked, error or temp_fail from ShoutingToad list
    /// output (internal.csv), following redirects through the same files.
    Linkstate {
        /// ShoutingToad internal.csv files (repeatable).
        #[arg(long = "internal", value_name = "CSV", required = true)]
        internal: Vec<PathBuf>,
        /// Directory for the link-state dataset (url, final_url, state, status_code, reason).
        #[arg(long, value_name = "DIR")]
        out: PathBuf,
        /// URLs to report, one per line (default: every address in the files).
        #[arg(long, value_name = "FILE")]
        urls: Option<PathBuf>,
        /// URL ending that must be served as plain text, such as .txt for llms.txt (repeatable).
        #[arg(long = "text-only-suffix", value_name = "SUFFIX")]
        text_only_suffix: Vec<String>,
    },
    /// Take snapshots of data that lives in a git repository.
    Snapshot {
        /// Snapshot subcommand to run.
        #[command(subcommand)]
        command: SnapshotCommands,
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
        /// Base directory where job datasets are stored.
        #[arg(long, default_value = "data", value_name = "DIR")]
        data_dir: PathBuf,
        /// Poll interval in seconds.
        #[arg(long, default_value_t = 30, value_name = "SECS")]
        interval: u64,
        /// Run a single scheduler tick and exit.
        #[arg(long)]
        once: bool,
        /// Optional exclusive lock file held while a heavy job runs (ignored on Windows).
        #[arg(long, value_name = "FILE")]
        heavy_lock: Option<PathBuf>,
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
        /// Base directory where job datasets are stored.
        #[arg(long, default_value = "data", value_name = "DIR")]
        data_dir: String,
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
    /// Run a job's stages in order (what the queue starts). A scheduled job writes a dated wave
    /// over its frozen frame; a missing gate file stops before the gated stage with exit code 3.
    Run {
        /// Path to the job TOML file.
        #[arg(value_name = "JOB")]
        job: PathBuf,
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR", default_value = "data")]
        data_dir: PathBuf,
        /// Skip the run (exit 0) when the data disk has less free space than this, in GB.
        #[arg(long, value_name = "GB", default_value_t = 40.0)]
        min_free_gb: f64,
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
        /// Maximum number of concurrent in-flight DNS queries (default 32: local resolvers fail above this).
        #[arg(long, default_value_t = DEFAULT_DNS_CONCURRENCY, value_name = "N")]
        concurrency: usize,
        /// Maximum number of DNS queries per second.
        #[arg(long, default_value_t = 100, value_name = "N")]
        qps: u32,
        /// Upstream DNS resolver IP address (repeatable).
        #[arg(long = "resolver", value_name = "IP")]
        resolver: Vec<IpAddr>,
    },
}

/// Subcommands under `nosyjackdaw classify`.
#[derive(Debug, Subcommand)]
pub enum ClassifyCommands {
    /// Classify every stored homepage of a job's crawl into `<job>/classify`.
    Run {
        /// Path to the job TOML file.
        #[arg(value_name = "JOB")]
        job: PathBuf,
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Rules TOML (common_not, parked, [[class]] page / not / need / siblings).
        #[arg(long, value_name = "FILE")]
        rules: PathBuf,
        /// Read homepages from ShoutingToad crawl files (.shoutingtoad, .ndjson, .ndjson.gz)
        /// instead of the job's crawl; sites are keyed by registered domain (repeatable).
        #[arg(long = "from-shoutingtoad", value_name = "FILE")]
        from_shoutingtoad: Vec<PathBuf>,
    },
}

/// Subcommands under `nosyjackdaw snapshot`.
#[derive(Debug, Subcommand)]
pub enum SnapshotCommands {
    /// Save some files of a git repository as they were at the end of each month, one tar per
    /// month, plus snapshots.csv. Months already saved are skipped.
    Git {
        /// Repository URL or local path (cloned once, bare, into DIR/repo.git).
        #[arg(long, value_name = "URL_OR_PATH")]
        repo: String,
        /// File or folder to keep (repeatable).
        #[arg(long = "path", value_name = "PATH", required = true)]
        paths: Vec<String>,
        /// First month, YYYY-MM.
        #[arg(long, value_name = "YYYY-MM")]
        from: String,
        /// Last month, YYYY-MM.
        #[arg(long, value_name = "YYYY-MM")]
        to: String,
        /// Output directory.
        #[arg(long, value_name = "DIR")]
        out: PathBuf,
        /// Branch to follow (default: the repository's default branch).
        #[arg(long, value_name = "NAME")]
        branch: Option<String>,
    },
}

/// Subcommands under `nosyjackdaw handcheck`.
#[derive(Debug, Subcommand)]
pub enum HandcheckCommands {
    /// Draw up to N confirmed sites per class into a CSV to judge (fill `correct` with y or n).
    Draw {
        /// Path to the job TOML file.
        #[arg(value_name = "JOB")]
        job: PathBuf,
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Sites per class.
        #[arg(long, default_value_t = 25)]
        n: usize,
        /// Seed; use a new one for each later draw (2026, 2027, 2028).
        #[arg(long)]
        seed: u64,
        /// Earlier check CSVs whose sites are left out (repeatable).
        #[arg(long = "exclude", value_name = "CSV")]
        exclude: Vec<PathBuf>,
        /// Text files of sites already judged, one URL or host per line, left out (repeatable).
        #[arg(long = "exclude-list", value_name = "FILE")]
        exclude_list: Vec<PathBuf>,
        /// Write every site of this class instead of a sample, for a full hand check of rules
        /// that never reached the pass mark (repeatable).
        #[arg(long = "full", value_name = "CLASS")]
        full: Vec<String>,
        /// CSV to write.
        #[arg(long, value_name = "CSV")]
        out: PathBuf,
    },
    /// Score judged CSVs (the last file holding a class decides); writes the job's gate file when
    /// every class passes, else exits 1.
    Score {
        /// Path to the job TOML file.
        #[arg(value_name = "JOB")]
        job: PathBuf,
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Judged check CSVs, oldest first (repeatable).
        #[arg(long = "check", value_name = "CSV", required = true)]
        checks: Vec<PathBuf>,
        /// Correct items needed out of every `of`.
        #[arg(long, default_value_t = 22)]
        pass: usize,
        /// Sample size the pass mark refers to.
        #[arg(long, default_value_t = 25)]
        of: usize,
    },
    /// Write the confirmed set (`<job>/confirmed`: host, url, class) before the panel is frozen:
    /// every classified site except those a check judged wrong (the last file judging a site
    /// decides).
    Apply {
        /// Path to the job TOML file.
        #[arg(value_name = "JOB")]
        job: PathBuf,
        /// Base directory where job datasets are stored.
        #[arg(long, value_name = "DIR")]
        data_dir: PathBuf,
        /// Judged check CSVs (columns class or industry, host or site, correct), oldest first.
        #[arg(long = "verdict", value_name = "CSV", required = true)]
        verdicts: Vec<PathBuf>,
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
        /// Dataset binding in NAME=JOB/STAGE form, or NAME=JOB@YYYY-MM-DD/STAGE for one wave (repeatable).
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
            JobCommands::Run {
                job,
                data_dir,
                min_free_gb,
            } => job_run(&job, &data_dir, min_free_gb),
        },
        Commands::Queue { command } => match command {
            QueueCommands::Run {
                jobs_dir,
                state_dir,
                data_dir,
                interval,
                once,
                heavy_lock,
            } => queue_run(&jobs_dir, &state_dir, &data_dir, interval, once, heavy_lock),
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
                data_dir,
                out_dir,
            } => queue_units(&exe, &jobs_dir, &state_dir, &data_dir, &out_dir),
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
        Commands::Classify { command } => match command {
            ClassifyCommands::Run {
                job,
                data_dir,
                rules,
                from_shoutingtoad,
            } => classify_run(&job, &data_dir, &rules, &from_shoutingtoad),
        },
        Commands::Handcheck { command } => match command {
            HandcheckCommands::Draw {
                job,
                data_dir,
                n,
                seed,
                exclude,
                exclude_list,
                full,
                out,
            } => handcheck_draw(
                &job,
                &data_dir,
                n,
                seed,
                &exclude,
                &exclude_list,
                &full,
                &out,
            ),
            HandcheckCommands::Score {
                job,
                data_dir,
                checks,
                pass,
                of,
            } => handcheck_score(&job, &data_dir, &checks, pass, of),
            HandcheckCommands::Apply {
                job,
                data_dir,
                verdicts,
            } => handcheck_apply(&job, &data_dir, &verdicts),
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
        Commands::Linkstate {
            internal,
            out,
            urls,
            text_only_suffix,
        } => {
            let files: Vec<&Path> = internal.iter().map(PathBuf::as_path).collect();
            match crate::linkstate::run_linkstate(&files, urls.as_deref(), &text_only_suffix, &out)
            {
                Ok((sum, counts)) => {
                    for (state, n) in counts {
                        println!("{state}\t{n}");
                    }
                    println!("rows={} into {}", sum.rows, out.display());
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Snapshot {
            command:
                SnapshotCommands::Git {
                    repo,
                    paths,
                    from,
                    to,
                    out,
                    branch,
                },
        } => {
            match crate::snapshot::snapshot_git(&repo, &paths, &from, &to, branch.as_deref(), &out)
            {
                Ok(snaps) => {
                    for s in &snaps {
                        let note = if s.new { "saved" } else { "already saved" };
                        println!(
                            "{}\t{}\t{}\t{note}",
                            s.month,
                            &s.commit[..12.min(s.commit.len())],
                            s.date
                        );
                    }
                    println!("{} months into {}", snaps.len(), out.display());
                    ExitCode::SUCCESS
                }
                Err(err) => {
                    eprintln!("error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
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

fn queue_run(
    jobs_dir: &Path,
    state_dir: &Path,
    data_dir: &Path,
    interval: u64,
    once: bool,
    heavy_lock: Option<PathBuf>,
) -> ExitCode {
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

    let runner = ProcessRunner::new(
        exe,
        vec![
            "job".to_string(),
            "run".to_string(),
            "--data-dir".to_string(),
            data_dir.to_string_lossy().into_owned(),
        ],
    )
    .with_log_dir(state_dir.join("logs"));
    let mut scheduler =
        match Scheduler::new(SysfsThermal::default(), runner, Limits::default(), jobs) {
            Ok(s) => s.with_heavy_lock(heavy_lock),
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
        if let Some(why) = &st.waiting {
            println!("WAITING ON A HUMAN: {id} ({why})");
        }
        let started = st
            .last_started
            .map_or_else(|| "never".to_string(), crate::wave::utc_datetime);
        let finished = st
            .last_finished
            .map_or_else(|| "never".to_string(), crate::wave::utc_datetime);
        let outcome = match st.last_ok {
            Some(true) => ", ok",
            Some(false) => ", failed",
            None => "",
        };
        println!("{id}: last started {started}, finished {finished}{outcome}");
    }
    ExitCode::SUCCESS
}

fn queue_units(
    exe: &str,
    jobs_dir: &str,
    state_dir: &str,
    data_dir: &str,
    out_dir: &Path,
) -> ExitCode {
    if let Err(err) = fs::create_dir_all(out_dir) {
        eprintln!("error: failed to create {}: {err}", out_dir.display());
        return ExitCode::FAILURE;
    }
    let queue_path = out_dir.join("nosyjackdaw-queue.service");
    let job_path = out_dir.join("nosyjackdaw-job@.service");

    if let Err(err) = fs::write(
        &queue_path,
        queue_service(exe, jobs_dir, state_dir, data_dir),
    ) {
        eprintln!("error: failed to write {}: {err}", queue_path.display());
        return ExitCode::FAILURE;
    }
    if let Err(err) = fs::write(&job_path, job_service(exe, jobs_dir, data_dir)) {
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

fn job_run(job_path: &Path, data_dir: &Path, min_free_gb: f64) -> ExitCode {
    let Ok(job) = load_valid_job(job_path) else {
        return ExitCode::FAILURE;
    };
    if let Some(free) = crate::wave::free_disk_gb(data_dir)
        .or_else(|| data_dir.parent().and_then(crate::wave::free_disk_gb))
    {
        if free < min_free_gb {
            println!(
                "skipped: {free:.1} GB free, under the {min_free_gb} GB floor ({})",
                job.id
            );
            return ExitCode::SUCCESS;
        }
    }
    if let Some(wave) = crate::wave::current_wave(&job) {
        println!(
            "wave {wave} (frame frozen at {})",
            data_dir.join(&job.id).join("frame").display()
        );
    }
    let mut code = frame_build(job_path, data_dir, &[], None);
    let mut crawled = false;
    for stage in job.stages.iter().skip(1) {
        if code != ExitCode::SUCCESS {
            return code;
        }
        if let Some(gate) = job.gate.as_ref().filter(|g| g.before == *stage) {
            let file = data_dir.join(&gate.file);
            if !file.exists() {
                println!(
                    "WAITING ON A HUMAN: {} stops before {stage:?} until {} exists",
                    job.id,
                    file.display()
                );
                return ExitCode::from(crate::queue::sched::EXIT_WAITING as u8);
            }
        }
        code = match stage {
            Stage::Frame => ExitCode::SUCCESS,
            Stage::Dns => dns_run(job_path, data_dir, DEFAULT_DNS_CONCURRENCY, 100, &[]),
            Stage::Tls => tls_run(job_path, data_dir, 20, 20, 443),
            Stage::Homepage | Stage::KeyPages if !crawled => {
                crawled = true;
                let pages = if job.stages.contains(&Stage::KeyPages) {
                    5
                } else {
                    1
                };
                crawl_run(job_path, data_dir, pages)
            }
            Stage::Homepage | Stage::KeyPages => ExitCode::SUCCESS,
            Stage::History | Stage::Analyze | Stage::Report => {
                println!("{stage:?}: run it on its own (history run, analyze run, report)");
                ExitCode::SUCCESS
            }
        };
    }
    code
}

fn classify_run(job_path: &Path, data_dir: &Path, rules_path: &Path, st: &[PathBuf]) -> ExitCode {
    let Ok(job) = load_valid_job(job_path) else {
        return ExitCode::FAILURE;
    };
    let rules = match crate::classify::Rules::load(rules_path) {
        Ok(r) => r,
        Err(err) => {
            eprintln!("error: {}: {err}", rules_path.display());
            return ExitCode::FAILURE;
        }
    };
    let frame = data_dir.join(&job.id).join("frame");
    let out = crate::wave::stage_dir(data_dir, &job, "classify");
    let res = if st.is_empty() {
        crate::classify::run_classify(
            &rules,
            &frame,
            &crate::wave::stage_dir(data_dir, &job, "crawl"),
            &data_dir.join("html"),
            &out,
        )
    } else {
        let files: Vec<&Path> = st.iter().map(PathBuf::as_path).collect();
        crate::classify::run_classify_st(&rules, &frame, &files, &out)
    };
    match res {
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

#[allow(clippy::too_many_arguments)]
fn handcheck_draw(
    job_path: &Path,
    data_dir: &Path,
    n: usize,
    seed: u64,
    exclude: &[PathBuf],
    exclude_list: &[PathBuf],
    full: &[String],
    out: &Path,
) -> ExitCode {
    let Ok(job) = load_valid_job(job_path) else {
        return ExitCode::FAILURE;
    };
    let files: Vec<&Path> = exclude.iter().map(PathBuf::as_path).collect();
    let lists: Vec<&Path> = exclude_list.iter().map(PathBuf::as_path).collect();
    let full = full.iter().cloned().collect();
    let res = crate::handcheck::judged_hosts(&files).and_then(|mut judged| {
        judged.extend(crate::handcheck::listed_sites(&lists)?);
        crate::handcheck::draw(
            &crate::wave::stage_dir(data_dir, &job, "classify"),
            n,
            seed,
            &judged,
            &full,
            out,
        )
    });
    match res {
        Ok(rows) => {
            println!("drew {rows} rows (seed {seed}) into {}", out.display());
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn handcheck_apply(job_path: &Path, data_dir: &Path, verdicts: &[PathBuf]) -> ExitCode {
    let Ok(job) = load_valid_job(job_path) else {
        return ExitCode::FAILURE;
    };
    let files: Vec<&Path> = verdicts.iter().map(PathBuf::as_path).collect();
    let out = crate::wave::stage_dir(data_dir, &job, "confirmed");
    match crate::handcheck::apply(
        &crate::wave::stage_dir(data_dir, &job, "classify"),
        &files,
        &out,
    ) {
        Ok((kept, dropped)) => {
            println!(
                "confirmed={kept} dropped_as_wrong={dropped} into {}",
                out.display()
            );
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn handcheck_score(
    job_path: &Path,
    data_dir: &Path,
    checks: &[PathBuf],
    pass: usize,
    of: usize,
) -> ExitCode {
    let Ok(job) = load_valid_job(job_path) else {
        return ExitCode::FAILURE;
    };
    let files: Vec<&Path> = checks.iter().map(PathBuf::as_path).collect();
    let scores = crate::handcheck::classes_in(&crate::wave::stage_dir(data_dir, &job, "classify"))
        .and_then(|classes| crate::handcheck::score(&classes, &files, pass, of));
    let scores = match scores {
        Ok(s) => s,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };
    let mut summary = String::new();
    for s in &scores {
        let verdict = if s.passed() {
            "pass"
        } else if s.judged < s.drawn || s.drawn == 0 {
            "open"
        } else {
            "FAIL"
        };
        summary += &format!(
            "{}\t{}/{} judged\t{} correct (need {})\t{verdict}\n",
            s.class, s.judged, s.drawn, s.correct, s.needed
        );
    }
    print!("{summary}");
    // Classes judged in the files but with no confirmed site in this classify run: shown, not
    // gating (a rule since removed, or checks drawn from a larger run).
    let known: Vec<&String> = scores.iter().map(|s| &s.class).collect();
    let extra = crate::handcheck::check_classes(&files)
        .map(|c| {
            c.into_iter()
                .filter(|c| !known.contains(&c))
                .collect::<Vec<_>>()
        })
        .and_then(|c| crate::handcheck::score(&c, &files, pass, of));
    for s in extra.unwrap_or_default() {
        let verdict = if s.passed() { "pass" } else { "FAIL" };
        println!(
            "{}\t{}/{} judged\t{} correct (need {})\t{verdict} (not in this classify run, not gating)",
            s.class, s.judged, s.drawn, s.correct, s.needed
        );
    }
    let open = scores.iter().filter(|s| !s.passed()).count();
    if open > 0 {
        println!("{open} of {} classes not passed yet", scores.len());
        return ExitCode::FAILURE;
    }
    if let Some(gate) = &job.gate {
        let file = data_dir.join(&gate.file);
        if let Err(err) = fs::write(&file, &summary) {
            eprintln!("error: {}: {err}", file.display());
            return ExitCode::FAILURE;
        }
        println!(
            "all {} classes passed: gate opened ({})",
            scores.len(),
            file.display()
        );
    } else {
        println!("all {} classes passed", scores.len());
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

    let skipped_path = data_dir.join(&job.id).join("osm-skipped.txt");
    let skipped_before = if job.frame.source == FrameSource::Osm {
        count_lines(&skipped_path)
    } else {
        0
    };

    match write_frame(iter, &frame_dir, source_name) {
        Ok(summary) => {
            if job.frame.source == FrameSource::Osm {
                let skipped_now = count_lines(&skipped_path).saturating_sub(skipped_before);
                println!(
                    "rows={} parts={} osm_skipped={skipped_now}",
                    summary.rows, summary.parts
                );
            } else if job.frame.source == FrameSource::ListApi {
                let capped = count_lines(&data_dir.join(&job.id).join("list-api-capped.txt"));
                println!(
                    "rows={} parts={} list_api_capped={capped}",
                    summary.rows, summary.parts
                );
            } else {
                println!("rows={} parts={}", summary.rows, summary.parts);
            }
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn count_lines(path: &Path) -> usize {
    fs::read_to_string(path)
        .map(|s| s.lines().count())
        .unwrap_or(0)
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
    let out_dir = crate::wave::stage_dir(data_dir, &job, "dns");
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
    let out_dir = crate::wave::stage_dir(data_dir, &job, "tls");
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
        let out_dir = crate::wave::stage_dir(data_dir, &job, "crawl");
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
        let out_dir = crate::wave::stage_dir(data_dir, &job, "history");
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

type DatasetSpec<'a> = (&'a str, &'a str, Option<&'a str>, StudyStage);

fn parse_dataset_spec(spec: &str) -> Result<DatasetSpec<'_>, String> {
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
    let (job, wave) = match job.split_once('@') {
        Some((j, w)) if crate::wave::is_wave(w) => (j, Some(w)),
        Some(_) => {
            return Err(format!(
                "invalid wave in --dataset '{spec}': expected JOB@YYYY-MM-DD"
            ))
        }
        None => (job, None),
    };
    if !is_kebab_id(job) {
        return Err(format!("invalid job id '{job}' in --dataset '{spec}'"));
    }
    let Some(stage) = StudyStage::parse(stage_str) else {
        return Err(format!(
            "invalid stage '{stage_str}' in --dataset '{spec}': expected frame, dns, tls, crawl, history, classify or confirmed"
        ));
    };
    Ok((name, job, wave, stage))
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

    for (name, job, wave, stage) in parsed {
        let ds_dir = crate::wave::resolve_stage_dir(data_dir, job, wave, stage.as_str());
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_defaults_and_history_dataset_spec() {
        let q = Cli::try_parse_from([
            "nosyjackdaw",
            "queue",
            "run",
            "--jobs-dir",
            "jobs",
            "--state-dir",
            "state",
        ])
        .unwrap();
        match q.command {
            Commands::Queue {
                command: QueueCommands::Run { data_dir, .. },
            } => assert_eq!(data_dir, PathBuf::from("data")),
            other => panic!("unexpected command: {other:?}"),
        }

        let d = Cli::try_parse_from([
            "nosyjackdaw",
            "dns",
            "run",
            "job.toml",
            "--data-dir",
            "data",
        ])
        .unwrap();
        match d.command {
            Commands::Dns {
                command: DnsCommands::Run { concurrency, .. },
            } => assert_eq!(concurrency, DEFAULT_DNS_CONCURRENCY),
            other => panic!("unexpected command: {other:?}"),
        }

        let (_, job, wave, stage) = parse_dataset_spec("h=my-job/history").unwrap();
        assert_eq!(job, "my-job");
        assert_eq!(wave, None);
        assert_eq!(stage, StudyStage::History);
    }
}
