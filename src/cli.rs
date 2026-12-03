//! Command-line interface for NosyJackdaw.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

use crate::job::Job;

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
