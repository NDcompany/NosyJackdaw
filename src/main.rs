use std::process::ExitCode;

use clap::Parser;
use nosyjackdaw::cli::{self, Cli};

fn main() -> ExitCode {
    let parsed = Cli::parse();
    cli::run(parsed)
}
