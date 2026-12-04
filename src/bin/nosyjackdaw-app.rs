use std::process::ExitCode;

fn main() -> ExitCode {
    match nosyjackdaw::app::ui::run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}
