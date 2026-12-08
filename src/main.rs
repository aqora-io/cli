use std::process::ExitCode;

fn main() -> ExitCode {
    let _sentry = aqora_cli::sentry::setup();
    pyo3::Python::initialize();
    let program_path = std::env::current_exe().expect("cannot query current exe");
    aqora_cli::run(std::env::args_os(), program_path).into()
}
