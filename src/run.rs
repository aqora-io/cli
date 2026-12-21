use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::OnceLock;

use clap::{parser::ValueSource, CommandFactory, FromArgMatches};

use crate::commands::Cli;

static TOKIO: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

pub(crate) fn tokio_runtime() -> &'static tokio::runtime::Runtime {
    TOKIO.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
    })
}

pub fn run<I, T>(args: I, program_path: impl Into<PathBuf>) -> u8
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let mut command = Cli::command();
    let matches = command.clone().get_matches_from(args);
    let mut cli =
        Cli::from_arg_matches(&matches).unwrap_or_else(|err| err.format(&mut command).exit());

    cli.global.program_path = program_path.into();
    // The url given on the command line or in the environment wins over
    // `.env`'s: only the default doesn't.
    let url_given = !matches!(
        matches.value_source("url"),
        None | Some(ValueSource::DefaultValue)
    );
    cli.global.apply_dotenv(url_given);

    let tokio = tokio_runtime();
    pyo3_async_runtimes::tokio::init_with_runtime(tokio).unwrap();
    let success = tokio.block_on(async { cli.run().await });
    if success {
        0
    } else {
        1
    }
}
