use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::OnceLock;

use clap::Parser;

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
    let mut cli = Cli::parse_from(args);

    cli.global.program_path = program_path.into();

    let tokio = tokio_runtime();
    pyo3_async_runtimes::tokio::init_with_runtime(tokio).unwrap();
    let success = tokio.block_on(async { cli.run().await });
    if success {
        0
    } else {
        1
    }
}
