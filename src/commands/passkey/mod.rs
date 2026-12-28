#[cfg(not(windows))]
mod ctap;
mod error;
mod list;
mod new;
#[cfg(not(windows))]
mod prompt;
#[cfg(windows)]
mod windows;

use clap::Subcommand;
use serde::Serialize;

use crate::{commands::GlobalArgs, error::Result};

use list::{list, List};
use new::{new, New};

#[derive(Subcommand, Debug, Serialize)]
pub enum Passkey {
    New(New),
    List(List),
}

pub async fn passkey(args: Passkey, global: GlobalArgs) -> Result<()> {
    match args {
        Passkey::New(args) => new(args, global).await,
        Passkey::List(args) => list(args, global).await,
    }
}
