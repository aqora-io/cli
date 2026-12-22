mod list;
mod new;

use clap::Subcommand;
use serde::Serialize;

use crate::{commands::GlobalArgs, error::Result};

use new::{new, New};

#[derive(Subcommand, Debug, Serialize)]
pub enum Passkey {
    New(New),
}

pub async fn passkey(args: Passkey, global: GlobalArgs) -> Result<()> {
    match args {
        Passkey::New(args) => new(args, global).await,
    }
}
