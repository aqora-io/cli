mod credential;
mod setup;

use clap::Subcommand;
use serde::Serialize;

use crate::{commands::GlobalArgs, error::Result};

#[derive(Subcommand, Debug, Serialize)]
pub enum Git {
    /// Used by git(1) to attach auth tokens to requests
    Credential(credential::Credential),
    /// Configure Git with Aqora credential helper
    Setup(setup::Setup),
}

pub async fn git(args: Git, global: GlobalArgs) -> Result<()> {
    match args {
        Git::Credential(args) => credential::credential(args, global).await,
        Git::Setup(args) => setup::setup(args, global).await,
    }
}
