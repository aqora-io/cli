mod dataset_marimo;

use clap::Subcommand;
use serde::Serialize;

use crate::error::Result;

use super::GlobalArgs;

use dataset_marimo::{dataset_marimo, DatasetMarimo};

#[derive(Subcommand, Debug, Serialize)]
pub enum New {
    #[clap(hide = true)]
    DatasetMarimo(DatasetMarimo),
}

pub async fn new(args: New, global: GlobalArgs) -> Result<()> {
    match args {
        New::DatasetMarimo(args) => dataset_marimo(args, global).await,
    }
}
