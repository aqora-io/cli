mod common;
mod info;
mod kit;
mod status;
mod submissions;
mod submit;

use clap::Subcommand;
use serde::Serialize;
use serde_json::json;

use crate::commands::GlobalArgs;
use crate::error::Result;

use common::interruptible;

use info::{info, Info};
use kit::{kit, Kit};
use status::{status, Status};
use submissions::{submissions, Submissions};
use submit::{submit, Submit};

#[derive(Subcommand, Debug, Serialize)]
pub enum Competition {
    /// Show what a competition asks of submissions: deadline, artifacts,
    /// metrics and how many submissions you have left today
    Info(Info),
    /// Download the competition's kit: its evaluator, to evaluate your
    /// submissions locally as aqora does, with an API key of yours
    Kit(Kit),
    /// Upload a submission's files (a directory, or each artifact) and
    /// submit them for evaluation
    Submit(Submit),
    /// List your submissions to a competition
    Submissions(Submissions),
    /// Show (or wait for) the evaluation of a submission
    Status(Status),
}

impl Competition {
    fn json(&self) -> bool {
        match self {
            Competition::Info(args) => args.json(),
            Competition::Kit(args) => args.json(),
            Competition::Submit(args) => args.json(),
            Competition::Submissions(args) => args.json(),
            Competition::Status(args) => args.json(),
        }
    }
}

pub async fn competition(args: Competition, global: GlobalArgs) -> Result<()> {
    let json = args.json();
    let result = match args {
        Competition::Info(args) => interruptible(info(args, global)).await,
        Competition::Kit(args) => interruptible(kit(args, global)).await,
        // Handles interrupts itself, to delete its draft.
        Competition::Submit(args) => submit(args, global).await,
        Competition::Submissions(args) => interruptible(submissions(args, global)).await,
        Competition::Status(args) => interruptible(status(args, global)).await,
    };
    result.map_err(|failure| {
        if json {
            println!(
                "{}",
                serde_json::to_string_pretty(&json!({ "error": failure.details }))
                    .unwrap_or_default()
            );
        }
        *failure.error
    })
}
