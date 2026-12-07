use std::time::Duration;

use clap::Args;
use serde::Serialize;

use super::common::{
    get_submission, parse_submission_id, print_json, print_submission, wait_until_settled,
    CommandResult,
};
use crate::commands::GlobalArgs;

#[derive(Args, Debug, Serialize)]
pub struct Status {
    /// The submission, as a UUID or a global node id
    id: String,
    /// Wait until the submission is evaluated
    #[arg(long)]
    wait: bool,
    /// Stop waiting after this many seconds
    #[arg(long, requires = "wait", value_name = "SECONDS")]
    timeout: Option<u64>,
    /// Print machine-readable JSON
    #[arg(long)]
    json: bool,
}

impl Status {
    pub fn json(&self) -> bool {
        self.json
    }
}

pub async fn status(args: Status, global: GlobalArgs) -> CommandResult {
    let id = parse_submission_id(&args.id)?;
    let client = global.graphql_client().await?;
    let mut submission = get_submission(&client, &id).await?;
    if args.wait {
        submission = wait_until_settled(
            &client,
            &global,
            submission,
            args.timeout.map(Duration::from_secs),
            args.json,
        )
        .await?;
    }
    if args.json {
        print_json(&submission.to_json())
    } else {
        print_submission(&submission);
        Ok(())
    }
}
