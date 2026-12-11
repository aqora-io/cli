use clap::Args;
use graphql_client::GraphQLQuery;
use serde::Serialize;
use serde_json::{Map, Value};

use super::common::{
    competition_spec, print_json, result_cells, CommandResult, Failure, SubmissionView,
};
use crate::{commands::GlobalArgs, graphql_client::custom_scalars::*};

#[allow(clippy::upper_case_acronyms)]
type JSON = serde_json::Value;

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/competition_submissions.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug, Serialize"
)]
struct CompetitionSubmissions;

#[derive(Args, Debug, Serialize)]
pub struct Submissions {
    /// The competition's slug
    slug: String,
    /// How many submissions to list, newest first
    #[arg(short = 'n', long, default_value_t = 20)]
    limit: u32,
    /// List the highest scored first instead (unscored last)
    #[arg(long)]
    by_score: bool,
    /// Print machine-readable JSON
    #[arg(long)]
    json: bool,
}

impl Submissions {
    pub fn json(&self) -> bool {
        self.json
    }
}

pub async fn submissions(args: Submissions, global: GlobalArgs) -> CommandResult {
    let client = global.graphql_client().await?;
    let competition = competition_spec(&client, &args.slug).await?;
    let Some(competitor) = competition.viewer_competitor else {
        return Err(Failure::user(
            "NOT_A_COMPETITION_MEMBER",
            "You are not competing in this competition",
            "Join the competition on aqora first (or log in with `aqora login`).",
            Map::new(),
        ));
    };
    let nodes = client
        .send::<CompetitionSubmissions>(competition_submissions::Variables {
            slug: args.slug.clone(),
            entity_id: competitor.id,
            first: args.limit as i64,
            order: if args.by_score {
                competition_submissions::SubmissionOrder::SCORE
            } else {
                competition_submissions::SubmissionOrder::NEWEST
            },
        })
        .await?
        .competition_by_slug
        .map(|competition| competition.submissions.nodes)
        .unwrap_or_default();
    let submissions = nodes
        .iter()
        .map(SubmissionView::from_fields)
        .collect::<Result<Vec<_>, _>>()?;

    if args.json {
        return print_json(&Value::Array(
            submissions.iter().map(SubmissionView::to_json).collect(),
        ));
    }
    if submissions.is_empty() {
        println!("No submissions yet.");
        return Ok(());
    }
    let mut table = global.table();
    table.set_header(vec![
        "ID",
        "Submitted",
        "Result",
        "Score",
        "Metrics",
        "Message",
    ]);
    for submission in &submissions {
        let (status, metrics, message) = result_cells(submission);
        let message = match message.lines().next() {
            Some(first) if first.chars().count() > 60 || message.lines().count() > 1 => {
                format!("{}…", first.chars().take(60).collect::<String>())
            }
            Some(first) => first.to_string(),
            None => String::new(),
        };
        table.add_row(vec![
            submission.uuid(),
            submission
                .submitted_at
                .map(|at| at.to_rfc3339())
                .unwrap_or_else(|| "draft".into()),
            status,
            match (submission.score, submission.public_score) {
                (Some(score), _) => score.to_string(),
                (None, Some(public)) => format!("{public} (public)"),
                (None, None) => String::new(),
            },
            metrics,
            message,
        ]);
    }
    println!("{table}");
    Ok(())
}
