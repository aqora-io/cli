use clap::Args;
use serde::Serialize;
use serde_json::json;

use super::common::{competition_spec, deadline_passed, print_json, CommandResult};
use crate::commands::GlobalArgs;

#[derive(Args, Debug, Serialize)]
pub struct Info {
    /// The competition's slug
    slug: String,
    /// Print machine-readable JSON
    #[arg(long)]
    json: bool,
}

impl Info {
    pub fn json(&self) -> bool {
        self.json
    }
}

pub async fn info(args: Info, global: GlobalArgs) -> CommandResult {
    let client = global.graphql_client().await?;
    let competition = competition_spec(&client, &args.slug).await?;

    if args.json {
        return print_json(&json!({
            "id": competition.id,
            "slug": competition.slug,
            "title": competition.title,
            "submissionDeadline": competition.submission_deadline,
            "deadlinePassed": deadline_passed(competition.submission_deadline),
            "maxSubmissionsPerDay": competition.max_submissions_per_day,
            "maxArtifactSize": competition.max_artifact_size,
            "artifacts": competition.artifacts,
            "metrics": competition.metrics,
            "competitor": competition.viewer_competitor.as_ref().map(|competitor| json!({
                "id": competitor.id,
                "username": competitor.username,
            })),
            "quota": competition.viewer_submission_quota,
        }));
    }

    println!("{} ({})", competition.title, competition.slug);
    match competition.submission_deadline {
        Some(deadline) if deadline_passed(Some(deadline)) => {
            println!("Deadline:  {} (passed)", deadline.to_rfc3339())
        }
        Some(deadline) => println!("Deadline:  {}", deadline.to_rfc3339()),
        None => println!("Deadline:  none"),
    }
    match &competition.viewer_competitor {
        Some(competitor) => println!("Competing as: {}", competitor.username),
        None => println!("Competing as: not a competitor (join the competition to submit)"),
    }
    match &competition.viewer_submission_quota {
        Some(quota) => {
            let resets = quota
                .resets_at
                .map(|at| format!(", next one frees up at {}", at.to_rfc3339()))
                .unwrap_or_default();
            println!(
                "Submissions left today: {} of {}{resets}",
                quota.remaining, quota.limit
            );
        }
        None => match competition.max_submissions_per_day {
            Some(limit) => println!("Daily limit: {limit} submissions"),
            None => println!("Daily limit: none"),
        },
    }
    println!(
        "Largest file: {} MiB",
        competition.max_artifact_size / (1024 * 1024)
    );

    println!();
    if competition.artifacts.is_empty() {
        println!("Artifacts: none");
    } else {
        println!("Artifacts:");
        let mut table = global.table();
        table.set_header(vec!["Name", "Content type", "Description"]);
        for artifact in &competition.artifacts {
            table.add_row(vec![
                artifact.name.clone(),
                artifact.content_type.clone(),
                artifact.description.clone().unwrap_or_default(),
            ]);
        }
        println!("{table}");
    }

    println!();
    if competition.metrics.is_empty() {
        println!("Metrics: none");
    } else {
        println!("Metrics:");
        let mut table = global.table();
        table.set_header(vec!["Name", "Kind", "Weight", "Description"]);
        for metric in &competition.metrics {
            table.add_row(vec![
                metric.name.clone(),
                enum_text(&metric.kind),
                metric
                    .weight
                    .map(|weight| weight.to_string())
                    .unwrap_or_else(|| "-".into()),
                metric.description.clone().unwrap_or_default(),
            ]);
        }
        println!("{table}");
    }

    if !competition.artifacts.is_empty() {
        let artifacts = competition
            .artifacts
            .iter()
            .map(|artifact| format!(" --artifact {}=PATH", artifact.name))
            .collect::<String>();
        println!();
        println!(
            "Submit with: aqora competition submit {}{artifacts}",
            competition.slug
        );
    }
    Ok(())
}

/// A GraphQL enum value, lowercased: `HIGHER_IS_BETTER` -> `higher is better`.
fn enum_text(value: &impl Serialize) -> String {
    serde_json::to_value(value)
        .ok()
        .and_then(|value| value.as_str().map(|s| s.to_lowercase().replace('_', " ")))
        .unwrap_or_default()
}
