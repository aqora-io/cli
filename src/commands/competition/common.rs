use std::time::Duration;

use chrono::Utc;
use graphql_client::GraphQLQuery;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::{
    commands::GlobalArgs,
    error::{self, Error},
    graphql_client::{custom_scalars::*, GraphQLClient, GraphQLError},
    id::{Id, NodeType},
};

#[allow(clippy::upper_case_acronyms)]
pub type JSON = serde_json::Value;

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/competition_submission_spec.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug, Serialize"
)]
pub struct CompetitionSubmissionSpec;

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/submission_status.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug, Serialize"
)]
pub struct SubmissionStatus;

/// A command failure: the error shown to people, and its JSON form for
/// `--json` (with the platform's error `code` and details when it gave any).
#[derive(Debug)]
pub struct Failure {
    pub error: Box<Error>,
    pub details: Box<Value>,
}

impl Failure {
    pub fn new(error: Error, code: Option<&str>, extra: Map<String, Value>) -> Self {
        let mut details = Map::new();
        details.insert("message".into(), Value::String(error.description()));
        if let Some(code) = code {
            details.insert("code".into(), Value::String(code.into()));
        }
        details.extend(extra);
        Self {
            error: Box::new(error),
            details: Box::new(Value::Object(details)),
        }
    }

    pub fn user(code: &str, message: &str, advice: &str, extra: Map<String, Value>) -> Self {
        Self::new(error::user(message, advice), Some(code), extra)
    }
}

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self::new(error, None, Map::new())
    }
}

impl From<std::io::Error> for Failure {
    fn from(error: std::io::Error) -> Self {
        Error::from(error).into()
    }
}

fn extension_str<'a>(extensions: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    extensions.get(key).and_then(Value::as_str)
}

/// A platform error, with advice for the codes a contestant can act on.
impl From<GraphQLError> for Failure {
    fn from(error: GraphQLError) -> Self {
        let GraphQLError::Response(errors) = &error else {
            return Error::from(error).into();
        };
        let Some(first) = errors.first() else {
            return Error::from(error).into();
        };
        let extensions: Map<String, Value> = first
            .extensions
            .as_ref()
            .map(|extensions| {
                extensions
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect()
            })
            .unwrap_or_default();
        let Some(code) = extension_str(&extensions, "code").map(str::to_string) else {
            return Error::from(error).into();
        };
        let message = first.message.clone();
        let advice = match code.as_str() {
            "SUBMISSION_DEADLINE_PASSED" => {
                "The competition no longer accepts submissions.".to_string()
            }
            "SUBMISSION_LIMIT_REACHED" => match extension_str(&extensions, "resetsAt") {
                Some(resets_at) => format!("Submit again after {resets_at}."),
                None => "Submit again tomorrow.".to_string(),
            },
            "MISSING_SUBMISSION_ARTIFACTS" | "UNKNOWN_COMPETITION_ARTIFACT" => {
                "Pass every artifact listed by `aqora competition info <slug>` with --artifact NAME=PATH.".to_string()
            }
            "NOT_A_COMPETITION_MEMBER" => {
                "Join the competition on aqora first.".to_string()
            }
            "COMPETITION_RULES_NOT_ACCEPTED" => {
                "Accept the competition's latest rules on aqora first.".to_string()
            }
            "SUBMISSION_ARTIFACT_EMPTY" => "Artifacts can't be empty files.".to_string(),
            _ => "Check your arguments and try again.".to_string(),
        };
        let mut extra = extensions;
        extra.remove("code");
        Failure::new(error::user(&message, &advice), Some(&code), extra)
    }
}

pub type CommandResult<T = ()> = std::result::Result<T, Failure>;

pub fn print_json(value: &impl Serialize) -> CommandResult {
    println!(
        "{}",
        serde_json::to_string_pretty(value).map_err(Error::from)?
    );
    Ok(())
}

/// The competition `slug`, or a `COMPETITION_NOT_FOUND` failure.
pub async fn competition_spec(
    client: &GraphQLClient,
    slug: &str,
) -> CommandResult<competition_submission_spec::CompetitionSubmissionSpecCompetitionBySlug> {
    client
        .send::<CompetitionSubmissionSpec>(competition_submission_spec::Variables {
            slug: slug.to_string(),
        })
        .await?
        .competition_by_slug
        .ok_or_else(|| {
            Failure::user(
                "COMPETITION_NOT_FOUND",
                &format!("Competition `{slug}` not found"),
                "Check the competition's slug: it is the last part of its URL.",
                Map::new(),
            )
        })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionArtifactView {
    pub name: String,
    pub content_type: String,
    pub size: Option<i64>,
    pub uploaded: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EvaluationView {
    pub id: String,
    pub kind: String,
    pub status: String,
    pub message: Option<String>,
    pub metrics: Option<Value>,
    pub latest: bool,
    pub attempt: i64,
    pub created_at: DateTime,
    pub started_at: Option<DateTime>,
    pub finished_at: Option<DateTime>,
}

/// Where the evaluation of a submission stands: its current evaluation's
/// status and message, and the metrics measured last.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct EvaluationResult {
    pub status: String,
    pub kind: String,
    pub message: Option<String>,
    pub metrics: Option<Value>,
}

const PENDING: [&str; 2] = ["QUEUED", "RUNNING"];

impl EvaluationResult {
    pub fn from_evaluations(evaluations: &[EvaluationView]) -> Option<Self> {
        let mut current: Vec<&EvaluationView> = evaluations.iter().filter(|e| e.latest).collect();
        if current.is_empty() {
            current = evaluations.iter().collect();
        }
        current.sort_by_key(|e| e.created_at);
        let pending: Vec<_> = current
            .iter()
            .filter(|e| PENDING.contains(&e.status.as_str()))
            .collect();
        let failed: Vec<_> = current
            .iter()
            .filter(|e| matches!(e.status.as_str(), "REJECTED" | "ERROR"))
            .collect();
        let head = pending
            .last()
            .or(failed.last())
            .copied()
            .or(current.last())?;
        let metrics = head.metrics.clone().or_else(|| {
            current
                .iter()
                .rev()
                .find(|e| e.status == "PASSED" && e.metrics.is_some())
                .and_then(|e| e.metrics.clone())
        });
        Some(Self {
            status: head.status.clone(),
            kind: head.kind.clone(),
            message: head.message.clone(),
            metrics,
        })
    }

    pub fn settled(&self) -> bool {
        !PENDING.contains(&self.status.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmissionView {
    pub id: String,
    pub status: String,
    pub created_at: DateTime,
    pub submitted_at: Option<DateTime>,
    /// The weighted sum of the competition's weighted metrics and jury
    /// score, once all are known.
    #[serde(default)]
    pub score: Option<f64>,
    pub artifacts: Vec<SubmissionArtifactView>,
    pub evaluations: Vec<EvaluationView>,
}

impl SubmissionView {
    /// Converts any generated `SubmissionFields` struct.
    pub fn from_fields(fields: &impl Serialize) -> Result<Self, Error> {
        Ok(serde_json::from_value(serde_json::to_value(fields)?)?)
    }

    pub fn uuid(&self) -> String {
        Id::parse_node_id(&self.id)
            .map(|id| id.id.to_string())
            .unwrap_or_else(|_| self.id.clone())
    }

    pub fn result(&self) -> Option<EvaluationResult> {
        EvaluationResult::from_evaluations(&self.evaluations)
    }

    /// Submitted, and no evaluation is queued or running.
    pub fn settled(&self) -> bool {
        self.status == "SUBMITTED" && self.result().is_none_or(|result| result.settled())
    }

    pub fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "uuid": self.uuid(),
            "status": self.status,
            "createdAt": self.created_at,
            "submittedAt": self.submitted_at,
            "score": self.score,
            "settled": self.settled(),
            "result": self.result(),
            "artifacts": self.artifacts,
            "evaluations": self.evaluations,
        })
    }
}

pub fn parse_submission_id(input: &str) -> CommandResult<String> {
    Id::parse_lenient(input, NodeType::Submission)
        .map(|id| id.to_node_id())
        .map_err(|err| {
            error::user(
                &format!("Invalid submission id '{input}': {err}"),
                "Pass a submission UUID or its global node id.",
            )
            .into()
        })
}

pub async fn get_submission(client: &GraphQLClient, id: &str) -> CommandResult<SubmissionView> {
    let response = client
        .send::<SubmissionStatus>(submission_status::Variables { id: id.to_string() })
        .await?;
    match response.node {
        submission_status::SubmissionStatusNode::Submission(submission) => {
            Ok(SubmissionView::from_fields(&submission)?)
        }
        _ => Err(Failure::user(
            "SUBMISSION_NOT_FOUND",
            "Not a submission",
            "The given id does not refer to a submission.",
            Map::new(),
        )),
    }
}

pub const POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Poll the submission until it is settled.
pub async fn wait_until_settled(
    client: &GraphQLClient,
    global: &GlobalArgs,
    mut submission: SubmissionView,
    timeout: Option<Duration>,
    quiet: bool,
) -> CommandResult<SubmissionView> {
    let deadline = timeout.map(|timeout| tokio::time::Instant::now() + timeout);
    let pb = if quiet {
        indicatif::ProgressBar::hidden()
    } else {
        global.spinner()
    };
    while !submission.settled() {
        let status = submission
            .result()
            .map(|result| result.status.to_lowercase())
            .unwrap_or_else(|| submission.status.to_lowercase());
        pb.set_message(format!(
            "Evaluating submission {}: {status}",
            submission.uuid()
        ));
        if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
            pb.finish_and_clear();
            return Err(Failure::user(
                "WAIT_TIMEOUT",
                &format!(
                    "Submission {} was not evaluated in time (still {status})",
                    submission.uuid()
                ),
                &format!(
                    "Check again later with `aqora competition status {} --wait`.",
                    submission.uuid()
                ),
                Map::new(),
            ));
        }
        tokio::time::sleep(POLL_INTERVAL).await;
        submission = get_submission(client, &submission.id).await?;
    }
    pb.finish_and_clear();
    Ok(submission)
}

fn compact(value: &Value) -> String {
    match value {
        Value::Object(map) => map
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join(", "),
        other => other.to_string(),
    }
}

pub fn result_cells(submission: &SubmissionView) -> (String, String, String) {
    match submission.result() {
        Some(result) => (
            result.status.to_lowercase(),
            result.metrics.as_ref().map(compact).unwrap_or_default(),
            result.message.unwrap_or_default(),
        ),
        None if submission.status == "DRAFT" => ("draft".into(), String::new(), String::new()),
        None => ("submitted".into(), String::new(), String::new()),
    }
}

/// A human summary of a submission.
pub fn print_submission(submission: &SubmissionView) {
    println!("Submission {}", submission.uuid());
    match submission.submitted_at {
        Some(at) => println!("  Submitted: {}", at.to_rfc3339()),
        None => println!("  Status:    draft"),
    }
    let (status, metrics, message) = result_cells(submission);
    if submission.submitted_at.is_some() {
        println!("  Result:    {status}");
    }
    if !metrics.is_empty() {
        println!("  Metrics:   {metrics}");
    }
    if let Some(score) = submission.score {
        println!("  Score:     {score}");
    }
    if !message.is_empty() {
        println!("  Message:");
        for line in message.lines() {
            println!("    {line}");
        }
    }
}

pub fn deadline_passed(deadline: Option<DateTime>) -> bool {
    deadline.is_some_and(|deadline| deadline <= Utc::now())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn evaluation(
        kind: &str,
        status: &str,
        latest: bool,
        day: u32,
        metrics: Option<Value>,
    ) -> EvaluationView {
        EvaluationView {
            id: format!("{kind}{day}"),
            kind: kind.into(),
            status: status.into(),
            message: None,
            metrics,
            latest,
            attempt: 0,
            created_at: format!("2026-01-{day:02}T00:00:00Z").parse().unwrap(),
            started_at: None,
            finished_at: None,
        }
    }

    #[test]
    fn result_of_evaluations() {
        assert_eq!(EvaluationResult::from_evaluations(&[]), None);

        let verified = evaluation("VERIFIER", "PASSED", true, 2, Some(json!({"depth": 3})));
        let result = EvaluationResult::from_evaluations(std::slice::from_ref(&verified)).unwrap();
        assert_eq!(result.status, "PASSED");
        assert_eq!(result.metrics, Some(json!({"depth": 3})));
        assert!(result.settled());

        let errored_retry = evaluation("VERIFIER", "ERROR", false, 1, None);
        let result =
            EvaluationResult::from_evaluations(&[errored_retry, verified.clone()]).unwrap();
        assert_eq!(result.status, "PASSED");

        let reprofiling = evaluation("PROFILER", "RUNNING", true, 3, None);
        let result = EvaluationResult::from_evaluations(&[verified, reprofiling]).unwrap();
        assert_eq!(result.status, "RUNNING");
        assert!(!result.settled());
        assert_eq!(result.metrics, Some(json!({"depth": 3})));
    }

    #[test]
    fn platform_errors_keep_their_code() {
        let error: graphql_client::Error = serde_json::from_value(json!({
            "message": "The daily limit of 2 submissions is reached until 2026-01-02T00:00:00+00:00",
            "extensions": {
                "code": "SUBMISSION_LIMIT_REACHED",
                "limit": 2,
                "resetsAt": "2026-01-02T00:00:00+00:00",
            },
        }))
        .unwrap();
        let failure = Failure::from(GraphQLError::Response(vec![error]));
        assert_eq!(failure.details["code"], "SUBMISSION_LIMIT_REACHED");
        assert_eq!(failure.details["limit"], 2);
        assert_eq!(failure.details["resetsAt"], "2026-01-02T00:00:00+00:00");
        assert!(failure.error.is_user());
        assert!(failure
            .error
            .message()
            .contains("Submit again after 2026-01-02T00:00:00+00:00."));
    }
}
