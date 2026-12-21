use std::{future::Future, time::Duration};

use chrono::Utc;
use graphql_client::GraphQLQuery;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::{
    commands::GlobalArgs,
    error::{self, Error},
    graphql_client::{custom_scalars::*, GraphQLClient, GraphQLError},
    id::{Id, NodeType},
    shutdown::shutdown_signal,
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
/// `--json`: `message`, `kind` (`"user"`: something to fix on your side;
/// `"system"`: the platform, the network or the CLI failed), the platform's
/// error `code` and details when it gave any, and `submission` (`id`, `uuid`)
/// once one was created.
#[derive(Debug)]
pub struct Failure {
    pub error: Box<Error>,
    pub details: Box<Value>,
    /// Worth retrying: a network error, or the platform briefly failing.
    pub transient: bool,
}

impl Failure {
    pub fn new(error: Error, code: Option<&str>, extra: Map<String, Value>) -> Self {
        let mut details = Map::new();
        details.insert("message".into(), Value::String(error.description()));
        details.insert(
            "kind".into(),
            Value::String(if error.is_user() { "user" } else { "system" }.into()),
        );
        if let Some(code) = code {
            details.insert("code".into(), Value::String(code.into()));
        }
        details.extend(extra);
        Self {
            error: Box::new(error),
            details: Box::new(Value::Object(details)),
            transient: false,
        }
    }

    pub fn user(code: &str, message: &str, advice: &str, extra: Map<String, Value>) -> Self {
        Self::new(error::user(message, advice), Some(code), extra)
    }

    /// Names the submission the failure happened to, for `--json`.
    pub fn with_submission(mut self, id: &str) -> Self {
        if let Value::Object(details) = self.details.as_mut() {
            details.insert(
                "submission".into(),
                json!({ "id": id, "uuid": submission_uuid(id) }),
            );
        }
        self
    }
}

/// The UUID of the submission with the global node id `id` (or `id` itself
/// if it is not one).
pub fn submission_uuid(id: &str) -> String {
    Id::parse_node_id(id)
        .map(|id| id.id.to_string())
        .unwrap_or_else(|_| id.to_string())
}

/// Whether a request that failed with `error` is worth retrying.
pub fn is_transient(error: &GraphQLError) -> bool {
    match error {
        GraphQLError::Request(_) | GraphQLError::Middleware(_) => true,
        GraphQLError::BadStatus(status) => {
            status.is_server_error()
                || *status == reqwest::StatusCode::REQUEST_TIMEOUT
                || *status == reqwest::StatusCode::TOO_MANY_REQUESTS
        }
        GraphQLError::Response(errors) => {
            !errors.is_empty()
                && errors.iter().all(|error| {
                    error
                        .extensions
                        .as_ref()
                        .and_then(|extensions| extensions.get("code"))
                        .and_then(Value::as_str)
                        == Some(INTERNAL_SERVER_ERROR)
                })
        }
        _ => false,
    }
}

const INTERNAL_SERVER_ERROR: &str = "INTERNAL_SERVER_ERROR";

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
        let transient = is_transient(&error);
        let mut failure = Self::from_graphql(error);
        failure.transient = transient;
        failure
    }
}

impl Failure {
    fn from_graphql(error: GraphQLError) -> Self {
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
        let mut extra = extensions;
        extra.remove("code");
        if code == INTERNAL_SERVER_ERROR {
            return Failure::new(
                error::system(&message, "The platform failed; try again in a moment."),
                Some(&code),
                extra,
            );
        }
        let advice = match code.as_str() {
            "SUBMISSION_DEADLINE_PASSED" => {
                "The competition no longer accepts submissions.".to_string()
            }
            "SUBMISSION_LIMIT_REACHED" => match extension_str(&extra, "resetsAt") {
                Some(resets_at) => format!("Submit again after {resets_at}."),
                None => "Submit again tomorrow.".to_string(),
            },
            "MISSING_SUBMISSION_ARTIFACTS" | "UNKNOWN_COMPETITION_ARTIFACT" => {
                "Submit a directory holding the artifacts listed by `aqora competition info <slug>`, named after them, or pass each with --artifact NAME=PATH.".to_string()
            }
            "NOT_A_COMPETITION_MEMBER" => {
                "Join the competition on aqora first.".to_string()
            }
            "COMPETITION_RULES_NOT_ACCEPTED" => {
                "Accept the competition's latest rules on aqora first.".to_string()
            }
            "SUBMISSION_ARTIFACT_EMPTY" => "Artifacts can't be empty files.".to_string(),
            "SUBMISSION_ARTIFACT_TOO_LARGE" => {
                "See `aqora competition info` for the largest file a submission can contain."
                    .to_string()
            }
            _ => "Check your arguments and try again.".to_string(),
        };
        Failure::new(error::user(&message, &advice), Some(&code), extra)
    }
}

pub type CommandResult<T = ()> = std::result::Result<T, Failure>;

/// The command was interrupted (Ctrl-C or SIGTERM).
pub fn interrupted() -> Failure {
    Failure::user(
        "INTERRUPTED",
        "Interrupted",
        "The command was stopped before it finished.",
        Map::new(),
    )
}

/// `command`, or an `INTERRUPTED` failure on Ctrl-C or SIGTERM.
pub async fn interruptible<T>(command: impl Future<Output = CommandResult<T>>) -> CommandResult<T> {
    tokio::select! {
        result = command => result,
        _ = shutdown_signal() => Err(interrupted()),
    }
}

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

/// Where a submission stands, as the platform's `Submission.result`: its
/// status (`DRAFT`, `SUBMITTED`, `QUEUED`, `RUNNING`, `ACCEPTED`,
/// `REJECTED`, `ERROR` or `DISQUALIFIED`), whether it won't change on its
/// own, the kind, message and attempt of the evaluation it comes from, and
/// the metrics measured last.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", from = "SubmissionResultFields")]
pub struct EvaluationResult {
    pub status: String,
    pub settled: bool,
    pub kind: Option<String>,
    pub message: Option<String>,
    pub attempt: Option<i64>,
    pub metrics: Option<Value>,
}

/// `Submission.result` as selected by the `SubmissionFields` fragments.
#[derive(Deserialize)]
struct SubmissionResultFields {
    status: String,
    settled: bool,
    metrics: Option<Value>,
    evaluation: Option<CurrentEvaluationFields>,
}

#[derive(Deserialize)]
struct CurrentEvaluationFields {
    kind: String,
    message: Option<String>,
    attempt: i64,
}

impl From<SubmissionResultFields> for EvaluationResult {
    fn from(result: SubmissionResultFields) -> Self {
        let (kind, message, attempt) = match result.evaluation {
            Some(evaluation) => (
                Some(evaluation.kind),
                evaluation.message,
                Some(evaluation.attempt),
            ),
            None => (None, None, None),
        };
        Self {
            status: result.status,
            settled: result.settled,
            kind,
            message,
            attempt,
            metrics: result.metrics,
        }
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
    /// The same of the public inputs only (no private metric): what ranks
    /// the leaderboard until the competition's results are published.
    #[serde(default)]
    pub public_score: Option<f64>,
    pub artifacts: Vec<SubmissionArtifactView>,
    pub result: EvaluationResult,
}

impl SubmissionView {
    /// Converts any generated `SubmissionFields` struct.
    pub fn from_fields(fields: &impl Serialize) -> Result<Self, Error> {
        Ok(serde_json::from_value(serde_json::to_value(fields)?)?)
    }

    pub fn uuid(&self) -> String {
        submission_uuid(&self.id)
    }

    /// Submitted, and its result won't change on its own (no evaluation is
    /// queued or running).
    pub fn settled(&self) -> bool {
        self.status == "SUBMITTED" && self.result.settled
    }

    pub fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "uuid": self.uuid(),
            "status": self.status,
            "createdAt": self.created_at,
            "submittedAt": self.submitted_at,
            "score": self.score,
            "publicScore": self.public_score,
            "settled": self.settled(),
            "result": self.result,
            "artifacts": self.artifacts,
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
/// The wait after a poll that failed transiently, doubled after each failure
/// in a row up to [`POLL_RETRY_MAX_DELAY`].
const POLL_RETRY_DELAY: Duration = Duration::from_secs(5);
const POLL_RETRY_MAX_DELAY: Duration = Duration::from_secs(60);
/// How many polls in a row may fail transiently before the wait gives up.
const POLL_MAX_FAILURES: u32 = 8;

/// The wait before retrying after `failures` transient failures in a row.
fn poll_retry_delay(failures: u32) -> Duration {
    POLL_RETRY_DELAY
        .saturating_mul(1 << failures.saturating_sub(1).min(16))
        .min(POLL_RETRY_MAX_DELAY)
}

/// Poll the submission until it is settled. A draft, which would never
/// settle, fails with `SUBMISSION_NOT_SUBMITTED`. A poll that fails
/// transiently is retried with exponential backoff; any failure names the
/// submission.
pub async fn wait_until_settled(
    client: &GraphQLClient,
    global: &GlobalArgs,
    submission: SubmissionView,
    timeout: Option<Duration>,
    quiet: bool,
) -> CommandResult<SubmissionView> {
    let id = submission.id.clone();
    wait_until_settled_inner(client, global, submission, timeout, quiet)
        .await
        .map_err(|failure| failure.with_submission(&id))
}

async fn wait_until_settled_inner(
    client: &GraphQLClient,
    global: &GlobalArgs,
    mut submission: SubmissionView,
    timeout: Option<Duration>,
    quiet: bool,
) -> CommandResult<SubmissionView> {
    let deadline = timeout.map(|timeout| tokio::time::Instant::now() + timeout);
    let timed_out = || deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline);
    let pb = if quiet {
        indicatif::ProgressBar::hidden()
    } else {
        global.spinner()
    };
    while !submission.settled() {
        if submission.status == "DRAFT" {
            pb.finish_and_clear();
            return Err(not_submitted(&submission));
        }
        let status = submission.result.status.to_lowercase();
        pb.set_message(format!(
            "Evaluating submission {}: {status}",
            submission.uuid()
        ));
        if timed_out() {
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
        let mut failures = 0;
        submission = loop {
            match get_submission(client, &submission.id).await {
                Ok(submission) => break submission,
                Err(failure)
                    if failure.transient && failures + 1 < POLL_MAX_FAILURES && !timed_out() =>
                {
                    failures += 1;
                    let delay = poll_retry_delay(failures);
                    tracing::warn!(
                        "Checking submission {} failed ({}), retrying in {}s",
                        submission.uuid(),
                        failure.error.description(),
                        delay.as_secs()
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(failure) => {
                    pb.finish_and_clear();
                    return Err(failure);
                }
            }
        };
    }
    pb.finish_and_clear();
    Ok(submission)
}

fn not_submitted(submission: &SubmissionView) -> Failure {
    Failure::user(
        "SUBMISSION_NOT_SUBMITTED",
        &format!(
            "Submission {} is a draft: it was never submitted",
            submission.uuid()
        ),
        "Only submitted submissions are evaluated; submit again with `aqora competition submit`.",
        Map::new(),
    )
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
    let result = &submission.result;
    (
        result.status.to_lowercase(),
        result.metrics.as_ref().map(compact).unwrap_or_default(),
        result.message.clone().unwrap_or_default(),
    )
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
    if let Some(score) = submission
        .public_score
        .filter(|_| submission.score.is_none())
    {
        println!("  Public score: {score} (the full score is out once results are published)");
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

    fn submission(result: Value) -> SubmissionView {
        serde_json::from_value(json!({
            "id": "S",
            "status": "SUBMITTED",
            "createdAt": "2026-01-01T00:00:00Z",
            "submittedAt": "2026-01-01T00:00:00Z",
            "artifacts": [],
            "result": result,
        }))
        .unwrap()
    }

    #[test]
    fn result_comes_from_the_platform() {
        let accepted = submission(json!({
            "status": "ACCEPTED",
            "settled": true,
            "metrics": {"depth": 3},
            "evaluation": {"kind": "MEASURE", "message": "ok", "attempt": 1},
        }));
        assert_eq!(
            accepted.result,
            EvaluationResult {
                status: "ACCEPTED".into(),
                settled: true,
                kind: Some("MEASURE".into()),
                message: Some("ok".into()),
                attempt: Some(1),
                metrics: Some(json!({"depth": 3})),
            }
        );
        assert!(accepted.settled());
        assert_eq!(
            result_cells(&accepted),
            ("accepted".into(), "depth=3".into(), "ok".into())
        );
        let output = accepted.to_json();
        assert_eq!(output["settled"], true);
        assert_eq!(
            output["result"],
            json!({
                "status": "ACCEPTED",
                "settled": true,
                "kind": "MEASURE",
                "message": "ok",
                "attempt": 1,
                "metrics": {"depth": 3},
            })
        );

        let running = submission(json!({
            "status": "RUNNING",
            "settled": false,
            "metrics": null,
            "evaluation": {"kind": "VERIFIER", "message": null, "attempt": 0},
        }));
        assert!(!running.settled());

        let unevaluated = submission(json!({
            "status": "SUBMITTED",
            "settled": true,
            "metrics": null,
            "evaluation": null,
        }));
        assert!(unevaluated.settled());
        assert_eq!(unevaluated.result.kind, None);
        assert_eq!(unevaluated.result.attempt, None);
        assert_eq!(
            result_cells(&unevaluated),
            ("submitted".into(), String::new(), String::new())
        );

        let mut draft = submission(json!({
            "status": "DRAFT",
            "settled": true,
            "metrics": null,
            "evaluation": null,
        }));
        draft.status = "DRAFT".into();
        assert!(!draft.settled());
    }

    #[tokio::test]
    async fn waiting_on_a_draft_fails_at_once() {
        let mut draft = submission(json!({
            "status": "DRAFT",
            "settled": true,
            "metrics": null,
            "evaluation": null,
        }));
        draft.status = "DRAFT".into();
        let client = GraphQLClient::new("http://127.0.0.1:9/graphql".parse().unwrap());
        #[derive(clap::Parser)]
        struct Cli {
            #[command(flatten)]
            global: GlobalArgs,
        }
        let global = <Cli as clap::Parser>::parse_from(["aqora"]).global;
        let failure = wait_until_settled(&client, &global, draft, None, true)
            .await
            .unwrap_err();
        assert_eq!(failure.details["code"], "SUBMISSION_NOT_SUBMITTED");
        assert_eq!(failure.details["kind"], "user");
        assert_eq!(failure.details["submission"]["id"], "S");
    }

    #[test]
    fn json_failures_say_their_kind_and_submission() {
        let uuid = "4f65f387-ab84-48a2-91b1-db46b6e72d6d";
        let id = Id::parse_lenient(uuid, NodeType::Submission)
            .unwrap()
            .to_node_id();
        let failure =
            Failure::user("WAIT_TIMEOUT", "Not yet", "Wait more.", Map::new()).with_submission(&id);
        assert_eq!(failure.details["kind"], "user");
        assert_eq!(failure.details["code"], "WAIT_TIMEOUT");
        assert_eq!(failure.details["message"], "Not yet");
        assert_eq!(
            failure.details["submission"],
            json!({ "id": id, "uuid": uuid })
        );
        assert!(!failure.transient);

        let failure = Failure::from(GraphQLError::BadStatus(reqwest::StatusCode::BAD_GATEWAY));
        assert_eq!(failure.details["kind"], "system");
        assert!(failure.transient);
        assert!(failure.details.get("submission").is_none());
    }

    #[test]
    fn internal_server_errors_are_transient_system_failures() {
        let error: graphql_client::Error = serde_json::from_value(json!({
            "message": "Internal server error",
            "extensions": { "code": "INTERNAL_SERVER_ERROR" },
        }))
        .unwrap();
        let failure = Failure::from(GraphQLError::Response(vec![error]));
        assert!(failure.transient);
        assert!(!failure.error.is_user());
        assert_eq!(failure.details["kind"], "system");
        assert_eq!(failure.details["code"], "INTERNAL_SERVER_ERROR");

        assert!(!is_transient(&GraphQLError::BadStatus(
            reqwest::StatusCode::FORBIDDEN
        )));
        assert!(is_transient(&GraphQLError::BadStatus(
            reqwest::StatusCode::TOO_MANY_REQUESTS
        )));
    }

    #[test]
    fn polling_backs_off_exponentially() {
        assert_eq!(poll_retry_delay(1), Duration::from_secs(5));
        assert_eq!(poll_retry_delay(2), Duration::from_secs(10));
        assert_eq!(poll_retry_delay(3), Duration::from_secs(20));
        assert_eq!(poll_retry_delay(5), Duration::from_secs(60));
        assert_eq!(poll_retry_delay(100), Duration::from_secs(60));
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
        assert!(!failure.transient);
        assert_eq!(failure.details["kind"], "user");
        assert!(failure
            .error
            .message()
            .contains("Submit again after 2026-01-02T00:00:00+00:00."));
    }
}
