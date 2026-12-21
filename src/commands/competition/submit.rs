use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};

use aqora_client::{
    error::BoxError,
    multipart::{BufferOptions, Multipart},
    retry::{BackoffRetryLayer, ExponentialBackoffBuilder, RetryTransientErrors},
    Client,
};
use async_trait::async_trait;
use clap::Args;
use graphql_client::GraphQLQuery;
use indicatif::ProgressBar;
use serde::Serialize;
use serde_json::{json, Map, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use url::Url;

use super::common::{
    competition_spec, deadline_passed, interrupted, print_json, print_submission,
    wait_until_settled, CommandResult, Failure, SubmissionView,
};
use crate::{
    commands::GlobalArgs,
    error,
    graphql_client::{custom_scalars::*, GraphQLClient},
    progress_bar::pretty_bytes,
    shutdown::shutdown_signal,
};

#[allow(clippy::upper_case_acronyms)]
type JSON = serde_json::Value;

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/create_submission.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug"
)]
struct CreateSubmission;

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/create_submission_artifact.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug"
)]
struct CreateSubmissionArtifact;

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/upload_submission_artifact_part.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug"
)]
struct UploadSubmissionArtifactPart;

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/complete_submission_artifact.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug"
)]
struct CompleteSubmissionArtifact;

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/submit_submission.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug, Serialize"
)]
struct SubmitSubmission;

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/delete_submission.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug"
)]
struct DeleteSubmission;

#[derive(Args, Debug, Serialize)]
pub struct Submit {
    /// The competition's slug
    slug: String,
    /// A directory holding the submission's files, each named after its
    /// artifact (e.g. `submission/`). Every file in it but hidden ones
    /// (`.name`) must be an artifact of the competition
    #[arg(value_name = "DIR")]
    dir: Option<PathBuf>,
    /// An artifact to submit, as NAME=PATH (repeat for each artifact, or
    /// for those not in DIR; see `aqora competition info`)
    #[arg(short, long = "artifact", value_name = "NAME=PATH", value_parser = parse_artifact)]
    artifacts: Vec<(String, PathBuf)>,
    /// Wait until the submission is evaluated and print the result
    #[arg(long)]
    wait: bool,
    /// Stop waiting after this many seconds
    #[arg(long, requires = "wait", value_name = "SECONDS")]
    timeout: Option<u64>,
    /// Print machine-readable JSON
    #[arg(long)]
    json: bool,
}

impl Submit {
    pub fn json(&self) -> bool {
        self.json
    }
}

fn parse_artifact(value: &str) -> Result<(String, PathBuf), String> {
    match value.split_once('=') {
        Some((name, path)) if !name.is_empty() && !path.is_empty() => {
            Ok((name.to_string(), PathBuf::from(path)))
        }
        _ => Err(format!("expected NAME=PATH, got `{value}`")),
    }
}

fn names(names: &[&str]) -> String {
    names
        .iter()
        .map(|name| format!("`{name}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

struct SubmissionArtifactMultipart {
    id: String,
}

#[async_trait]
impl Multipart for SubmissionArtifactMultipart {
    type File = String;
    type Output = String;
    async fn create(&self, _client: &Client) -> Result<Self::File, BoxError> {
        Ok(self.id.clone())
    }
    async fn create_part(
        &self,
        client: &Client,
        file: &Self::File,
        index: usize,
        size: usize,
    ) -> Result<Url, BoxError> {
        Ok(client
            .send::<UploadSubmissionArtifactPart>(upload_submission_artifact_part::Variables {
                submission_artifact_id: file.clone(),
                part: index as i64,
                part_size: size as i64,
            })
            .await?
            .upload_submission_artifact_part)
    }
    async fn complete(
        &self,
        client: &Client,
        file: &Self::File,
        etags: Vec<String>,
    ) -> Result<Self::Output, BoxError> {
        Ok(client
            .send::<CompleteSubmissionArtifact>(complete_submission_artifact::Variables {
                submission_artifact_id: file.clone(),
                e_tags: etags,
            })
            .await?
            .complete_submission_artifact
            .id)
    }
}

const UPLOAD_CONCURRENCY: usize = 4;

async fn upload_artifact(
    client: &GraphQLClient,
    submission_id: &str,
    name: &str,
    path: &PathBuf,
    size: u64,
    pb: &ProgressBar,
) -> CommandResult {
    let artifact_id = client
        .send::<CreateSubmissionArtifact>(create_submission_artifact::Variables {
            submission_id: submission_id.to_string(),
            name: name.to_string(),
        })
        .await?
        .create_submission_artifact
        .id;
    let buffer_options = BufferOptions::default()
        .for_total_size(size as usize)
        .for_concurrency(UPLOAD_CONCURRENCY);
    // Each part's PUT is retried with backoff: one dropped connection should
    // not fail the whole submission. Not a 4xx other than 408 and 429: an
    // expired or refused URL won't work any better a second time.
    let mut s3_client = client.clone();
    s3_client.s3_layer(BackoffRetryLayer::new(
        RetryTransientErrors,
        ExponentialBackoffBuilder::default(),
    ));
    let mut upload = s3_client
        .multipart(SubmissionArtifactMultipart { id: artifact_id })
        .with_buffer_options(buffer_options)
        .map_err(|err| error::system(&format!("Invalid upload options: {err}"), ""))?;
    let mut file = tokio::fs::File::open(path).await?;
    let mut buffer = vec![0; 1024 * 1024];
    let upload_error = |err: std::io::Error| -> Failure {
        error::system(
            &format!("Failed to upload artifact `{name}`: {err}"),
            "Check your internet connection and try again.",
        )
        .into()
    };
    loop {
        let read = file.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        upload
            .write_all(&buffer[..read])
            .await
            .map_err(upload_error)?;
        pb.inc(read as u64);
    }
    upload.shutdown().await.map_err(upload_error)?;
    Ok(())
}

/// What `submit` checked before creating its draft.
struct Prepared {
    client: GraphQLClient,
    competition_id: String,
    /// The competition's artifacts the submission has, in its order (the
    /// order `info` lists them in).
    expected: Vec<String>,
    /// Each artifact's path and size, by name.
    files: BTreeMap<String, (PathBuf, u64)>,
}

/// The size of the artifact `name`'s file at `path`, which must be a
/// non-empty file.
async fn file_size(name: &str, path: &Path) -> CommandResult<u64> {
    let metadata = tokio::fs::metadata(path).await.map_err(|err| {
        Failure::from(error::user(
            &format!("Can't read artifact `{name}` at {}: {err}", path.display()),
            "Check the path.",
        ))
    })?;
    if !metadata.is_file() {
        return Err(error::user(
            &format!("Artifact `{name}`: {} is not a file", path.display()),
            "Pass a file path.",
        )
        .into());
    }
    if metadata.len() == 0 {
        return Err(Failure::user(
            "SUBMISSION_ARTIFACT_EMPTY",
            &format!("Artifact `{name}` is empty ({})", path.display()),
            "Artifacts can't be empty files.",
            [("artifact".to_string(), json!(name))]
                .into_iter()
                .collect(),
        ));
    }
    Ok(metadata.len())
}

/// The files of the submission directory `dir`, by artifact name, and its
/// entries that are no artifact of the competition (directories end with
/// `/`). Hidden entries (`.name`) are left out.
fn directory_files(
    dir: &Path,
    expected: &[&str],
) -> std::io::Result<(BTreeMap<String, PathBuf>, Vec<String>)> {
    let mut files = BTreeMap::new();
    let mut unexpected = Vec::new();
    let mut entries = std::fs::read_dir(dir)?.collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') {
            continue;
        }
        // Following symlinks, as uploading does.
        let is_dir = entry.path().is_dir();
        if !is_dir && expected.contains(&name.as_str()) {
            files.insert(name, entry.path());
        } else {
            unexpected.push(if is_dir { format!("{name}/") } else { name });
        }
    }
    Ok((files, unexpected))
}

/// Check the files and the competition before creating the draft.
async fn prepare(args: &Submit, global: &GlobalArgs) -> CommandResult<Prepared> {
    // Check the files before asking anything of the platform.
    let mut given = BTreeMap::new();
    for (name, path) in &args.artifacts {
        if given.contains_key(name) {
            return Err(Failure::user(
                "DUPLICATE_ARTIFACT",
                &format!("Artifact `{name}` is given more than once"),
                "Pass each artifact once.",
                [("artifact".to_string(), json!(name))]
                    .into_iter()
                    .collect(),
            ));
        }
        let size = file_size(name, path).await?;
        given.insert(name.clone(), (path.clone(), size));
    }
    if let Some(dir) = &args.dir {
        if !dir.is_dir() {
            return Err(error::user(
                &format!("{} is not a directory", dir.display()),
                "Pass the directory holding the submission's files, named after their artifacts.",
            )
            .into());
        }
    }

    let client = global.graphql_client().await?;
    let competition = competition_spec(&client, &args.slug).await?;

    let expected: Vec<&str> = competition
        .artifacts
        .iter()
        .map(|artifact| artifact.name.as_str())
        .collect();
    let expected_text = if expected.is_empty() {
        "none".to_string()
    } else {
        names(&expected)
    };
    let mut files = BTreeMap::new();
    if let Some(dir) = &args.dir {
        let (found, unexpected) = directory_files(dir, &expected).map_err(|err| {
            Failure::from(error::user(
                &format!("Can't read the directory {}: {err}", dir.display()),
                "Check the path.",
            ))
        })?;
        if !unexpected.is_empty() {
            let unexpected: Vec<&str> = unexpected.iter().map(String::as_str).collect();
            return Err(Failure::user(
                "UNKNOWN_COMPETITION_ARTIFACT",
                &format!(
                    "{} in {} {} of the competition (it expects {expected_text})",
                    names(&unexpected),
                    dir.display(),
                    if unexpected.len() == 1 {
                        "is not an artifact"
                    } else {
                        "are not artifacts"
                    },
                ),
                "Name each file after its artifact, and move other files out of the \
                 directory (hidden files, starting with `.`, are left out).",
                [("artifacts".to_string(), json!(unexpected))]
                    .into_iter()
                    .collect(),
            ));
        }
        for (name, path) in found {
            if given.contains_key(&name) {
                return Err(Failure::user(
                    "DUPLICATE_ARTIFACT",
                    &format!(
                        "Artifact `{name}` is both in {} and given with --artifact",
                        dir.display()
                    ),
                    "Pass each artifact once.",
                    [("artifact".to_string(), json!(name))]
                        .into_iter()
                        .collect(),
                ));
            }
            let size = file_size(&name, &path).await?;
            files.insert(name, (path, size));
        }
    }
    files.extend(given);

    let unknown: Vec<&str> = files
        .keys()
        .map(String::as_str)
        .filter(|name| !expected.contains(name))
        .collect();
    if !unknown.is_empty() {
        return Err(Failure::user(
            "UNKNOWN_COMPETITION_ARTIFACT",
            &format!(
                "The competition has no artifact named {} (it expects {expected_text})",
                names(&unknown),
            ),
            &format!(
                "See `aqora competition info {}` for its artifacts.",
                args.slug
            ),
            [("artifacts".to_string(), json!(unknown))]
                .into_iter()
                .collect(),
        ));
    }
    for (name, (path, size)) in &files {
        if let Some(failure) = too_large(name, path, *size, competition.max_artifact_size) {
            return Err(failure);
        }
    }
    let missing: Vec<&str> = competition
        .artifacts
        .iter()
        .filter(|artifact| !artifact.optional && !files.contains_key(&artifact.name))
        .map(|artifact| artifact.name.as_str())
        .collect();
    if !missing.is_empty() {
        return Err(Failure::user(
            "MISSING_SUBMISSION_ARTIFACTS",
            &format!("Missing artifacts: {}", missing.join(", ")),
            &match &args.dir {
                Some(dir) => format!("Put {} in {}.", names(&missing), dir.display()),
                None => format!(
                    "Pass {} with --artifact NAME=PATH, or a directory holding them.",
                    missing
                        .iter()
                        .map(|name| format!("--artifact {name}=PATH"))
                        .collect::<Vec<_>>()
                        .join(" ")
                ),
            },
            [("artifacts".to_string(), json!(missing))]
                .into_iter()
                .collect(),
        ));
    }
    if competition.viewer_competitor.is_none() {
        return Err(Failure::user(
            "NOT_A_COMPETITION_MEMBER",
            "You must join the competition to submit to it",
            "Join the competition on aqora first (or log in with `aqora login`).",
            Map::new(),
        ));
    }
    if let Some(deadline) = competition.submission_deadline {
        if deadline_passed(Some(deadline)) {
            return Err(Failure::user(
                "SUBMISSION_DEADLINE_PASSED",
                &format!(
                    "The submission deadline ({}) has passed",
                    deadline.to_rfc3339()
                ),
                "The competition no longer accepts submissions.",
                [("deadline".to_string(), json!(deadline))]
                    .into_iter()
                    .collect(),
            ));
        }
    }
    if let Some(quota) = &competition.viewer_submission_quota {
        if quota.remaining <= 0 {
            let mut extra: Map<String, Value> = Map::new();
            extra.insert("limit".into(), json!(quota.limit));
            extra.insert("resetsAt".into(), json!(quota.resets_at));
            let until = quota
                .resets_at
                .map(|at| format!(" until {}", at.to_rfc3339()))
                .unwrap_or_default();
            return Err(Failure::user(
                "SUBMISSION_LIMIT_REACHED",
                &format!(
                    "The daily limit of {} submissions is reached{until}",
                    quota.limit
                ),
                &match quota.resets_at {
                    Some(at) => format!("Submit again after {}.", at.to_rfc3339()),
                    None => "Submit again tomorrow.".to_string(),
                },
                extra,
            ));
        }
    }

    Ok(Prepared {
        expected: expected
            .iter()
            .filter(|name| files.contains_key(**name))
            .map(|name| name.to_string())
            .collect(),
        competition_id: competition.id,
        client,
        files,
    })
}

pub async fn submit(args: Submit, global: GlobalArgs) -> CommandResult {
    // Interrupts are handled here rather than by dropping the command, which
    // would leave the draft behind. Polled first, so it listens from now on.
    let mut interrupt = std::pin::pin!(shutdown_signal());
    let Prepared {
        client,
        competition_id,
        expected,
        files,
    } = tokio::select! {
        biased;
        _ = &mut interrupt => return Err(interrupted()),
        prepared = prepare(&args, &global) => prepared?,
    };

    // Not interruptible: the draft it may create would be left behind. An
    // interrupt meanwhile stops the upload before it starts.
    let submission_id = client
        .send::<CreateSubmission>(create_submission::Variables { competition_id })
        .await?
        .create_submission
        .node
        .id;

    let total: u64 = files.values().map(|(_, size)| size).sum();
    let pb = if args.json {
        ProgressBar::hidden()
    } else {
        let pb = ProgressBar::new(total);
        pb.set_style(pretty_bytes());
        pb
    };
    let submitted = async {
        for name in &expected {
            let (path, size) = &files[name];
            pb.set_message(format!("Uploading {name}"));
            upload_artifact(&client, &submission_id, name, path, *size, &pb).await?;
        }
        pb.set_message("Submitting");
        let submitted = client
            .send::<SubmitSubmission>(submit_submission::Variables {
                submission_id: submission_id.clone(),
            })
            .await?
            .submit_submission;
        CommandResult::Ok(SubmissionView::from_fields(&submitted)?)
    };
    // Once submitted, the submission is no draft to delete: an interrupt
    // while `submitSubmission` is in flight tries to, which fails if it went
    // through.
    let submitted = tokio::select! {
        biased;
        _ = &mut interrupt => Err(interrupted()),
        submitted = submitted => submitted,
    };
    pb.finish_and_clear();
    let submission = match submitted {
        Ok(submission) => submission,
        Err(failure) => {
            // Don't leave a half-made draft behind.
            let deleted = match client
                .send::<DeleteSubmission>(delete_submission::Variables {
                    submission_id: submission_id.clone(),
                })
                .await
            {
                Ok(_) => true,
                Err(err) => {
                    tracing::warn!("Could not delete the draft submission: {err}");
                    false
                }
            };
            return Err(draft_failure(failure, &submission_id, deleted));
        }
    };

    if !args.json {
        println!("Submitted {}", submission.uuid());
    }
    let submission = if args.wait {
        let id = submission.id.clone();
        tokio::select! {
            biased;
            _ = &mut interrupt => return Err(interrupted().with_submission(&id)),
            settled = wait_until_settled(
                &client,
                &global,
                submission,
                args.timeout.map(Duration::from_secs),
                args.json,
            ) => settled?,
        }
    } else {
        submission
    };

    if args.json {
        print_json(&submission.to_json())
    } else {
        if args.wait {
            print_submission(&submission);
        } else {
            println!(
                "Follow its evaluation with: aqora competition status {} --wait",
                submission.uuid()
            );
        }
        Ok(())
    }
}

/// A `SUBMISSION_ARTIFACT_TOO_LARGE` failure if the artifact `name` is
/// larger than the competition's `max_size`.
fn too_large(name: &str, path: &std::path::Path, size: u64, max_size: i64) -> Option<Failure> {
    if size <= u64::try_from(max_size).unwrap_or(0) {
        return None;
    }
    Some(Failure::user(
        "SUBMISSION_ARTIFACT_TOO_LARGE",
        &format!(
            "Artifact `{name}` ({}) is {size} bytes, more than the competition's limit of {max_size} bytes",
            path.display()
        ),
        "See `aqora competition info` for the largest file a submission can contain.",
        [
            ("artifact".to_string(), json!(name)),
            ("size".to_string(), json!(size)),
            ("maxArtifactSize".to_string(), json!(max_size)),
        ]
        .into_iter()
        .collect(),
    ))
}

/// A failure after the draft `submission_id` was created: it names the
/// submission, and whether the draft was deleted.
fn draft_failure(failure: Failure, submission_id: &str, deleted: bool) -> Failure {
    let mut failure = failure.with_submission(submission_id);
    if let Some(submission) = failure
        .details
        .get_mut("submission")
        .and_then(Value::as_object_mut)
    {
        submission.insert("deleted".into(), Value::Bool(deleted));
    }
    failure
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_draft_is_named_in_json_errors() {
        let failure = Failure::from(error::system("Failed to upload artifact `c`: reset", ""));
        let failure = draft_failure(failure, "S", true);
        assert_eq!(failure.details["kind"], "system");
        assert_eq!(
            failure.details["submission"],
            json!({ "id": "S", "uuid": "S", "deleted": true })
        );
    }

    #[test]
    fn artifacts_larger_than_the_limit_are_refused() {
        let path = PathBuf::from("c.qasm");
        assert!(too_large("c", &path, 10, 10).is_none());
        let failure = too_large("c", &path, 11, 10).unwrap();
        assert_eq!(failure.details["code"], "SUBMISSION_ARTIFACT_TOO_LARGE");
        assert_eq!(failure.details["kind"], "user");
        assert_eq!(failure.details["artifact"], "c");
        assert_eq!(failure.details["size"], 11);
        assert_eq!(failure.details["maxArtifactSize"], 10);
    }

    #[test]
    fn interrupts_are_user_failures_with_a_code() {
        let failure = draft_failure(interrupted(), "S", false);
        assert_eq!(failure.details["code"], "INTERRUPTED");
        assert_eq!(failure.details["kind"], "user");
        assert_eq!(failure.details["submission"]["deleted"], false);
    }

    #[test]
    fn a_directory_holds_artifacts_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["circuit.qasm", "notes.txt", ".DS_Store", "report.pdf"] {
            std::fs::write(dir.path().join(name), "x").unwrap();
        }
        std::fs::create_dir(dir.path().join("extra")).unwrap();
        std::fs::create_dir(dir.path().join(".git")).unwrap();
        let (files, unexpected) =
            directory_files(dir.path(), &["circuit.qasm", "report.pdf", "layout.json"]).unwrap();
        assert_eq!(
            files.keys().collect::<Vec<_>>(),
            ["circuit.qasm", "report.pdf"]
        );
        assert_eq!(files["circuit.qasm"], dir.path().join("circuit.qasm"));
        assert_eq!(unexpected, ["extra/", "notes.txt"]);
    }

    #[test]
    fn artifacts_are_name_equals_path() {
        assert_eq!(
            parse_artifact("circuit.qasm=out/c=1.qasm").unwrap(),
            ("circuit.qasm".into(), PathBuf::from("out/c=1.qasm"))
        );
        assert!(parse_artifact("circuit.qasm").is_err());
        assert!(parse_artifact("=path").is_err());
        assert!(parse_artifact("name=").is_err());
    }
}
