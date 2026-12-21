use std::{
    io::{Cursor, Read, Write},
    path::{Component, Path, PathBuf},
};

use clap::Args;
use graphql_client::GraphQLQuery;
use serde::Serialize;
use serde_json::{json, Map};

use super::common::{print_json, CommandResult, Failure};
use crate::{commands::GlobalArgs, error};

#[derive(GraphQLQuery)]
#[graphql(
    query_path = "src/graphql/competition_kit.graphql",
    schema_path = "schema.graphql",
    response_derives = "Debug"
)]
struct CompetitionKit;

/// The most a kit's files may weigh, unzipped.
const MAX_KIT_BYTES: u64 = 1024 * 1024 * 1024;

/// What `.env` is named: it holds the key, so only its owner reads it.
const ENV_FILE: &str = ".env";

#[derive(Args, Debug, Serialize)]
pub struct Kit {
    /// The competition's slug
    slug: String,
    /// Where to put the kit's files [default: ./SLUG]
    #[arg(long, value_name = "DIR")]
    dir: Option<PathBuf>,
    /// Write into DIR even if it isn't empty, replacing the kit's files
    /// (and keeping the others, e.g. `submission/`)
    #[arg(long)]
    force: bool,
    /// Print machine-readable JSON
    #[arg(long)]
    json: bool,
}

impl Kit {
    pub fn json(&self) -> bool {
        self.json
    }
}

/// Whether `dir` is missing or an empty directory.
fn is_empty_dir(dir: &Path) -> CommandResult<bool> {
    match std::fs::read_dir(dir) {
        Ok(mut entries) => Ok(entries.next().is_none()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(err) => Err(error::user(
            &format!("Can't use {} for the kit: {err}", dir.display()),
            "Pass another directory with --dir.",
        )
        .into()),
    }
}

/// The failure of a kit download the platform answered with `status` and
/// the message `body`.
fn kit_failure(status: reqwest::StatusCode, body: &str, slug: &str) -> Failure {
    use reqwest::StatusCode;
    let message = match body.trim() {
        "" => format!("Downloading the kit failed: {status}"),
        body => body.to_string(),
    };
    let (code, advice) = match status {
        StatusCode::UNAUTHORIZED => (
            "UNAUTHENTICATED",
            "Log in with `aqora login`, or pass an API key with --api-key.".to_string(),
        ),
        StatusCode::FORBIDDEN => (
            "NOT_A_COMPETITION_MEMBER",
            "Join the competition on aqora first.".to_string(),
        ),
        StatusCode::NOT_FOUND => (
            "COMPETITION_NOT_FOUND",
            format!("Check the competition's slug (`{slug}`)."),
        ),
        StatusCode::CONFLICT => (
            "COMPETITION_KIT_UNAVAILABLE",
            "The competition's host hasn't published its evaluator yet.".to_string(),
        ),
        StatusCode::PAYLOAD_TOO_LARGE => (
            "COMPETITION_KIT_TOO_LARGE",
            "Fork the evaluator on aqora instead.".to_string(),
        ),
        _ => {
            let mut failure = Failure::new(
                error::system(&message, "Try again in a moment."),
                None,
                [("status".to_string(), json!(status.as_u16()))]
                    .into_iter()
                    .collect(),
            );
            failure.transient = status.is_server_error();
            return failure;
        }
    };
    Failure::user(
        code,
        &message,
        &advice,
        [("status".to_string(), json!(status.as_u16()))]
            .into_iter()
            .collect(),
    )
}

fn unsafe_entry(name: &str) -> Failure {
    error::system(
        &format!("The kit holds a file at an unsafe path: {name}"),
        "Report it to aqora.",
    )
    .into()
}

/// A zip entry to write: its index, path relative to the kit's root, and
/// whether it is a directory.
struct Entry {
    index: usize,
    path: PathBuf,
    is_dir: bool,
}

/// The entries of the kit `archive`, relative to its root: the zip holds the
/// kit in a top-level directory (the competition's slug), which is left out.
/// Refuses entries that would land outside the kit (absolute paths, `..`)
/// and symlinks.
fn kit_entries<R: Read + std::io::Seek>(
    archive: &mut zip::ZipArchive<R>,
) -> CommandResult<Vec<Entry>> {
    let mut entries = Vec::with_capacity(archive.len());
    for index in 0..archive.len() {
        let file = archive
            .by_index(index)
            .map_err(|err| error::system(&format!("The kit is not a valid zip: {err}"), ""))?;
        let path = file
            .enclosed_name()
            .filter(|path| {
                path.components()
                    .all(|component| matches!(component, Component::Normal(_)))
            })
            .ok_or_else(|| unsafe_entry(file.name()))?;
        if file.is_symlink() {
            return Err(unsafe_entry(file.name()));
        }
        entries.push(Entry {
            index,
            path,
            is_dir: file.is_dir(),
        });
    }
    let root = entries
        .first()
        .and_then(|entry| entry.path.components().next())
        .map(|component| component.as_os_str().to_owned());
    let rooted = root.as_ref().is_some_and(|root| {
        entries.iter().all(|entry| {
            entry.path.starts_with(root) && (entry.is_dir || entry.path.components().count() > 1)
        })
    });
    if let (true, Some(root)) = (rooted, root) {
        entries.retain_mut(|entry| {
            entry.path = entry
                .path
                .strip_prefix(&root)
                .map(Path::to_path_buf)
                .unwrap_or_default();
            !entry.path.as_os_str().is_empty()
        });
    }
    Ok(entries)
}

/// Unzip the kit `zip` into `dir`; the files written, relative to it.
fn extract(zip: &[u8], dir: &Path) -> CommandResult<Vec<String>> {
    let mut archive = zip::ZipArchive::new(Cursor::new(zip))
        .map_err(|err| error::system(&format!("The kit is not a valid zip: {err}"), ""))?;
    // Every path is checked before anything is written.
    let entries = kit_entries(&mut archive)?;
    let write_error = |path: &Path, err: std::io::Error| -> Failure {
        error::user(
            &format!("Can't write {}: {err}", path.display()),
            "Check the directory's permissions, or pass another with --dir.",
        )
        .into()
    };
    std::fs::create_dir_all(dir).map_err(|err| write_error(dir, err))?;
    let mut written = Vec::new();
    let mut remaining = MAX_KIT_BYTES;
    for entry in entries {
        let target = dir.join(&entry.path);
        if entry.is_dir {
            std::fs::create_dir_all(&target).map_err(|err| write_error(&target, err))?;
            continue;
        }
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|err| write_error(parent, err))?;
        }
        // Replace a symlink rather than write through it.
        if target
            .symlink_metadata()
            .is_ok_and(|metadata| metadata.file_type().is_symlink())
        {
            std::fs::remove_file(&target).map_err(|err| write_error(&target, err))?;
        }
        let mut file = archive
            .by_index(entry.index)
            .map_err(|err| error::system(&format!("The kit is not a valid zip: {err}"), ""))?;
        let mut out = std::fs::File::create(&target).map_err(|err| write_error(&target, err))?;
        if entry.path == Path::new(ENV_FILE) {
            restrict(&out).map_err(|err| write_error(&target, err))?;
        }
        let copied = std::io::copy(&mut (&mut file).take(remaining + 1), &mut out)
            .map_err(|err| write_error(&target, err))?;
        if copied > remaining {
            return Err(error::system(
                &format!("The kit unzips to more than {MAX_KIT_BYTES} bytes"),
                "Fork the evaluator on aqora instead.",
            )
            .into());
        }
        remaining -= copied;
        out.flush().map_err(|err| write_error(&target, err))?;
        written.push(entry.path.to_string_lossy().replace('\\', "/"));
    }
    Ok(written)
}

/// Make `file` readable by its owner only.
fn restrict(file: &std::fs::File) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(not(unix))]
    let _ = file;
    Ok(())
}

pub async fn kit(args: Kit, global: GlobalArgs) -> CommandResult {
    let dir = args
        .dir
        .clone()
        .unwrap_or_else(|| PathBuf::from(&args.slug));
    // Before downloading, which replaces the key of the last download.
    if !args.force && !is_empty_dir(&dir)? {
        return Err(Failure::user(
            "DIRECTORY_NOT_EMPTY",
            &format!("{} is not empty", dir.display()),
            "Pass --force to write the kit's files into it anyway, or another directory with --dir.",
            [("directory".to_string(), json!(dir))].into_iter().collect(),
        ));
    }

    let client = global.graphql_client().await?;
    let competition = client
        .send::<CompetitionKit>(competition_kit::Variables {
            slug: args.slug.clone(),
        })
        .await?
        .competition_by_slug
        .ok_or_else(|| {
            Failure::user(
                "COMPETITION_NOT_FOUND",
                &format!("Competition `{}` not found", args.slug),
                "Check the competition's slug: it is the last part of its URL.",
                Map::new(),
            )
        })?;
    let Some(kit_url) = &competition.kit_url else {
        return Err(Failure::user(
            "COMPETITION_KIT_UNAVAILABLE",
            &format!("{} has no evaluator yet, so no kit", competition.title),
            "The competition's host hasn't published its evaluator yet.",
            Map::new(),
        ));
    };
    let url = global
        .aqora_url()?
        .join(kit_url)
        .map_err(error::Error::from)?;

    let pb = if args.json {
        indicatif::ProgressBar::hidden()
    } else {
        let pb = global.spinner();
        pb.set_message("Downloading the kit");
        pb
    };
    let response = client.s3_get_response(url).await?;
    let status = response.status();
    let body = response.into_body().bytes().await?;
    if !status.is_success() {
        pb.finish_and_clear();
        return Err(kit_failure(
            status,
            &String::from_utf8_lossy(&body),
            &args.slug,
        ));
    }
    pb.set_message("Unzipping the kit");
    let files = {
        let dir = dir.clone();
        tokio::task::spawn_blocking(move || extract(&body, &dir))
            .await
            .map_err(|err| error::system(&format!("Unzipping the kit failed: {err}"), ""))??
    };
    pb.finish_and_clear();

    let notebook = competition
        .evaluator
        .as_ref()
        .map(|evaluator| evaluator.notebook.clone());
    if args.json {
        return print_json(&json!({
            "competition": { "id": competition.id, "slug": competition.slug },
            "directory": dir,
            "notebook": notebook,
            "files": files,
        }));
    }

    let artifacts = competition
        .artifacts
        .iter()
        .map(|artifact| {
            let mut notes = Vec::new();
            if artifact.optional {
                notes.push("optional");
            }
            if !artifact.evaluated {
                notes.push("not evaluated");
            }
            if notes.is_empty() {
                format!("`{}`", artifact.name)
            } else {
                format!("`{}` ({})", artifact.name, notes.join(", "))
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let shown = dir.display();
    println!("Downloaded the kit of {} into {shown}", competition.title);
    println!();
    println!("Next:");
    if artifacts.is_empty() {
        println!("  1. Make a submission/ directory in {shown}");
    } else {
        println!("  1. Put your submission's files in {shown}/submission/: {artifacts}");
    }
    println!(
        "  2. Evaluate it: cd {shown} && uv run {}",
        notebook.as_deref().unwrap_or("<the evaluator notebook>")
    );
    println!(
        "  3. Submit it: aqora competition submit {} submission/",
        competition.slug
    );
    println!();
    println!("{shown}/{ENV_FILE} holds an API key of yours: never share or commit it.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn zip_of(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default();
        for (name, content) in entries {
            if name.ends_with('/') {
                zip.add_directory(*name, options).unwrap();
            } else {
                zip.start_file(*name, options).unwrap();
                zip.write_all(content).unwrap();
            }
        }
        zip.finish().unwrap().into_inner()
    }

    #[test]
    fn the_kit_lands_in_the_directory_without_its_root() {
        let dir = tempfile::tempdir().unwrap();
        let zip = zip_of(&[
            ("my-comp/evaluator.py", b"import marimo"),
            ("my-comp/.env", b"AQORA_API_KEY=aq.k\n"),
            ("my-comp/data/", b""),
            ("my-comp/data/sample.json", b"{}"),
        ]);
        let files = extract(&zip, dir.path()).unwrap();
        assert_eq!(files, ["evaluator.py", ".env", "data/sample.json"]);
        assert_eq!(
            std::fs::read(dir.path().join("evaluator.py")).unwrap(),
            b"import marimo"
        );
        assert!(dir.path().join("data/sample.json").is_file());
        assert!(!dir.path().join("my-comp").exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(dir.path().join(".env"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    #[test]
    fn a_kit_without_a_root_lands_as_is() {
        let dir = tempfile::tempdir().unwrap();
        let zip = zip_of(&[("evaluator.py", b"x"), ("data/a.json", b"{}")]);
        let files = extract(&zip, dir.path()).unwrap();
        assert_eq!(files, ["evaluator.py", "data/a.json"]);
    }

    #[test]
    fn paths_out_of_the_kit_are_refused() {
        for name in ["../evil.py", "/etc/evil", "kit/../../evil.py"] {
            let dir = tempfile::tempdir().unwrap();
            let target = dir.path().join("kit");
            let zip = zip_of(&[("kit/ok.py", b"x"), (name, b"evil")]);
            let failure = extract(&zip, &target).expect_err(name);
            assert!(
                failure.details["message"]
                    .as_str()
                    .unwrap()
                    .contains("unsafe path"),
                "{name}"
            );
            // Nothing is written.
            assert!(!target.exists(), "{name}");
        }
    }

    #[test]
    fn a_non_empty_directory_is_not_empty() {
        let dir = tempfile::tempdir().unwrap();
        assert!(is_empty_dir(&dir.path().join("missing")).unwrap());
        assert!(is_empty_dir(dir.path()).unwrap());
        std::fs::write(dir.path().join("x"), "").unwrap();
        assert!(!is_empty_dir(dir.path()).unwrap());
    }

    #[test]
    fn download_errors_say_what_to_do() {
        let failure = kit_failure(
            reqwest::StatusCode::FORBIDDEN,
            "Join the competition to download its kit",
            "c",
        );
        assert_eq!(failure.details["code"], "NOT_A_COMPETITION_MEMBER");
        assert_eq!(failure.details["kind"], "user");
        assert_eq!(
            failure.details["message"],
            "Join the competition to download its kit"
        );
        assert_eq!(failure.details["status"], 403);
        let failure = kit_failure(reqwest::StatusCode::BAD_GATEWAY, "", "c");
        assert_eq!(failure.details["kind"], "system");
        assert!(failure.transient);
    }
}
