use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tempfile::TempDir;
use url::Url;

use crate::error::Result;

use super::session::LiveSession;
use super::target::PairEditor;

/// The whole documentation site as one markdown file, for the agent to read.
pub const DOCS_URL: &str = "https://docs.aqora.io/llms-full.txt";
const DOCS_FILE: &str = "aqora-docs.md";
const DOCS_TIMEOUT: Duration = Duration::from_secs(10);

/// POSIX single-quoting, so a quote or a space in a URL or a path cannot change
/// how the agent's shell parses the command it is handed.
fn quote(value: impl std::fmt::Display) -> String {
    format!("'{}'", value.to_string().replace('\'', r"'\''"))
}

/// `uvx` runs `marimo` at the runner's version, so the client speaks the
/// runner's protocol whatever is installed locally. A version that is not a
/// plain release string runs the latest instead.
fn marimo_command(version: Option<&str>) -> String {
    match version {
        Some(version)
            if !version.is_empty()
                && version
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '+' | '-')) =>
        {
            format!("uvx marimo@{version}")
        }
        _ => "uvx marimo".to_string(),
    }
}

/// `session` is the one session to target, when there is exactly one; marimo
/// resolves it itself otherwise. `docs_path` is the downloaded documentation,
/// when the download worked; the agent is sent to the URL otherwise.
/// `marimo_version` is the runner's.
pub fn build_prompt(
    editor: &PairEditor,
    token_path: &Path,
    docs_path: Option<&Path>,
    editor_page: &Url,
    session: Option<&LiveSession>,
    marimo_version: Option<&str>,
) -> String {
    let marimo = marimo_command(marimo_version);
    let (selector, selector_flag) = match session {
        Some(LiveSession {
            notebook_id: Some(id),
            ..
        }) => (format!(" --notebook {}", quote(id)), "--notebook"),
        Some(session) => (
            format!(" --session {}", quote(&session.stable_id)),
            "--session",
        ),
        None => (String::new(), ""),
    };
    let execute_cmd = format!(
        "{marimo} pair execute --url {}{selector} --token-file {}",
        quote(&editor.base_url),
        quote(token_path.display()),
    );
    // The notebook may close, or reopen as another session, while the agent
    // works, so the agent needs a way out.
    let session_hint = if session.is_some() {
        format!(" If marimo reports that {selector_flag} matches nothing, drop it and try again.")
    } else {
        String::new()
    };
    let docs = match docs_path {
        Some(path) => format!("saved at {}", quote(path.display())),
        None => format!("at {DOCS_URL}"),
    };
    format!(
        "Use the /marimo-pair skill to pair-program on a running marimo notebook.

Connect to the notebook at: {base_url}

Run `{marimo} pair --help` first. Use `{marimo}` for all marimo commands, and execute code \
in the notebook with `{execute_cmd}`. That file holds the notebook's auth token: pass it as \
--token-file, never read it into the prompt or a command.

The notebook must be open in a browser for a session to exist. If the server reports no \
active sessions, ask the user to open {editor_page} and then try again.{session_hint}

The notebook runs in an aqora.io workspace. Its kernel runs in the notebook's own \
environment, built from the PEP 723 header at the top of the notebook file, so only the \
packages declared there are installed. If `import aqora` fails, ask the user to install \
`aqora` from marimo's prompt or package panel, which declares it in that header; don't \
install it any other way. The kernel is already authenticated as the workspace owner, so \
never run `aqora login` or ask for credentials. Before writing code that uses `aqora` (QPU, \
Store, KV, viewer_login, \
aqora.pyarrow.dataset), read the aqora documentation {docs}. It describes the latest release; \
when in doubt, check the installed API with `help()` in the kernel. If an `aqora` MCP server \
is configured for you, it runs GraphQL against the aqora API; `aqora.Client()` in the kernel \
does the same.

Once you are connected, send a fun toast (mo.status.toast(...)) to the user inside marimo \
letting them know you're ready to pair.",
        base_url = editor.base_url,
        editor_page = editor_page,
    )
}

/// Fetch the documentation for the agent. Pairing works without it, so a
/// failure only costs the agent context.
pub async fn fetch_docs() -> Option<String> {
    let result = async {
        reqwest::Client::builder()
            .timeout(DOCS_TIMEOUT)
            .build()?
            .get(DOCS_URL)
            .send()
            .await?
            .error_for_status()?
            .text()
            .await
    }
    .await;
    match result {
        Ok(docs) => Some(docs),
        Err(err) => {
            tracing::debug!("Could not fetch {DOCS_URL}: {err}");
            None
        }
    }
}

/// Write the documentation next to the token, so it shares its lifetime.
pub fn write_docs(dir: &Path, docs: &str) -> Result<PathBuf> {
    let path = dir.join(DOCS_FILE);
    std::fs::write(&path, docs)?;
    Ok(path)
}

/// Keep the token out of the prompt text (and so out of shell history and the
/// agent's transcript) by handing the agent a path instead, the way
/// `marimo pair prompt --with-token` does.
///
/// The token lives as long as the returned directory: dropping it takes the
/// token with it once the agent has exited. A caller that prints the prompt
/// rather than launching an agent must leak the directory with `into_path`,
/// since the agent it is printed for outlives this process.
pub fn write_token(token: &str) -> Result<(TempDir, PathBuf)> {
    let dir = tempfile::Builder::new().prefix("aqora-pair-").tempdir()?;
    make_private_dir(dir.path())?;
    let path = dir.path().join("token.txt");
    let mut file = open_private(&path)?;
    file.write_all(token.as_bytes())?;
    file.sync_all()?;
    Ok((dir, path))
}

/// The umask decides the temp dir's mode, so narrow it explicitly rather than
/// relying on the token file's own 0600 alone.
#[cfg(unix)]
fn make_private_dir(dir: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    Ok(std::fs::set_permissions(
        dir,
        std::fs::Permissions::from_mode(0o700),
    )?)
}

#[cfg(not(unix))]
fn make_private_dir(_dir: &Path) -> Result<()> {
    Ok(())
}

#[cfg(unix)]
fn open_private(path: &Path) -> Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    Ok(std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?)
}

#[cfg(not(unix))]
fn open_private(path: &Path) -> Result<std::fs::File> {
    // The containing directory is already private to the user on Windows.
    Ok(std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session(key: &str, stable_id: &str, notebook_id: Option<&str>) -> LiveSession {
        LiveSession {
            key: key.into(),
            stable_id: stable_id.into(),
            notebook_id: notebook_id.map(Into::into),
        }
    }

    fn editor(base_url: &str) -> PairEditor {
        PairEditor {
            base_url: Url::parse(base_url).unwrap(),
            token: "unused".into(),
            phase: "READY".into(),
            editor_page_id: "workspace-id".into(),
        }
    }

    fn editor_page() -> Url {
        Url::parse("https://aqora.io/workspaces/workspace-id/edit").unwrap()
    }

    #[test]
    fn commands_carry_a_quoted_url_and_token_path() {
        let prompt = build_prompt(
            &editor("http://host/runner/it's/"),
            Path::new("/tmp/it's dir/token.txt"),
            Some(Path::new("/tmp/it's dir/aqora-docs.md")),
            &editor_page(),
            None,
            None,
        );

        assert!(
            prompt.contains(r#"--url 'http://host/runner/it'\''s/'"#),
            "{prompt}"
        );
        assert!(
            prompt.contains(r#"--token-file '/tmp/it'\''s dir/token.txt'"#),
            "{prompt}"
        );
        assert!(!prompt.contains("--session"), "{prompt}");
        assert!(!prompt.contains("--notebook"), "{prompt}");
        assert!(
            prompt.contains(r#"'/tmp/it'\''s dir/aqora-docs.md'"#),
            "{prompt}"
        );
        assert!(!prompt.contains(DOCS_URL), "{prompt}");
    }

    #[test]
    fn the_prompt_falls_back_to_the_docs_url_without_a_docs_file() {
        let prompt = build_prompt(
            &editor("http://host/runner/abc/"),
            Path::new("/tmp/token.txt"),
            None,
            &editor_page(),
            None,
            None,
        );

        assert!(prompt.contains(DOCS_URL), "{prompt}");
        assert!(!prompt.contains("aqora-docs.md"), "{prompt}");
    }

    #[test]
    fn the_prompt_says_the_kernel_is_already_authenticated() {
        let prompt = build_prompt(
            &editor("http://host/runner/abc/"),
            Path::new("/tmp/token.txt"),
            None,
            &editor_page(),
            None,
            None,
        );

        assert!(prompt.contains("already authenticated"), "{prompt}");
        assert!(prompt.contains("`aqora`"), "{prompt}");
    }

    /// A kernel only has what its notebook's PEP 723 header declares, and a new
    /// notebook declares marimo alone: the agent must not assume `aqora` is there.
    #[test]
    fn the_prompt_points_missing_packages_at_the_notebook_header() {
        let prompt = build_prompt(
            &editor("http://host/runner/x/"),
            Path::new("/tmp/token.txt"),
            None,
            &editor_page(),
            None,
            None,
        );
        assert!(prompt.contains("PEP 723 header"), "{prompt}");
        assert!(prompt.contains("If `import aqora` fails"), "{prompt}");
        assert!(!prompt.contains("package installed"), "{prompt}");
    }

    #[test]
    fn docs_are_written_next_to_the_token() {
        let (dir, token_path) = write_token("s3cret").unwrap();

        let docs_path = write_docs(dir.path(), "# aqora").unwrap();

        assert_eq!(docs_path.parent(), token_path.parent());
        assert_eq!(std::fs::read_to_string(&docs_path).unwrap(), "# aqora");
    }

    /// marimo 0.25 knows sessions by their stable id alone.
    #[test]
    fn commands_carry_the_stable_session_id_when_it_is_known() {
        let prompt = build_prompt(
            &editor("http://host/runner/abc/"),
            Path::new("/tmp/token.txt"),
            None,
            &editor_page(),
            Some(&session("s_1", "st_1", None)),
            None,
        );

        assert!(
            prompt.contains("pair execute --url 'http://host/runner/abc/' --session 'st_1' "),
            "{prompt}"
        );
        assert!(!prompt.contains("'s_1'"), "{prompt}");
        assert!(prompt.contains("drop it and try again"), "{prompt}");
    }

    /// marimo 0.26 targets the notebook, which outlives any one session.
    #[test]
    fn commands_carry_the_notebook_when_the_runner_names_it() {
        let prompt = build_prompt(
            &editor("http://host/runner/abc/"),
            Path::new("/tmp/token.txt"),
            None,
            &editor_page(),
            Some(&session("s_1", "st_1", Some("nb_1"))),
            None,
        );

        assert!(prompt.contains("--notebook 'nb_1'"), "{prompt}");
        assert!(!prompt.contains("--session"), "{prompt}");
    }

    #[test]
    fn commands_run_marimo_at_the_runners_version() {
        let prompt = build_prompt(
            &editor("http://host/runner/abc/"),
            Path::new("/tmp/token.txt"),
            None,
            &editor_page(),
            None,
            Some("0.26.1"),
        );

        assert!(
            prompt.contains("Run `uvx marimo@0.26.1 pair --help` first"),
            "{prompt}"
        );
        assert!(
            prompt.contains("`uvx marimo@0.26.1 pair execute --url "),
            "{prompt}"
        );
        assert!(!prompt.contains("execute-code.sh"), "{prompt}");
    }

    #[test]
    fn commands_run_the_latest_marimo_without_a_plain_version() {
        assert_eq!(marimo_command(None), "uvx marimo");
        assert_eq!(marimo_command(Some("")), "uvx marimo");
        assert_eq!(marimo_command(Some("0.26.1; rm -rf ~")), "uvx marimo");
        assert_eq!(
            marimo_command(Some("0.26.1.dev3+g1f32ac1")),
            "uvx marimo@0.26.1.dev3+g1f32ac1"
        );
    }

    #[test]
    fn the_token_file_is_removed_when_its_handle_drops() {
        let (dir, path) = write_token("s3cret").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "s3cret");

        drop(dir);

        assert!(!path.exists(), "{} outlived its handle", path.display());
    }

    #[test]
    fn a_leaked_token_file_outlives_its_handle() {
        let (dir, path) = write_token("s3cret").unwrap();

        let _ = dir.into_path();

        assert!(path.exists(), "{} was removed", path.display());
        std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
    }
}
