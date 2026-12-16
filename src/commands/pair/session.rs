use std::time::Duration;

use indicatif::ProgressBar;
use url::Url;

use crate::error::{self, Result};

use super::target::PairEditor;

const POLL_INTERVAL: Duration = Duration::from_secs(1);
const TIMEOUT: Duration = Duration::from_secs(60);
/// Bounds one probe. A runner that accepts a connection and then goes quiet
/// would otherwise hang the poll loop straight through its deadline.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// The runner's `/api/sessions`, which is what `marimo pair` uses to find a
/// session. A session only exists while the notebook is open in a browser, and
/// the prompt is useless without one.
pub struct Sessions {
    client: reqwest::Client,
    url: Url,
    version_url: Url,
    token: String,
}

/// One notebook open in a browser.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveSession {
    /// What `/api/sessions` files it under: the browser tab's session id, which
    /// marimo's pairing dialog shows.
    pub key: String,
    /// The id `marimo pair --session` takes, which survives reconnects.
    pub stable_id: String,
    /// The notebook `marimo pair --notebook` takes, from marimo 0.26 on.
    pub notebook_id: Option<String>,
}

impl Sessions {
    pub fn new(editor: &PairEditor, allow_insecure_host: bool) -> Result<Self> {
        // The runner URL may arrive without a trailing slash, which would make
        // `join` replace its last path segment instead of appending.
        let mut base = editor.base_url.clone();
        if !base.path().ends_with('/') {
            base.set_path(&format!("{}/", base.path()));
        }
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(allow_insecure_host)
            .timeout(REQUEST_TIMEOUT)
            .build()?;
        Ok(Self {
            client,
            url: base.join("api/sessions")?,
            version_url: base.join("api/version")?,
            token: editor.token.clone(),
        })
    }

    /// The runner's marimo version. A `marimo pair` client at that version is
    /// sure to speak the runner's protocol.
    pub async fn version(&self) -> Option<String> {
        let result = async {
            self.client
                .get(self.version_url.clone())
                .bearer_auth(&self.token)
                .send()
                .await?
                .error_for_status()?
                .text()
                .await
        }
        .await;
        match result {
            Ok(version) => Some(version.trim().to_string()),
            Err(err) => {
                tracing::debug!(
                    "Could not read the version from {}: {err}",
                    self.version_url
                );
                None
            }
        }
    }

    /// The sessions live right now. A runner that is still starting
    /// refuses connections and answers errors, so anything that is not a clear
    /// answer counts as "none yet" — the caller decides how long to keep asking.
    pub async fn live(&self) -> Vec<LiveSession> {
        match self.query().await {
            Ok(live) => live,
            Err(err) => {
                tracing::debug!("Could not read sessions from {}: {err}", self.url);
                Vec::new()
            }
        }
    }

    async fn query(&self) -> Result<Vec<LiveSession>> {
        let response = self
            .client
            .get(self.url.clone())
            .bearer_auth(&self.token)
            .send()
            .await?
            .error_for_status()?;
        parse_sessions(&response.bytes().await?)
    }

    /// Poll until the notebook connects, or give up.
    pub async fn wait(&self, pb: &ProgressBar, editor_page: &Url) -> Result<Vec<LiveSession>> {
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        loop {
            let live = self.live().await;
            if !live.is_empty() {
                return Ok(live);
            }
            // Give up rather than sleeping through the deadline first.
            if tokio::time::Instant::now() + POLL_INTERVAL >= deadline {
                break;
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
        pb.finish_and_clear();
        Err(error::user(
            "The notebook never connected",
            &format!(
                "Pairing needs the notebook open in a browser. Open {editor_page} and \
                 try again."
            ),
        ))
    }
}

/// `/api/sessions` answers an object keyed by session id, so an empty object
/// means no notebook is open. Each value carries the stable `session_id`, and
/// from marimo 0.26 on the `notebook_id`.
fn parse_sessions(body: &[u8]) -> Result<Vec<LiveSession>> {
    let sessions: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(body)?;
    Ok(sessions
        .into_iter()
        .map(|(key, info)| {
            let field = |name: &str| info.get(name).and_then(|v| v.as_str()).map(str::to_string);
            LiveSession {
                stable_id: field("session_id").unwrap_or_else(|| key.clone()),
                notebook_id: field("notebook_id"),
                key,
            }
        })
        .collect())
}

/// The session the prompt targets: the one asked for, by either id, so long as
/// it is live, else the one live session. Several live and none asked for means
/// the notebook is open in more than one tab with no telling which the user
/// means, so the agent picks.
pub fn choose<'a>(asked: Option<&str>, live: &'a [LiveSession]) -> Result<Option<&'a LiveSession>> {
    match (asked, live) {
        (Some(id), _) => live
            .iter()
            .find(|s| s.key == id || s.stable_id == id)
            .map(Some)
            .ok_or_else(|| {
                let keys: Vec<&str> = live.iter().map(|s| s.key.as_str()).collect();
                error::user(
                    &format!("Session {id} is not open on the runner"),
                    &format!(
                        "The live sessions are: {}. Pass one of those, or drop --session.",
                        keys.join(", ")
                    ),
                )
            }),
        (None, [only]) => Ok(Some(only)),
        (None, _) => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A one-shot HTTP server standing in for the runner. Returns the URL it is
    /// serving and the request it received.
    async fn serve_once(body: &'static str) -> (Url, tokio::task::JoinHandle<String>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!(
            "http://{}/runner/abc/",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buf = [0u8; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let read = stream.read(&mut buf).await.unwrap();
                if read == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..read]);
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.flush().await.unwrap();
            String::from_utf8_lossy(&request).into_owned()
        });
        (url, handle)
    }

    fn session(key: &str, stable_id: &str, notebook_id: Option<&str>) -> LiveSession {
        LiveSession {
            key: key.into(),
            stable_id: stable_id.into(),
            notebook_id: notebook_id.map(Into::into),
        }
    }

    fn editor(base_url: Url) -> PairEditor {
        PairEditor {
            base_url,
            token: "s3cret".into(),
            phase: "Running".into(),
            editor_page_id: "id".into(),
        }
    }

    #[tokio::test]
    async fn asks_the_runner_for_its_sessions_with_the_token() {
        let (url, served) =
            serve_once(r#"{"s_1": {"session_id": "st_1", "path": "overview.py"}}"#).await;
        let sessions = Sessions::new(&editor(url), false).unwrap();

        assert_eq!(sessions.live().await, [session("s_1", "st_1", None)]);

        let request = served.await.unwrap().to_lowercase();
        assert!(
            request.contains("get /runner/abc/api/sessions "),
            "{request}"
        );
        assert!(
            request.contains("authorization: bearer s3cret"),
            "{request}"
        );
    }

    /// A runner that accepts the connection and then goes quiet would otherwise
    /// hang the poll loop past its deadline, forever.
    #[tokio::test]
    async fn gives_up_on_a_runner_that_never_answers() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!(
            "http://{}/runner/abc/",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        // Hold the connection open rather than dropping it, which would answer
        // the request with a reset.
        let _silent = tokio::spawn(async move {
            let _connection = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let sessions = Sessions::new(&editor(url), false).unwrap();

        let live = tokio::time::timeout(Duration::from_secs(15), sessions.live())
            .await
            .expect("live never gave up");

        assert!(live.is_empty());
    }

    #[tokio::test]
    async fn asks_the_runner_for_its_version_with_the_token() {
        let (url, served) = serve_once("0.26.1\n").await;
        let sessions = Sessions::new(&editor(url), false).unwrap();

        assert_eq!(sessions.version().await.as_deref(), Some("0.26.1"));

        let request = served.await.unwrap().to_lowercase();
        assert!(
            request.contains("get /runner/abc/api/version "),
            "{request}"
        );
        assert!(
            request.contains("authorization: bearer s3cret"),
            "{request}"
        );
    }

    #[tokio::test]
    async fn nothing_is_live_when_the_runner_reports_no_sessions() {
        let (url, _served) = serve_once("{}").await;
        let sessions = Sessions::new(&editor(url), false).unwrap();

        assert!(sessions.live().await.is_empty());
    }

    #[test]
    fn no_sessions_when_the_map_is_empty() {
        assert!(parse_sessions(b"{}").unwrap().is_empty());
    }

    #[test]
    fn sessions_from_marimo_0_25_have_no_notebook() {
        let body = br#"{"s_1234": {"session_id": "st_1", "filename": "overview.py", "path": "/notebooks/overview.py"}}"#;
        assert_eq!(
            parse_sessions(body).unwrap(),
            [session("s_1234", "st_1", None)]
        );
    }

    #[test]
    fn sessions_from_marimo_0_26_name_their_notebook() {
        let body = br#"{"s_1234": {"session_id": "st_1", "notebook_id": "nb_1", "filename": "overview.py", "path": "/notebooks/overview.py"}}"#;
        assert_eq!(
            parse_sessions(body).unwrap(),
            [session("s_1234", "st_1", Some("nb_1"))]
        );
    }

    #[test]
    fn a_session_without_a_stable_id_goes_by_its_key() {
        let body = br#"{"s_1234": {"path": "/notebooks/overview.py"}}"#;
        assert_eq!(
            parse_sessions(body).unwrap(),
            [session("s_1234", "s_1234", None)]
        );
    }

    #[test]
    fn errors_on_a_body_that_is_not_json() {
        assert!(parse_sessions(b"<html>not marimo</html>").is_err());
    }

    #[test]
    fn the_session_is_known_when_exactly_one_is_live() {
        let one = [session("s_1", "st_1", None)];
        assert_eq!(choose(None, &one).unwrap(), Some(&one[0]));
    }

    #[test]
    fn no_session_is_known_with_none_or_several_live() {
        assert_eq!(choose(None, &[]).unwrap(), None);
        let two = [session("s_1", "st_1", None), session("s_2", "st_2", None)];
        assert_eq!(choose(None, &two).unwrap(), None);
    }

    /// marimo's pairing dialog shows the browser's session id, and
    /// `marimo pair list` the stable one: either picks the session.
    #[test]
    fn an_asked_for_session_is_used_when_it_is_live_by_either_id() {
        let two = [session("s_1", "st_1", None), session("s_2", "st_2", None)];
        assert_eq!(choose(Some("s_2"), &two).unwrap(), Some(&two[1]));
        assert_eq!(choose(Some("st_2"), &two).unwrap(), Some(&two[1]));
    }

    #[test]
    fn an_asked_for_session_that_is_not_live_is_an_error() {
        let err = choose(Some("s_9"), &[session("s_1", "st_1", None)]).unwrap_err();
        assert!(err.is_user());
        assert!(err.to_string().contains("s_9"), "{err}");
        assert!(err.to_string().contains("s_1"), "{err}");
    }
}
