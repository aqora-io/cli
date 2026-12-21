use std::{borrow::Cow, ffi::OsString, sync::Arc, time::Duration};

use aqora_client::{
    credentials::{BearerToken, CredentialsLayer},
    s3::S3Range,
    Client, ClientOptions,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use pyo3::{
    exceptions::PyValueError,
    import_exception,
    prelude::*,
    types::{PyBytes, PyDict, PyString},
};
use pyo3_async_runtimes::tokio::future_into_py;
use tokio::sync::{Mutex, RwLock};
use tokio_util::task::AbortOnDropHandle;
use url::Url;

use crate::{
    dirs::config_home,
    dotenv::{self, DotEnv},
    graphql_client::{api_key_client, authenticate_client, unauthenticated_client},
    kv::{Kv, StoreObject},
    oauth2::{
        exchange_code, new_authorization_request, oauth2_workspace_client_query, spawn_first_code,
        subscribe_code, AuthorizationRequest, IssuedTokens, Oauth2WorkspaceClientQuery,
        ViewerCredentials,
    },
    store::{
        create_store_credentials, CredentialSource, Fetched, Precondition, PutError, Store,
        StoreCredentials,
    },
    workspace::download_workspace_notebook,
};

#[pyfunction]
pub fn main(py: Python<'_>) -> PyResult<()> {
    let _sentry = crate::sentry::setup();
    let sys = py.import("sys")?;
    let argv = sys.getattr("argv")?.extract::<Vec<OsString>>()?;
    let program_path: std::path::PathBuf = argv[0].as_os_str().into();
    let exit_code = py.detach(|| crate::run(argv, program_path));
    sys.getattr("exit")?.call1((exit_code,))?;
    Ok(())
}

import_exception!(aqora, ClientError);

/// How long `ViewerAuthorization.wait` waits for the viewer to sign in by default.
const DEFAULT_AUTHORIZATION_TIMEOUT_SEC: f64 = 600.0;

fn client_error(error: crate::error::Error) -> PyErr {
    ClientError::new_err((error.message(),))
}

/// A `ClientError` for a GraphQL request that failed, with the HTTP `status`
/// the platform answered with, if it was an error status.
fn graphql_request_error(error: aqora_client::Error) -> PyErr {
    let status = match &error {
        aqora_client::Error::BadStatus(status) => Some(status.as_u16()),
        _ => None,
    };
    let err = ClientError::new_err((error.to_string(),));
    if let Some(status) = status {
        Python::attach(|py| {
            if let Err(setattr_error) = err.value(py).setattr("status", status) {
                tracing::warn!("Could not set ClientError.status: {setattr_error}");
            }
        });
    }
    err
}

fn program_format(value: u16) -> PyResult<qio::QuantumProgramSerializationFormat> {
    let unknown = || {
        PyValueError::new_err(format!(
            "unknown quantum program serialization format: {value}"
        ))
    };
    // qio marks `UnknownSerializationFormat` `#[serde(other)]`, so deserializing
    // an unrecognized discriminant silently yields it instead of failing. Reject
    // it here rather than encoding a program the backend can't interpret.
    let format: qio::QuantumProgramSerializationFormat =
        serde_json::from_value(value.into()).map_err(|_| unknown())?;
    if value != qio::QuantumProgramSerializationFormat::UnknownSerializationFormat as u16
        && format == qio::QuantumProgramSerializationFormat::UnknownSerializationFormat
    {
        return Err(unknown());
    }
    Ok(format)
}

fn compressed<T: Clone>(
    serialization: qio::Serialization<T>,
    compress: bool,
) -> PyResult<qio::Serialization<T>> {
    if compress {
        serialization
            .to_compression(qio::CompressionFormat::ZlibBase64V1)
            .map_err(|error| PyValueError::new_err(error.to_string()))
    } else {
        Ok(serialization)
    }
}

/// Build a qio `QuantumComputationModel` JSON payload from `(serialization,
/// serialization_format)` pairs, optionally zlib+base64 compressing each
/// program. `wasm_module` is the base64 bytecode of a WASM module the
/// programs call into, embedded in the model and compressed alike.
#[pyfunction]
#[pyo3(signature = (programs, *, user_agent, backend_name, compress, wasm_module=None))]
fn qio_build_model_payload(
    programs: Vec<(String, u16)>,
    user_agent: String,
    backend_name: String,
    compress: bool,
    wasm_module: Option<String>,
) -> PyResult<String> {
    let programs = programs
        .into_iter()
        .map(|(serialization, format)| {
            compressed(
                qio::QuantumProgram::new(serialization, program_format(format)?),
                compress,
            )
        })
        .collect::<PyResult<Vec<_>>>()?;
    let wasm_module = wasm_module
        .map(|bytecode| {
            compressed(
                qio::WasmModule::new(bytecode, qio::WasmModuleSerializationFormat::WasmV1),
                compress,
            )
        })
        .transpose()?;
    qio::QuantumComputationModel {
        programs,
        noise_model: None,
        client: Some(qio::ClientData { user_agent }),
        backend: Some(qio::BackendData {
            name: backend_name,
            version: None,
            options: None,
        }),
        wasm_module,
    }
    .to_json_str()
    .map_err(|error| PyValueError::new_err(error.to_string()))
}

/// Parse a qio result payload into `(serialization_format, serialization)`,
/// decompressing as needed. The serialization format is kept as a raw integer
/// so formats newer than this build still pass through.
#[pyfunction]
fn qio_parse_result_payload(payload: &str) -> PyResult<(u16, String)> {
    let result: qio::Serialization<u16> = qio::parse_json_str(payload)
        .map_err(|error| PyValueError::new_err(format!("invalid result payload: {error}")))?;
    let result = result
        .to_compression(qio::CompressionFormat::None)
        .map_err(|error| PyValueError::new_err(format!("invalid result compression: {error}")))?;
    Ok((result.serialization_format, result.serialization))
}

#[pyclass(frozen, name = "Client", module = "aqora")]
struct PyClient {
    url: Url,
    options: ClientOptions,
    inner: Arc<RwLock<PyClientInner>>,
    /// The scopes the viewer granted this client, for clients built from a
    /// viewer authorization.
    granted_scopes: Option<Vec<String>>,
    /// The credentials behind such a client, shared with its request layer.
    viewer: Option<Arc<ViewerCredentials>>,
}

struct PyClientInner {
    client: Client,
    authenticated: bool,
}

fn get_environ<'py>(py: Python<'py>, key: &str) -> PyResult<Option<String>> {
    let os = py.import(pyo3::intern!(py, "os"))?;
    let value = os
        .getattr("environ")?
        .call_method1(pyo3::intern!(py, "get"), (key,))?;
    if value.is_none() {
        Ok(None)
    } else {
        Ok(Some(value.extract()?))
    }
}

/// The OAuth2 client this workspace runner authorizes viewers for, or `None`
/// when the request was not made with a runner api key.
async fn workspace_oauth2_client(
    base: &Client,
) -> PyResult<Option<oauth2_workspace_client_query::Oauth2WorkspaceClientQueryOauth2WorkspaceClient>>
{
    Ok(base
        .send::<Oauth2WorkspaceClientQuery>(oauth2_workspace_client_query::Variables)
        .await
        .map_err(|error| client_error(error.into()))?
        .oauth2_workspace_client)
}

/// A client authenticating as the viewer `tokens` were issued for, refreshing
/// them through `base`.
fn viewer_client(
    url: Url,
    options: ClientOptions,
    base: Client,
    client_id: String,
    tokens: IssuedTokens,
) -> PyResult<PyClient> {
    let granted_scopes = tokens
        .scope
        .split_whitespace()
        .map(ToString::to_string)
        .collect();
    let viewer = Arc::new(ViewerCredentials::new(base, client_id, tokens));
    let mut client = unauthenticated_client(url.clone(), options.clone()).map_err(client_error)?;
    client
        .graphql_layer(CredentialsLayer::from_arc(Arc::clone(&viewer)))
        .s3_layer(CredentialsLayer::from_arc(Arc::clone(&viewer)));
    Ok(PyClient {
        url,
        options,
        inner: Arc::new(RwLock::new(PyClientInner {
            client,
            authenticated: true,
        })),
        granted_scopes: Some(granted_scopes),
        viewer: Some(viewer),
    })
}

#[pymethods]
impl PyClient {
    #[new]
    #[pyo3(signature = (url=None, *, allow_insecure_host=None))]
    fn new<'py>(
        py: Python<'py>,
        url: Option<&str>,
        allow_insecure_host: Option<bool>,
    ) -> PyResult<Self> {
        let url = url
            .map_or_else(
                || {
                    PyResult::Ok(
                        get_environ(py, dotenv::URL_VAR)?
                            .filter(|url| !url.is_empty())
                            .or_else(|| DotEnv::current().url)
                            .map_or(Cow::Borrowed("https://aqora.io"), Cow::Owned),
                    )
                },
                |url| Ok(Cow::Borrowed(url)),
            )?
            .parse::<Url>()
            .map_err(|error| PyValueError::new_err((error.to_string(),)))?;
        let allow_insecure_host = allow_insecure_host.map_or_else(
            || {
                PyResult::Ok(
                    get_environ(py, "AQORA_ALLOW_INSECURE_HOST")?
                        .map(|value| value.parse::<bool>())
                        .transpose()
                        .map_err(|error| PyValueError::new_err(error.to_string()))?
                        .unwrap_or(false),
                )
            },
            |allow_insecure_host| Ok(allow_insecure_host),
        )?;
        let options = ClientOptions {
            allow_insecure_host,
        };
        let client = unauthenticated_client(url.clone(), options.clone()).map_err(client_error)?;
        Ok(Self {
            url,
            options,
            inner: Arc::new(RwLock::new(PyClientInner {
                client,
                authenticated: false,
            })),
            granted_scopes: None,
            viewer: None,
        })
    }

    /// A client authenticating every GraphQL request with `token`.
    fn with_token(&self, token: String) -> PyResult<Self> {
        let mut client =
            unauthenticated_client(self.url.clone(), self.options.clone()).map_err(client_error)?;
        client.graphql_layer(CredentialsLayer::new(BearerToken(token)));
        Ok(Self {
            url: self.url.clone(),
            options: self.options.clone(),
            inner: Arc::new(RwLock::new(PyClientInner {
                client,
                authenticated: true,
            })),
            granted_scopes: None,
            viewer: None,
        })
    }

    /// Mint short-lived S3 credentials for this client's aqora storage.
    ///
    /// Resolves to a dict with `access_key_id`, `secret_access_key`,
    /// `expires_at` (RFC 3339), `endpoint`, `bucket` and `region`.
    #[pyo3(signature = (duration=None))]
    fn store_credentials<'py>(
        &self,
        py: Python<'py>,
        duration: Option<i64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        future_into_py(py, async move {
            let creds = {
                let inner = inner.read().await;
                crate::store::create_store_credentials(&inner.client, duration)
                    .await
                    .map_err(client_error)?
            };
            Python::attach(|py| {
                let dict = PyDict::new(py);
                dict.set_item("access_key_id", &creds.access_key_id)?;
                dict.set_item("secret_access_key", &creds.secret_access_key)?;
                dict.set_item("expires_at", creds.expires_at_rfc3339())?;
                dict.set_item("endpoint", &creds.endpoint)?;
                dict.set_item("bucket", &creds.bucket)?;
                dict.set_item("region", &creds.region)?;
                Ok(dict.unbind())
            })
        })
    }

    /// Start an OAuth2 authorization for the viewer of this workspace app.
    ///
    /// Resolves to `None` outside an aqora workspace runner: only there are
    /// requests without an `Authorization` header authenticated as the
    /// workspace.
    #[pyo3(signature = (scope=None))]
    fn authorize_viewer<'py>(
        &self,
        py: Python<'py>,
        scope: Option<Vec<String>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        let url = self.url.clone();
        let options = self.options.clone();
        future_into_py(py, async move {
            let base = inner.read().await.client.clone();
            let Some(workspace_client) = workspace_oauth2_client(&base).await? else {
                return Ok(None);
            };
            let request = new_authorization_request(
                &workspace_client.authorize_url,
                &workspace_client.client_id,
                scope.map(|scope| scope.join(" ")).as_deref(),
            )
            .map_err(client_error)?;
            // Subscribe before handing out the URL, and keep the subscription
            // polled from its own task: the `Subscribe` frame only reaches the
            // server while the stream is driven, so waiting for `wait()` would
            // start listening after the viewer has already consented.
            let stream = subscribe_code(&base, &request)
                .await
                .map_err(client_error)?;
            Ok(Some(PyViewerAuthorization {
                request: Arc::new(request),
                first_code: Arc::new(Mutex::new(Some(spawn_first_code(stream)))),
                base,
                url,
                options,
            }))
        })
    }

    /// Authenticate with `$AQORA_API_KEY` (or the `AQORA_API_KEY` of the
    /// nearest `.env` file, if it is for this client's url), else with
    /// `aqora login`'s credentials.
    fn authenticate<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let api_key = match get_environ(py, dotenv::API_KEY_VAR)?.filter(|key| !key.is_empty()) {
            Some(api_key) => Some(api_key),
            None => DotEnv::current()
                .api_key_for(&self.url)
                .map(ToString::to_string),
        };
        // Without a key, the credentials of `aqora login`, in the config home.
        let config_home = match api_key {
            Some(api_key) => Err(api_key),
            None => Ok(config_home().map_err(|error| ClientError::new_err((error.message(),)))?),
        };
        let inner = Arc::clone(&self.inner);
        future_into_py(py, async move {
            let mut inner = inner.write().await;
            let client = match config_home {
                Ok(config_home) => authenticate_client(config_home, inner.client.clone()).await,
                Err(api_key) => api_key_client(inner.client.clone(), &api_key),
            }
            .map_err(|error| ClientError::new_err((error.message(),)))?;
            *inner = PyClientInner {
                client,
                authenticated: true,
            };
            Ok(())
        })
    }

    #[pyo3(signature = (query, **variables))]
    fn send<'py>(
        &self,
        py: Python<'py>,
        query: &Bound<'py, PyString>,
        variables: Option<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let py_json = py.import(pyo3::intern!(py, "json"))?;
        let body = PyDict::new(py);
        body.set_item("query", query)?;
        if let Some(variables) = variables {
            body.set_item("variables", variables)?;
        }
        let body: String = py_json
            .call_method1(pyo3::intern!(py, "dumps"), (body,))?
            .extract()?;

        let inner = Arc::clone(&self.inner);
        let py_json = py_json.unbind();
        future_into_py(py, async move {
            let inner = inner.read().await;
            let response = inner
                .client
                .send_raw(body)
                .await
                .map_err(graphql_request_error)?;

            Python::attach(move |py| {
                let py_json = py_json.bind(py);

                let response = PyBytes::new(py, &response);
                let response = py_json.call_method1(pyo3::intern!(py, "loads"), (response,))?;
                let Ok(response) = response.cast::<PyDict>() else {
                    let error = format!(
                        "GraphQL returned unexpected value of type {}",
                        response.get_type()
                    );
                    return Err(ClientError::new_err(error));
                };

                if let Some(errors) = response.get_item(pyo3::intern!(py, "errors"))? {
                    Err(ClientError::new_err((
                        "GraphQL had errors",
                        errors.unbind(),
                    )))
                } else if let Some(data) = response.get_item(pyo3::intern!(py, "data"))? {
                    Ok(data.unbind())
                } else {
                    Err(ClientError::new_err("GraphQL returned an empty response"))
                }
            })
        })
    }

    #[pyo3(signature = (url, *, range=None))]
    fn s3_get<'py>(
        &self,
        py: Python<'py>,
        url: &str,
        range: Option<(Option<usize>, Option<usize>)>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let url = url
            .parse::<Url>()
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let range = range.map_or(S3Range::FULL, |(lo, hi)| S3Range { lo, hi });
        let inner = Arc::clone(&self.inner);
        future_into_py(py, async move {
            let inner = inner.read().await;
            let response = inner
                .client
                .s3_get_range(url, range)
                .await
                .map_err(|error| ClientError::new_err(error.to_string()))?;
            let body = response
                .body
                .bytes()
                .await
                .map_err(|error| ClientError::new_err(error.to_string()))?;
            Python::attach(|py| {
                let body = PyBytes::new(py, &body);
                Ok(body.unbind())
            })
        })
    }

    #[pyo3(signature = (url, body, *, content_type=None))]
    fn s3_put<'py>(
        &self,
        py: Python<'py>,
        url: &str,
        body: Vec<u8>,
        content_type: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let url = url
            .parse::<Url>()
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
        let inner = Arc::clone(&self.inner);
        future_into_py(py, async move {
            let inner = inner.read().await;
            let response = inner
                .client
                .s3_put_with_content_type(url, body, content_type.as_deref())
                .await
                .map_err(|error| ClientError::new_err(error.to_string()))?;
            Python::attach(|py| {
                let etag = PyString::new(py, &response.etag);
                Ok(etag.unbind())
            })
        })
    }

    #[pyo3(signature = (owner, slug, dest_dir, notebook=None, version=None, force=false))]
    fn _download_workspace_notebook<'py>(
        &self,
        py: Python<'py>,
        owner: &str,
        slug: &str,
        dest_dir: std::path::PathBuf,
        notebook: Option<String>,
        version: Option<String>,
        force: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        let owner = owner.to_owned();
        let slug = slug.to_owned();
        future_into_py(py, async move {
            let client = inner.read().await.client.clone();
            let filename = download_workspace_notebook(
                client, owner, slug, dest_dir, notebook, version, force,
            )
            .await
            .map_err(|error| ClientError::new_err((error.message(),)))?;
            Ok(filename)
        })
    }

    #[getter]
    fn authenticated(&self) -> bool {
        self.inner.blocking_read().authenticated
    }

    #[getter]
    fn granted_scopes(&self) -> Option<Vec<String>> {
        self.granted_scopes.clone()
    }

    /// Whether the viewer grant behind this client still works, refreshing the
    /// access token first if it has expired. False once aqora refuses the
    /// refresh: the viewer revoked the app, or left it unused for longer than
    /// aqora allows. Only clients from `ViewerAuthorization.wait` have a grant.
    fn viewer_grant_active<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let viewer = Arc::clone(self.viewer.as_ref().ok_or_else(|| {
            ClientError::new_err(
                ("not a viewer client: only ViewerAuthorization.wait returns one",),
            )
        })?);
        future_into_py(py, async move {
            viewer.grant_active().await.map_err(client_error)
        })
    }
}

/// A pending viewer authorization: send the viewer to `url` and `wait` for
/// them to approve it.
#[pyclass(frozen, name = "ViewerAuthorization", module = "aqora")]
struct PyViewerAuthorization {
    request: Arc<AuthorizationRequest>,
    /// The task draining the code subscription, taken by the first `wait`.
    first_code: Arc<Mutex<Option<AbortOnDropHandle<Option<crate::error::Result<String>>>>>>,
    /// The client the authorization was started with. It sends no
    /// `Authorization` header, so viewer tokens are refreshed through it.
    base: Client,
    url: Url,
    options: ClientOptions,
}

#[pymethods]
impl PyViewerAuthorization {
    #[getter]
    fn url(&self) -> String {
        self.request.authorize_url.to_string()
    }

    #[getter]
    fn client_id(&self) -> &str {
        &self.request.client_id
    }

    /// Wait for the viewer to approve the authorization and return a client
    /// authenticated as them.
    #[pyo3(signature = (*, timeout=None))]
    fn wait<'py>(&self, py: Python<'py>, timeout: Option<f64>) -> PyResult<Bound<'py, PyAny>> {
        let timeout =
            Duration::try_from_secs_f64(timeout.unwrap_or(DEFAULT_AUTHORIZATION_TIMEOUT_SEC))
                .map_err(|error| PyValueError::new_err(format!("invalid timeout: {error}")))?;
        let request = Arc::clone(&self.request);
        let first_code = Arc::clone(&self.first_code);
        let base = self.base.clone();
        let url = self.url.clone();
        let options = self.options.clone();
        future_into_py(py, async move {
            let first_code = first_code.lock().await.take().ok_or_else(|| {
                ClientError::new_err((
                    "authorization already waited on; start a new one with authorize_viewer",
                ))
            })?;
            // Dropping `first_code` on any early return, or when Python cancels
            // this future, closes the subscription.
            let code = match tokio::time::timeout(timeout, first_code).await {
                Err(_) => {
                    return Err(ClientError::new_err((
                        "timed out waiting for authorization",
                    )));
                }
                Ok(joined) => joined
                    .map_err(|error| {
                        ClientError::new_err(
                            (format!("waiting for authorization failed: {error}"),),
                        )
                    })?
                    .ok_or_else(|| {
                        ClientError::new_err(("authorization closed before the viewer signed in",))
                    })?
                    .map_err(client_error)?,
            };
            let tokens = exchange_code(&base, &request, &code)
                .await
                .map_err(client_error)?;
            viewer_client(url, options, base, request.client_id.clone(), tokens)
        })
    }
}

/// Mint store credentials through a client, logging it in first if needed.
struct ClientCredentialSource(Arc<RwLock<PyClientInner>>);

#[async_trait]
impl CredentialSource for ClientCredentialSource {
    async fn mint(&self, duration_secs: Option<i64>) -> crate::error::Result<StoreCredentials> {
        {
            let inner = self.0.read().await;
            if inner.authenticated {
                return create_store_credentials(&inner.client, duration_secs).await;
            }
        }
        let mut inner = self.0.write().await;
        if !inner.authenticated {
            let client = authenticate_client(config_home()?, inner.client.clone()).await?;
            *inner = PyClientInner {
                client,
                authenticated: true,
            };
        }
        create_store_credentials(&inner.client, duration_secs).await
    }
}

/// SigV4 credentials for your bucket on the aqora object store.
///
/// Use path-style addressing: objects live at `{endpoint}/{bucket}/{key}`.
#[pyclass(frozen, subclass, name = "StoreCredentials", module = "aqora")]
struct PyStoreCredentials(StoreCredentials);

#[pymethods]
impl PyStoreCredentials {
    #[new]
    #[pyo3(signature = (*, access_key_id, secret_access_key, expires_at, endpoint, bucket, region))]
    fn new(
        access_key_id: String,
        secret_access_key: String,
        expires_at: DateTime<Utc>,
        endpoint: String,
        bucket: String,
        region: String,
    ) -> Self {
        Self(StoreCredentials {
            access_key_id,
            secret_access_key,
            expires_at,
            endpoint,
            bucket,
            region,
        })
    }

    #[getter]
    fn access_key_id(&self) -> &str {
        &self.0.access_key_id
    }

    #[getter]
    fn secret_access_key(&self) -> &str {
        &self.0.secret_access_key
    }

    #[getter]
    fn expires_at(&self) -> DateTime<Utc> {
        self.0.expires_at
    }

    #[getter]
    fn endpoint(&self) -> &str {
        &self.0.endpoint
    }

    #[getter]
    fn bucket(&self) -> &str {
        &self.0.bucket
    }

    #[getter]
    fn region(&self) -> &str {
        &self.0.region
    }

    #[getter]
    fn use_ssl(&self) -> bool {
        self.0.use_ssl()
    }

    /// `host[:port]` of the endpoint, the form DuckDB's `ENDPOINT` takes.
    #[getter]
    fn host(&self) -> PyResult<String> {
        self.0.host().map_err(client_error)
    }

    #[pyo3(signature = (key = ""))]
    fn url(&self, key: &str) -> PyResult<String> {
        Ok(self.0.object_url(key).map_err(client_error)?.into())
    }

    /// Seconds until the credentials expire; negative once they have.
    #[pyo3(signature = (now = None))]
    fn remaining(&self, now: Option<DateTime<Utc>>) -> f64 {
        self.0.remaining_secs(now.unwrap_or_else(Utc::now))
    }

    /// A `CREATE OR REPLACE SECRET` statement registering the bucket with DuckDB.
    fn duckdb_sql(&self, name: &str) -> PyResult<String> {
        self.0.duckdb_sql(name).map_err(client_error)
    }
}

/// Your aqora bucket: credentials minted on demand and cached until fewer
/// than `refresh_margin` seconds remain.
#[pyclass(frozen, subclass, name = "_Store", module = "aqora._aqora")]
struct PyStore {
    store: Arc<Store>,
    client: Py<PyClient>,
}

#[pymethods]
impl PyStore {
    #[new]
    #[pyo3(signature = (client=None, *, duration=None, refresh_margin=60.0, url=None, allow_insecure_host=None))]
    fn new<'py>(
        py: Python<'py>,
        client: Option<Bound<'py, PyClient>>,
        duration: Option<i64>,
        refresh_margin: f64,
        url: Option<&str>,
        allow_insecure_host: Option<bool>,
    ) -> PyResult<Self> {
        if client.is_some() && (url.is_some() || allow_insecure_host.is_some()) {
            return Err(PyValueError::new_err(
                "`url` and `allow_insecure_host` cannot be combined with an explicit `client`",
            ));
        }
        if duration.is_some_and(|duration| duration < 60) {
            return Err(PyValueError::new_err(
                "`duration` must be at least 60 seconds",
            ));
        }
        let refresh_margin = Duration::try_from_secs_f64(refresh_margin)
            .map_err(|error| PyValueError::new_err(format!("invalid refresh_margin: {error}")))?;
        let client = match client {
            Some(client) => client.unbind(),
            None => Py::new(py, PyClient::new(py, url, allow_insecure_host)?)?,
        };
        let inner = client.get();
        let store = Store::new(
            Arc::new(ClientCredentialSource(Arc::clone(&inner.inner))),
            duration,
            refresh_margin,
            reqwest::Client::new(),
            inner.options.allow_insecure_host,
        );
        Ok(Self {
            store: Arc::new(store),
            client,
        })
    }

    #[getter]
    fn client(&self, py: Python<'_>) -> Py<PyClient> {
        self.client.clone_ref(py)
    }

    #[getter]
    fn duration(&self) -> Option<i64> {
        self.store.duration()
    }

    #[getter]
    fn refresh_margin(&self) -> f64 {
        self.store.refresh_margin().as_secs_f64()
    }

    /// Current credentials, minting new ones when needed.
    #[pyo3(signature = (*, force=false))]
    fn credentials_async<'py>(&self, py: Python<'py>, force: bool) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.store);
        future_into_py(py, async move {
            let creds = store.credentials(force).await.map_err(client_error)?;
            Ok(PyStoreCredentials(creds))
        })
    }

    /// The object at `key` as bytes, or `None` when there is none.
    fn get_async<'py>(&self, py: Python<'py>, key: &str) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.store);
        let key = key.to_owned();
        future_into_py(py, async move {
            let body = match store.get_object(&key, None).await.map_err(client_error)? {
                Fetched::Changed { body, .. } => Some(body),
                Fetched::Missing | Fetched::NotModified => None,
            };
            Python::attach(|py| Ok(body.map(|body| PyBytes::new(py, &body[..]).unbind())))
        })
    }

    /// Write `body` at `key` and return its ETag.
    #[pyo3(signature = (key, body, *, content_type=None, if_match=None))]
    fn put_async<'py>(
        &self,
        py: Python<'py>,
        key: &str,
        body: Vec<u8>,
        content_type: Option<String>,
        if_match: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.store);
        let key = key.to_owned();
        future_into_py(py, async move {
            store
                .put_object(
                    &key,
                    body.into(),
                    content_type
                        .as_deref()
                        .unwrap_or("application/octet-stream"),
                    if_match.map_or(Precondition::Any, Precondition::IfMatch),
                )
                .await
                .map_err(|error| match error {
                    PutError::Conflict => ClientError::new_err(format!(
                        "{key} changed since the ETag passed as if_match"
                    )),
                    PutError::Other(error) => client_error(error),
                })
        })
    }

    /// Remove `key`; a missing object is not an error.
    fn delete_async<'py>(&self, py: Python<'py>, key: &str) -> PyResult<Bound<'py, PyAny>> {
        let store = Arc::clone(&self.store);
        let key = key.to_owned();
        future_into_py(py, async move {
            store.delete_object(&key).await.map_err(client_error)
        })
    }
}

/// A dictionary of JSON values held in one object on the store, written in
/// the background.
#[pyclass(frozen, subclass, name = "_KV", module = "aqora._aqora")]
struct PyKv(Arc<Kv>);

#[pymethods]
impl PyKv {
    #[new]
    #[pyo3(signature = (path, store=None, *, stale_after=5.0))]
    fn new<'py>(
        py: Python<'py>,
        path: &str,
        store: Option<Bound<'py, PyStore>>,
        stale_after: f64,
    ) -> PyResult<Self> {
        if path.is_empty() || path.starts_with('/') || path.split('/').any(|part| part == "..") {
            return Err(PyValueError::new_err(
                "`path` must be a non-empty key relative to the bucket, like 'path/to/item.json'",
            ));
        }
        let stale_after = Duration::try_from_secs_f64(stale_after)
            .map_err(|error| PyValueError::new_err(format!("invalid stale_after: {error}")))?;
        let store = match store {
            Some(store) => Arc::clone(&store.get().store),
            None => Arc::clone(&PyStore::new(py, None, None, 60.0, None, None)?.store),
        };
        let object = StoreObject {
            store,
            key: path.to_owned(),
        };
        Ok(Self(Arc::new(Kv::new(
            Arc::new(object),
            stale_after,
            pyo3_async_runtimes::tokio::get_runtime().handle(),
        ))))
    }

    /// Store a JSON-serialisable `value` under `key`.
    fn set(&self, py: Python<'_>, key: &str, value: Bound<'_, PyAny>) -> PyResult<()> {
        let json: String = py
            .import(pyo3::intern!(py, "json"))?
            .call_method1(pyo3::intern!(py, "dumps"), (value,))?
            .extract()?;
        let value = serde_json::from_str(&json)
            .map_err(|error| PyValueError::new_err(format!("invalid JSON value: {error}")))?;
        self.0.set(key, value).map_err(client_error)
    }

    fn delete(&self, key: &str) -> PyResult<()> {
        self.0.delete(key).map_err(client_error)
    }

    /// The value under `key`, or `None` when missing.
    fn get_async<'py>(&self, py: Python<'py>, key: &str) -> PyResult<Bound<'py, PyAny>> {
        let kv = Arc::clone(&self.0);
        let key = key.to_owned();
        let py_json = py.import(pyo3::intern!(py, "json"))?.unbind();
        future_into_py(py, async move {
            let value = kv.get(&key).await.map_err(client_error)?;
            Python::attach(move |py| match value {
                None => Ok(py.None()),
                Some(value) => {
                    let json = serde_json::to_string(&value)
                        .map_err(|error| ClientError::new_err(error.to_string()))?;
                    Ok(py_json
                        .bind(py)
                        .call_method1(pyo3::intern!(py, "loads"), (json,))?
                        .unbind())
                }
            })
        })
    }

    /// All keys, sorted.
    fn list_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let kv = Arc::clone(&self.0);
        future_into_py(py, async move { kv.list().await.map_err(client_error) })
    }

    /// Wait until every pending write is stored, raising if that fails.
    fn flush_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let kv = Arc::clone(&self.0);
        future_into_py(py, async move { kv.flush().await.map_err(client_error) })
    }

    /// Flush, then stop accepting writes.
    fn close_async<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let kv = Arc::clone(&self.0);
        future_into_py(py, async move { kv.close().await.map_err(client_error) })
    }
}

#[pymodule]
#[pyo3(name = "_aqora")]
pub fn aqora(_: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    use qio::{QuantumProgramResultSerializationFormat, QuantumProgramSerializationFormat};

    m.add_function(wrap_pyfunction!(main, m)?)?;
    m.add_class::<PyClient>()?;
    m.add_class::<PyViewerAuthorization>()?;
    m.add_class::<PyStoreCredentials>()?;
    m.add_class::<PyStore>()?;
    m.add_class::<PyKv>()?;
    m.add_function(wrap_pyfunction!(qio_build_model_payload, m)?)?;
    m.add_function(wrap_pyfunction!(qio_parse_result_payload, m)?)?;
    for (name, format) in [
        (
            "QIO_PROGRAM_UNKNOWN_SERIALIZATION_FORMAT",
            QuantumProgramSerializationFormat::UnknownSerializationFormat,
        ),
        (
            "QIO_PROGRAM_QASM_V1",
            QuantumProgramSerializationFormat::QasmV1,
        ),
        (
            "QIO_PROGRAM_QASM_V2",
            QuantumProgramSerializationFormat::QasmV2,
        ),
        (
            "QIO_PROGRAM_QASM_V3",
            QuantumProgramSerializationFormat::QasmV3,
        ),
        (
            "QIO_PROGRAM_QIR_V1",
            QuantumProgramSerializationFormat::QirV1,
        ),
        (
            "QIO_PROGRAM_CIRQ_CIRCUIT_JSON_V1",
            QuantumProgramSerializationFormat::CirqCircuitJsonV1,
        ),
        (
            "QIO_PROGRAM_PERCEVAL_CIRCUIT_JSON_V1",
            QuantumProgramSerializationFormat::PercevalCircuitJsonV1,
        ),
        (
            "QIO_PROGRAM_PULSER_SEQUENCE_JSON_V1",
            QuantumProgramSerializationFormat::PulserSequenceJsonV1,
        ),
        (
            "QIO_PROGRAM_TKET_CIRCUIT_JSON_V1",
            QuantumProgramSerializationFormat::TketCircuitJsonV1,
        ),
        (
            "QIO_PROGRAM_HUGR_V1",
            QuantumProgramSerializationFormat::HugrV1,
        ),
    ] {
        m.add(name, format as u16)?;
    }
    for (name, format) in [
        (
            "QIO_RESULT_CIRQ_RESULT_JSON_V1",
            QuantumProgramResultSerializationFormat::CirqResultJsonV1,
        ),
        (
            "QIO_RESULT_QISKIT_RESULT_JSON_V1",
            QuantumProgramResultSerializationFormat::QiskitResultJsonV1,
        ),
        (
            "QIO_RESULT_CUDAQ_SAMPLE_RESULT_JSON_V1",
            QuantumProgramResultSerializationFormat::CudaqSampleResultJsonV1,
        ),
        (
            "QIO_RESULT_PYTKET_BACKEND_RESULT_JSON_V1",
            QuantumProgramResultSerializationFormat::PytketBackendResultJsonV1,
        ),
        (
            "QIO_RESULT_QIR_LABELED_RESULT_V1",
            QuantumProgramResultSerializationFormat::QirLabeledResultV1,
        ),
        (
            "QIO_RESULT_QSYS_RESULT_JSON_V1",
            QuantumProgramResultSerializationFormat::QsysResultJsonV1,
        ),
    ] {
        m.add(name, format as u16)?;
    }
    Ok(())
}
