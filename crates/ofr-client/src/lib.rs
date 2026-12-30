//! ofr-client: a client for ofrd's `/v1` API, over its Unix socket or its
//! opt-in TCP listener (with a bearer token, and TLS for `https://`).
//!
//! One method per endpoint, typed with ofr-types. It never links the runtime,
//! so the `ofr` CLI and other Rust tools stay small.

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use futures::{Stream, StreamExt};
use http_body_util::{BodyExt, BodyStream, Full};
use hyper::body::Incoming;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use ofr_types::{
    Activity, AddEntry, AddFactory, Answer, AnswerMissed, AutomationView, ChangeEntry, ChangeList, ChangePlan,
    ChangeSettings, CheckStart, DeliverableId, DeliveryView, ErrorBody, FactoryChanges, FactoryConfig,
    FactoryFileContent, FactoryFileView, FactorySettingsView, FactoryView, FireAutomation, GitHubFolder, InitFactory,
    MissedAnswered, MissedStart, PauseAutomation, PlanId, QuestionView, RepoRequest, RunState, SecretScope,
    SecretStatus, SecretView, SetSecret, StartCheck, SubmitTask, SystemView, TaskListSummary, TaskListView, TaskView,
    ValidateFactory, Validation, VersionView,
};
use serde::de::DeserializeOwned;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpStream, UnixStream};

/// Why a call failed.
#[derive(Debug)]
pub enum Error {
    /// Nothing answers at the host.
    Unavailable { host: Host, source: std::io::Error },
    /// ofrd answered with an error.
    Api { status: StatusCode, body: ErrorBody },
    /// Anything else: a broken connection or an unexpected response.
    Other(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable { host, source } => write!(f, "ofrd is not running on {host} ({source})"),
            Self::Api { body, .. } => f.write_str(&body.error),
            Self::Other(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

/// Where ofrd's API is, like `DOCKER_HOST`: `unix:///path/ofrd.sock`,
/// `tcp://host:port` (plain HTTP) or `https://host:port`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Host {
    Unix(PathBuf),
    Tcp(String),
    Https(String),
}

impl FromStr for Host {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, String> {
        let authority = |rest: &str| -> std::result::Result<String, String> {
            let rest = rest.trim_end_matches('/');
            match rest.rsplit_once(':') {
                Some((h, p)) if !h.is_empty() && p.parse::<u16>().is_ok() => Ok(rest.to_string()),
                _ => Err(format!("`{s}` needs a host and a port, such as tcp://127.0.0.1:7420")),
            }
        };
        if let Some(path) = s.strip_prefix("unix://") {
            Ok(Self::Unix(PathBuf::from(path)))
        } else if let Some(rest) = s.strip_prefix("tcp://").or_else(|| s.strip_prefix("http://")) {
            Ok(Self::Tcp(authority(rest)?))
        } else if let Some(rest) = s.strip_prefix("https://") {
            Ok(Self::Https(authority(rest)?))
        } else if s.starts_with('/') {
            Ok(Self::Unix(PathBuf::from(s)))
        } else {
            Err(format!(
                "`{s}` is not a host: use unix:///path, tcp://host:port or https://host:port"
            ))
        }
    }
}

impl fmt::Display for Host {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unix(p) => write!(f, "{}", p.display()),
            Self::Tcp(a) => write!(f, "tcp://{a}"),
            Self::Https(a) => write!(f, "https://{a}"),
        }
    }
}

/// A connection to ofrd, whatever it runs over.
trait Conn: AsyncRead + AsyncWrite + Unpin + Send + 'static {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Conn for T {}

/// A client for one ofrd.
#[derive(Clone)]
pub struct Client {
    host: Host,
    token: Option<String>,
    tls: Option<tokio_rustls::TlsConnector>,
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client")
            .field("host", &self.host)
            .field("token", &self.token.as_ref().map(|_| "…"))
            .finish()
    }
}

fn tls_connector() -> Result<tokio_rustls::TlsConnector> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls_native_certs::load_native_certs().certs {
        let _ = roots.add(cert);
    }
    if roots.is_empty() {
        return Err(Error::Other(
            "no trusted root certificates found on this machine".into(),
        ));
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Other(format!("TLS setup failed: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(tokio_rustls::TlsConnector::from(Arc::new(config)))
}

/// Which activity to stream.
#[derive(Debug, Clone, Default)]
pub struct ActivityQuery {
    pub factory: Option<String>,
    pub task: Option<String>,
    pub after: Option<u64>,
    /// Only these kinds, such as `run_state`. Empty means every kind.
    pub kinds: Vec<String>,
}

/// Which tasks to list. Empty `states` means every state.
#[derive(Debug, Clone, Default)]
pub struct TaskQuery {
    pub factory: Option<String>,
    pub states: Vec<RunState>,
    /// Only tasks created before this one, for paging.
    pub before: Option<String>,
    /// Default 50, at most 500.
    pub limit: Option<usize>,
    /// Only tasks with all of these: `key=value`, or `key` for any value.
    pub labels: Vec<String>,
    /// Only tasks that work on this repository.
    pub repo: Option<RepoRequest>,
    /// The tries of factories that are not added, in place of tasks.
    pub tries: bool,
}

impl TaskQuery {
    fn query_string(&self) -> String {
        let mut parts = vec![];
        if let Some(f) = &self.factory {
            parts.push(format!("factory={}", encode(f)));
        }
        if !self.states.is_empty() {
            let states: Vec<&str> = self.states.iter().map(|s| s.as_str()).collect();
            parts.push(format!("state={}", states.join(",")));
        }
        if let Some(b) = &self.before {
            parts.push(format!("before={}", encode(b)));
        }
        if let Some(n) = self.limit {
            parts.push(format!("limit={n}"));
        }
        for l in &self.labels {
            parts.push(format!("label={}", encode(l)));
        }
        if let Some(r) = &self.repo {
            parts.push(format!("repo={}", encode(&r.to_string())));
        }
        if self.tries {
            parts.push("tries=true".into());
        }
        if parts.is_empty() {
            String::new()
        } else {
            format!("?{}", parts.join("&"))
        }
    }
}

fn secret_path(name: &str, scope: &SecretScope) -> String {
    let given = [("project", &scope.project), ("factory", &scope.factory)];
    let query: Vec<String> = given
        .iter()
        .filter_map(|(k, v)| v.as_ref().map(|v| format!("{k}={}", encode(v))))
        .collect();
    let query = query.join("&");
    let mark = if query.is_empty() { "" } else { "?" };
    format!("/v1/secrets/{}{mark}{query}", encode(name))
}

fn list_path(repo: &str) -> String {
    let (owner, name) = repo.split_once('/').unwrap_or((repo, ""));
    format!("/v1/lists/{}/{}", encode(owner), encode(name))
}

fn encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

impl Client {
    /// A client for ofrd's Unix socket.
    pub fn new(socket: impl AsRef<Path>) -> Self {
        Self {
            host: Host::Unix(socket.as_ref().to_path_buf()),
            token: None,
            tls: None,
        }
    }

    /// A client for any host. `token` is sent as a bearer token, which ofrd's
    /// TCP listener requires.
    pub fn connect(host: Host, token: Option<String>) -> Result<Self> {
        let tls = match host {
            Host::Https(_) => Some(tls_connector()?),
            _ => None,
        };
        Ok(Self { host, token, tls })
    }

    pub fn host(&self) -> &Host {
        &self.host
    }

    async fn open(&self) -> Result<(Box<dyn Conn>, String)> {
        let unavailable = |source| Error::Unavailable {
            host: self.host.clone(),
            source,
        };
        Ok(match &self.host {
            Host::Unix(path) => (
                Box::new(UnixStream::connect(path).await.map_err(unavailable)?),
                "ofrd".to_string(),
            ),
            Host::Tcp(addr) => (
                Box::new(TcpStream::connect(addr).await.map_err(unavailable)?),
                addr.clone(),
            ),
            Host::Https(addr) => {
                let tcp = TcpStream::connect(addr).await.map_err(unavailable)?;
                let name = addr.rsplit_once(':').map_or(addr.as_str(), |(h, _)| h);
                let name = rustls::pki_types::ServerName::try_from(name.trim_matches(['[', ']']).to_string())
                    .map_err(|e| Error::Other(format!("`{name}` is not a server name: {e}")))?;
                let tls = self.tls.as_ref().expect("https has a TLS connector");
                let stream = tls
                    .connect(name, tcp)
                    .await
                    .map_err(|e| Error::Other(format!("TLS with {addr} failed: {e}")))?;
                (Box::new(stream), addr.clone())
            }
        })
    }

    async fn send(&self, method: Method, path: &str, body: Option<Vec<u8>>) -> Result<Response<Incoming>> {
        self.send_with(method, path, &[], body).await
    }

    async fn send_with(
        &self,
        method: Method,
        path: &str,
        headers: &[(&str, &str)],
        body: Option<Vec<u8>>,
    ) -> Result<Response<Incoming>> {
        let (stream, authority) = self.open().await?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| Error::Other(format!("connecting to ofrd: {e}")))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut req = Request::builder().method(method).uri(path).header("host", authority);
        if let Some(t) = &self.token {
            req = req.header("authorization", format!("Bearer {t}"));
        }
        if body.is_some() {
            req = req.header("content-type", "application/json");
        }
        for (name, value) in headers {
            req = req.header(*name, *value);
        }
        let req = req
            .body(Full::new(Bytes::from(body.unwrap_or_default())))
            .map_err(|e| Error::Other(e.to_string()))?;
        sender
            .send_request(req)
            .await
            .map_err(|e| Error::Other(format!("calling ofrd: {e}")))
    }

    async fn call<T: DeserializeOwned>(&self, method: Method, path: &str, body: Option<Vec<u8>>) -> Result<T> {
        Self::read(self.send(method, path, body).await?).await
    }

    async fn read<T: DeserializeOwned>(resp: Response<Incoming>) -> Result<T> {
        let status = resp.status();
        let bytes = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| Error::Other(format!("reading ofrd's answer: {e}")))?
            .to_bytes();
        if !status.is_success() {
            let body = serde_json::from_slice(&bytes).unwrap_or_else(|_| ErrorBody {
                error: format!("ofrd answered {status}: {}", String::from_utf8_lossy(&bytes)),
                diagnostics: vec![],
            });
            return Err(Error::Api { status, body });
        }
        serde_json::from_slice(&bytes).map_err(|e| Error::Other(format!("unexpected answer from ofrd: {e}")))
    }

    fn json(v: &impl serde::Serialize) -> Option<Vec<u8>> {
        Some(serde_json::to_vec(v).expect("serializable"))
    }

    /// `GET /v1/version`
    pub async fn version(&self) -> Result<VersionView> {
        self.call(Method::GET, "/v1/version", None).await
    }

    /// `GET /v1/factories`
    pub async fn factories(&self) -> Result<Vec<FactoryView>> {
        self.call(Method::GET, "/v1/factories", None).await
    }

    /// `POST /v1/factories`
    pub async fn add_factory(&self, path: &str) -> Result<FactoryView> {
        self.call(
            Method::POST,
            "/v1/factories",
            Self::json(&AddFactory {
                path: path.into(),
                github: None,
                init: None,
            }),
        )
        .await
    }

    /// `POST /v1/factories` with `github`: add a factory from GitHub.
    pub async fn add_github_factory(&self, place: &GitHubFolder) -> Result<FactoryView> {
        self.call(
            Method::POST,
            "/v1/factories",
            Self::json(&AddFactory {
                path: String::new(),
                github: Some(place.clone()),
                init: None,
            }),
        )
        .await
    }

    /// `POST /v1/factories/{f}/update`: use the newest version on GitHub now.
    pub async fn update_factory(&self, name: &str) -> Result<FactoryView> {
        self.call(Method::POST, &format!("/v1/factories/{}/update", encode(name)), None)
            .await
    }

    /// `POST /v1/validate`: check a factory without adding it.
    pub async fn validate(&self, path: &str) -> Result<Validation> {
        let body = ValidateFactory { path: path.into() };
        self.call(Method::POST, "/v1/validate", Self::json(&body)).await
    }

    /// `POST /v1/factories` with `init`: write the starter factory into an
    /// empty or missing directory on ofrd's machine, and add it.
    pub async fn new_factory(&self, path: &str, name: &str) -> Result<FactoryView> {
        self.call(
            Method::POST,
            "/v1/factories",
            Self::json(&AddFactory {
                path: path.into(),
                github: None,
                init: Some(InitFactory { name: name.into() }),
            }),
        )
        .await
    }

    /// `DELETE /v1/factories/{f}`: stop hosting a factory; its files stay.
    pub async fn remove_factory(&self, name: &str) -> Result<FactoryView> {
        self.call(Method::DELETE, &format!("/v1/factories/{}", encode(name)), None)
            .await
    }

    /// `GET /v1/factories/{f}/files`
    pub async fn factory_files(&self, name: &str) -> Result<Vec<FactoryFileView>> {
        self.call(Method::GET, &format!("/v1/factories/{}/files", encode(name)), None)
            .await
    }

    /// `GET /v1/factories/{f}/files/{path}`
    pub async fn factory_file(&self, name: &str, path: &str) -> Result<FactoryFileContent> {
        let path: Vec<String> = path.split('/').map(encode).collect();
        self.call(
            Method::GET,
            &format!("/v1/factories/{}/files/{}", encode(name), path.join("/")),
            None,
        )
        .await
    }

    /// `POST /v1/factories/{f}/changes`: write and delete files together, if
    /// the factory as changed is valid.
    pub async fn change_factory(&self, name: &str, changes: &FactoryChanges) -> Result<FactoryView> {
        self.call(
            Method::POST,
            &format!("/v1/factories/{}/changes", encode(name)),
            Self::json(changes),
        )
        .await
    }

    /// `GET /v1/factories/{f}/secrets`
    pub async fn factory_secrets(&self, name: &str) -> Result<Vec<SecretStatus>> {
        self.factory_secrets_for(name, None).await
    }

    /// `GET /v1/factories/{f}/secrets?project=owner/name`: as a task on that
    /// repository reads them.
    pub async fn factory_secrets_for(&self, name: &str, project: Option<&str>) -> Result<Vec<SecretStatus>> {
        let query = project.map(|p| format!("?project={}", encode(p))).unwrap_or_default();
        self.call(
            Method::GET,
            &format!("/v1/factories/{}/secrets{query}", encode(name)),
            None,
        )
        .await
    }

    /// `GET /v1/tasks/{id}/deliverables/{d}`: a delivered file.
    pub async fn deliverable(&self, task: &str, id: DeliverableId) -> Result<Bytes> {
        let path = format!("/v1/tasks/{}/deliverables/{id}", encode(task));
        let resp = self.send(Method::GET, &path, None).await?;
        if !resp.status().is_success() {
            Self::read::<serde_json::Value>(resp).await?;
            return Err(Error::Other("ofrd sent no file".into()));
        }
        let body = resp.into_body().collect().await;
        Ok(body
            .map_err(|e| Error::Other(format!("reading the file: {e}")))?
            .to_bytes())
    }

    /// `GET /v1/factories/{f}/settings`
    pub async fn factory_settings(&self, name: &str) -> Result<FactorySettingsView> {
        self.call(Method::GET, &format!("/v1/factories/{}/settings", encode(name)), None)
            .await
    }

    /// `PATCH /v1/factories/{f}/settings`
    pub async fn change_settings(&self, name: &str, change: &ChangeSettings) -> Result<FactorySettingsView> {
        let path = format!("/v1/factories/{}/settings", encode(name));
        self.call(Method::PATCH, &path, Self::json(change)).await
    }

    /// `GET /v1/secrets`: the values set through ofr, by name and scope.
    pub async fn secrets(&self) -> Result<Vec<SecretView>> {
        self.call(Method::GET, "/v1/secrets", None).await
    }

    /// `PUT /v1/secrets/{name}`: set a value for a project, a factory or everyone.
    pub async fn set_secret(&self, name: &str, scope: &SecretScope, value: &str) -> Result<SecretView> {
        let body = SetSecret { value: value.into() };
        self.call(Method::PUT, &secret_path(name, scope), Self::json(&body))
            .await
    }

    /// `DELETE /v1/secrets/{name}`
    pub async fn remove_secret(&self, name: &str, scope: &SecretScope) -> Result<SecretView> {
        self.call(Method::DELETE, &secret_path(name, scope), None).await
    }

    /// `GET /v1/factories/{f}/identity`
    pub async fn factory_identity(&self, name: &str) -> Result<ofr_types::IdentityView> {
        self.call(Method::GET, &format!("/v1/factories/{}/identity", encode(name)), None)
            .await
    }

    /// `GET /v1/system`
    pub async fn system(&self) -> Result<SystemView> {
        self.call(Method::GET, "/v1/system", None).await
    }

    /// `GET /v1/factories/{f}/config`
    pub async fn factory_config(&self, name: &str) -> Result<FactoryConfig> {
        self.call(Method::GET, &format!("/v1/factories/{}/config", encode(name)), None)
            .await
    }

    /// `GET /v1/factories/{f}`
    pub async fn factory(&self, name: &str) -> Result<FactoryView> {
        self.call(Method::GET, &format!("/v1/factories/{}", encode(name)), None)
            .await
    }

    /// `GET /v1/tasks`: tasks, newest first.
    pub async fn tasks(&self, query: &TaskQuery) -> Result<Vec<TaskView>> {
        self.call(Method::GET, &format!("/v1/tasks{}", query.query_string()), None)
            .await
    }

    /// `GET /v1/sandboxes`: every sandbox and the disk it holds, largest first.
    /// `GET /v1/slack`: the Slack app every factory shares.
    pub async fn slack(&self) -> Result<ofr_types::SlackView> {
        self.call(Method::GET, "/v1/slack", None).await
    }

    /// `GET /v1/linear`: the Linear app every factory shares.
    pub async fn linear(&self) -> Result<ofr_types::LinearView> {
        self.call(Method::GET, "/v1/linear", None).await
    }

    pub async fn sandboxes(&self) -> Result<Vec<ofr_types::SandboxView>> {
        self.call(Method::GET, "/v1/sandboxes", None).await
    }

    /// `POST /v1/factories/{f}/tasks`: a manual trigger.
    pub async fn submit(&self, factory: &str, request: &SubmitTask) -> Result<TaskView> {
        self.call(
            Method::POST,
            &format!("/v1/factories/{}/tasks", encode(factory)),
            Self::json(request),
        )
        .await
    }

    /// `POST /v1/tries`: one sealed task with a factory that is not added.
    pub async fn try_factory(&self, request: &ofr_types::TryFactory) -> Result<TaskView> {
        self.call(Method::POST, "/v1/tries", Self::json(request)).await
    }

    /// The same with an `Idempotency-Key`: sending it again with the same key
    /// returns the task the first one started.
    pub async fn submit_once(&self, factory: &str, request: &SubmitTask, key: &str) -> Result<TaskView> {
        let path = format!("/v1/factories/{}/tasks", encode(factory));
        let headers = [("idempotency-key", key)];
        Self::read(
            self.send_with(Method::POST, &path, &headers, Self::json(request))
                .await?,
        )
        .await
    }

    /// `POST /v1/factories/{f}/check`: the secrets such a task would miss.
    pub async fn check(&self, factory: &str, start: &CheckStart) -> Result<StartCheck> {
        self.call(
            Method::POST,
            &format!("/v1/factories/{}/check", encode(factory)),
            Self::json(start),
        )
        .await
    }

    /// `GET /v1/factories/{f}/automations`
    pub async fn automations(&self, factory: &str) -> Result<Vec<AutomationView>> {
        self.call(
            Method::GET,
            &format!("/v1/factories/{}/automations", encode(factory)),
            None,
        )
        .await
    }

    /// `PUT /v1/factories/{f}/automations/{a}/paused`
    pub async fn pause_automation(&self, factory: &str, automation: &str, paused: bool) -> Result<AutomationView> {
        let path = format!(
            "/v1/factories/{}/automations/{}/paused",
            encode(factory),
            encode(automation)
        );
        self.call(Method::PUT, &path, Self::json(&PauseAutomation { paused }))
            .await
    }

    /// `GET /v1/lists`: every project's task list in short.
    pub async fn lists(&self) -> Result<Vec<TaskListSummary>> {
        self.call(Method::GET, "/v1/lists", None).await
    }

    /// `GET /v1/lists/{owner}/{name}`: a project's task list.
    pub async fn list(&self, repo: &str) -> Result<TaskListView> {
        self.call(Method::GET, &list_path(repo), None).await
    }

    /// `PATCH /v1/lists/{owner}/{name}`: pause the list, or let it go on.
    pub async fn change_list(&self, repo: &str, change: &ChangeList) -> Result<TaskListView> {
        self.call(Method::PATCH, &list_path(repo), Self::json(change)).await
    }

    /// `POST /v1/lists/{owner}/{name}/entries`: add a task.
    pub async fn add_entry(&self, repo: &str, entry: &AddEntry) -> Result<TaskListView> {
        let path = format!("{}/entries", list_path(repo));
        self.call(Method::POST, &path, Self::json(entry)).await
    }

    /// `PATCH /v1/lists/{owner}/{name}/entries/{number}`
    pub async fn change_entry(&self, repo: &str, number: u32, change: &ChangeEntry) -> Result<TaskListView> {
        let path = format!("{}/entries/{number}", list_path(repo));
        self.call(Method::PATCH, &path, Self::json(change)).await
    }

    /// `PATCH /v1/lists/{owner}/{name}/plans/{id}`
    pub async fn change_plan(&self, repo: &str, plan: PlanId, change: &ChangePlan) -> Result<TaskListView> {
        let path = format!("{}/plans/{plan}", list_path(repo));
        self.call(Method::PATCH, &path, Self::json(change)).await
    }

    /// `GET /v1/missed`
    pub async fn missed(&self) -> Result<Vec<MissedStart>> {
        self.call(Method::GET, "/v1/missed", None).await
    }

    /// `POST /v1/missed/{id}`: run or skip a missed start.
    pub async fn answer_missed(&self, id: &str, answer: &AnswerMissed) -> Result<MissedAnswered> {
        self.call(Method::POST, &format!("/v1/missed/{}", encode(id)), Self::json(answer))
            .await
    }

    /// `POST /v1/factories/{f}/automations/{a}/fire`: start an automation's task now.
    pub async fn fire(&self, factory: &str, automation: &str, request: &FireAutomation) -> Result<TaskView> {
        self.call(
            Method::POST,
            &format!(
                "/v1/factories/{}/automations/{}/fire",
                encode(factory),
                encode(automation)
            ),
            Self::json(request),
        )
        .await
    }

    /// `GET /v1/factories/{f}/deliveries`: recent deliveries to the ingress, newest first.
    pub async fn deliveries(&self, factory: &str, limit: usize) -> Result<Vec<DeliveryView>> {
        self.call(
            Method::GET,
            &format!("/v1/factories/{}/deliveries?limit={limit}", encode(factory)),
            None,
        )
        .await
    }

    /// `GET /v1/tasks/{id}`; the id may be a unique prefix.
    pub async fn task(&self, id: &str) -> Result<TaskView> {
        self.call(Method::GET, &format!("/v1/tasks/{}", encode(id)), None).await
    }

    /// `DELETE /v1/tasks/{id}`
    pub async fn cancel(&self, id: &str) -> Result<TaskView> {
        self.call(Method::DELETE, &format!("/v1/tasks/{}", encode(id)), None)
            .await
    }

    /// `GET /v1/factories/{f}/rounds`: its improvement rounds, newest first.
    pub async fn rounds(&self, factory: &str) -> Result<Vec<ofr_types::RoundView>> {
        self.call(Method::GET, &format!("/v1/factories/{}/rounds", encode(factory)), None)
            .await
    }

    /// `GET /v1/rounds/{task}`
    pub async fn round(&self, task: &str) -> Result<ofr_types::RoundView> {
        self.call(Method::GET, &format!("/v1/rounds/{}", encode(task)), None)
            .await
    }

    /// `GET /v1/tasks/{id}/pull-requests`: what a sealed task opened.
    pub async fn sealed_pull_requests(&self, task: &str) -> Result<Vec<ofr_types::SealedPullRequest>> {
        self.call(Method::GET, &format!("/v1/tasks/{}/pull-requests", encode(task)), None)
            .await
    }

    /// `POST /v1/tasks/{id}/scores`: judge the task now with its factory's scorers.
    pub async fn score(&self, task: &str, request: &ofr_types::ScoreRequest) -> Result<Vec<ofr_types::ScoreView>> {
        self.call(
            Method::POST,
            &format!("/v1/tasks/{}/scores", encode(task)),
            Self::json(request),
        )
        .await
    }

    /// `GET /v1/tasks/{id}/scores`: the task's scores, newest first.
    pub async fn task_scores(&self, task: &str) -> Result<Vec<ofr_types::ScoreView>> {
        self.call(Method::GET, &format!("/v1/tasks/{}/scores", encode(task)), None)
            .await
    }

    /// `POST /v1/factories/{f}/benchmarks/{suite}/runs`: start a benchmark run.
    pub async fn start_benchmark(
        &self,
        factory: &str,
        suite: &str,
        request: &ofr_types::StartBenchmark,
    ) -> Result<ofr_types::BenchmarkRunView> {
        self.call(
            Method::POST,
            &format!("/v1/factories/{}/benchmarks/{}/runs", encode(factory), encode(suite)),
            Self::json(request),
        )
        .await
    }

    /// `GET /v1/benchmark-runs`: benchmark runs, newest first.
    pub async fn benchmark_runs(
        &self,
        factory: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ofr_types::BenchmarkRunView>> {
        let mut path = format!("/v1/benchmark-runs?limit={limit}");
        if let Some(f) = factory {
            path.push_str(&format!("&factory={}", encode(f)));
        }
        self.call(Method::GET, &path, None).await
    }

    /// `GET /v1/benchmark-runs/{id}`: one benchmark run with its trials and summary.
    pub async fn benchmark_run(&self, id: &str) -> Result<ofr_types::BenchmarkRunView> {
        self.call(Method::GET, &format!("/v1/benchmark-runs/{}", encode(id)), None)
            .await
    }

    /// `POST /v1/benchmark-runs/{id}/cancel`: stop starting trials and cancel running ones.
    pub async fn cancel_benchmark(&self, id: &str) -> Result<ofr_types::BenchmarkRunView> {
        self.call(Method::POST, &format!("/v1/benchmark-runs/{}/cancel", encode(id)), None)
            .await
    }

    /// `GET /v1/factories/{f}/scores`: the factory's latest scores, newest first.
    pub async fn factory_scores(
        &self,
        factory: &str,
        scorer: Option<&str>,
        failing: bool,
        limit: usize,
    ) -> Result<Vec<ofr_types::ScoreView>> {
        let mut path = format!("/v1/factories/{}/scores?limit={limit}", encode(factory));
        if let Some(s) = scorer {
            path.push_str(&format!("&scorer={}", encode(s)));
        }
        if failing {
            path.push_str("&failing=true");
        }
        self.call(Method::GET, &path, None).await
    }

    /// `POST /v1/tasks/{id}/messages`: a person's next message to the foreman
    /// of a conversation.
    pub async fn send_message(&self, task: &str, message: &ofr_types::SendMessage) -> Result<TaskView> {
        self.call(
            Method::POST,
            &format!("/v1/tasks/{}/messages", encode(task)),
            Self::json(message),
        )
        .await
    }

    /// `POST /v1/tasks/{id}/end`: end a conversation; the task ends SUCCEEDED.
    pub async fn end_task(&self, task: &str, end: &ofr_types::EndTask) -> Result<TaskView> {
        self.call(
            Method::POST,
            &format!("/v1/tasks/{}/end", encode(task)),
            Self::json(end),
        )
        .await
    }

    /// `POST /v1/tasks/{id}/gates/{stage}/{gate}`: a person answers a gate.
    pub async fn answer_gate(&self, task: &str, stage: &str, gate: &str, answer: &Answer) -> Result<QuestionView> {
        self.call(
            Method::POST,
            &format!("/v1/tasks/{}/gates/{}/{}", encode(task), encode(stage), encode(gate)),
            Self::json(answer),
        )
        .await
    }

    /// `POST /v1/tasks/{id}/questions/{question}`: a person answers a question by its id.
    pub async fn answer_question(
        &self,
        task: &str,
        question: ofr_types::QuestionId,
        answer: &Answer,
    ) -> Result<QuestionView> {
        self.call(
            Method::POST,
            &format!("/v1/tasks/{}/questions/{question}", encode(task)),
            Self::json(answer),
        )
        .await
    }

    /// `POST /v1/tasks/{id}/stages/{stage}/decision`: a person answers a run's
    /// question when no edge's condition held.
    pub async fn answer_decision(&self, task: &str, stage: &str, answer: &Answer) -> Result<QuestionView> {
        self.call(
            Method::POST,
            &format!("/v1/tasks/{}/stages/{}/decision", encode(task), encode(stage)),
            Self::json(answer),
        )
        .await
    }

    /// `GET /v1/activity`: recorded activity, then live activity, until the
    /// connection ends.
    pub async fn activity(&self, q: &ActivityQuery) -> Result<impl Stream<Item = Result<Activity>> + use<>> {
        let mut params = vec![];
        if let Some(f) = &q.factory {
            params.push(format!("factory={}", encode(f)));
        }
        if let Some(t) = &q.task {
            params.push(format!("task={}", encode(t)));
        }
        if let Some(a) = q.after {
            params.push(format!("after={a}"));
        }
        if !q.kinds.is_empty() {
            params.push(format!("kinds={}", encode(&q.kinds.join(","))));
        }
        let path = if params.is_empty() {
            "/v1/activity".to_string()
        } else {
            format!("/v1/activity?{}", params.join("&"))
        };
        let resp = self.send(Method::GET, &path, None).await?;
        let status = resp.status();
        if !status.is_success() {
            let bytes = resp
                .into_body()
                .collect()
                .await
                .map(|b| b.to_bytes())
                .unwrap_or_default();
            let body = serde_json::from_slice(&bytes).unwrap_or_else(|_| ErrorBody {
                error: format!("ofrd answered {status}"),
                diagnostics: vec![],
            });
            return Err(Error::Api { status, body });
        }
        let frames = BodyStream::new(resp.into_body());
        Ok(sse_events(frames))
    }
}

/// Parse server-sent events whose data is an [`Activity`].
fn sse_events<S, E>(frames: S) -> impl Stream<Item = Result<Activity>>
where
    S: Stream<Item = std::result::Result<hyper::body::Frame<Bytes>, E>> + Unpin,
    E: fmt::Display,
{
    futures::stream::unfold(
        (frames, BytesMut::new(), false),
        |(mut frames, mut buf, done)| async move {
            if done {
                return None;
            }
            loop {
                if let Some(event) = take_event(&mut buf) {
                    match event {
                        Some(data) => {
                            let item = serde_json::from_str::<Activity>(&data)
                                .map_err(|e| Error::Other(format!("bad activity from ofrd: {e}")));
                            return Some((item, (frames, buf, false)));
                        }
                        None => continue, // a comment or keep-alive
                    }
                }
                match frames.next().await {
                    Some(Ok(frame)) => {
                        if let Ok(data) = frame.into_data() {
                            buf.extend_from_slice(&data);
                        }
                    }
                    Some(Err(e)) => {
                        return Some((
                            Err(Error::Other(format!("activity stream broke: {e}"))),
                            (frames, buf, true),
                        ));
                    }
                    None => return None,
                }
            }
        },
    )
}

/// Take one complete event off the buffer: `Some(Some(data))` for an event
/// with data, `Some(None)` for one without, `None` when no event is complete.
fn take_event(buf: &mut BytesMut) -> Option<Option<String>> {
    let text = std::str::from_utf8(buf).ok()?;
    let normalized = text.replace("\r\n", "\n");
    let end = normalized.find("\n\n")?;
    let event = normalized[..end].to_string();
    let rest = normalized[end + 2..].to_string();
    buf.clear();
    buf.extend_from_slice(rest.as_bytes());
    let data: Vec<&str> = event
        .lines()
        .filter_map(|l| l.strip_prefix("data:"))
        .map(|d| d.strip_prefix(' ').unwrap_or(d))
        .collect();
    Some(if data.is_empty() { None } else { Some(data.join("\n")) })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_events_and_skips_comments() {
        let mut buf = BytesMut::from(&b": keep-alive\n\nevent: activity\nid: 3\ndata: {\"a\":1}\n\npartial"[..]);
        assert_eq!(take_event(&mut buf), Some(None));
        assert_eq!(take_event(&mut buf), Some(Some("{\"a\":1}".into())));
        assert_eq!(take_event(&mut buf), None);
        assert_eq!(&buf[..], b"partial");
    }

    #[test]
    fn encodes_path_segments() {
        assert_eq!(encode("my factory/x"), "my%20factory%2Fx");
    }

    #[test]
    fn hosts_read_like_docker_host() {
        let h = |s: &str| s.parse::<Host>();
        assert_eq!(
            h("unix:///run/ofr/ofrd.sock"),
            Ok(Host::Unix("/run/ofr/ofrd.sock".into()))
        );
        assert_eq!(h("/run/ofr/ofrd.sock"), Ok(Host::Unix("/run/ofr/ofrd.sock".into())));
        assert_eq!(h("tcp://127.0.0.1:7420"), Ok(Host::Tcp("127.0.0.1:7420".into())));
        assert_eq!(h("http://box.local:7420/"), Ok(Host::Tcp("box.local:7420".into())));
        assert_eq!(
            h("https://ofr.example.com:443"),
            Ok(Host::Https("ofr.example.com:443".into()))
        );
        for bad in ["tcp://127.0.0.1", "https://ofr.example.com", "ofrd.sock", "ftp://x:1"] {
            assert!(h(bad).is_err(), "{bad}");
        }
        assert_eq!(h("https://x:443").unwrap().to_string(), "https://x:443");
    }
}
