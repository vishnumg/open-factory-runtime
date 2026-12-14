//! ofr-client: a client for ofrd's `/v1` API, over its Unix socket.
//!
//! One method per endpoint, typed with ofr-types. It never links the runtime,
//! so the `ofr` CLI and other Rust tools stay small.

use std::fmt;
use std::path::{Path, PathBuf};

use bytes::{Bytes, BytesMut};
use futures::{Stream, StreamExt};
use http_body_util::{BodyExt, BodyStream, Full};
use hyper::body::Incoming;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use ofr_types::{
    Activity, AddFactory, Answer, AutomationView, DeliveryView, ErrorBody, FactoryView, FireAutomation, QuestionView,
    RunState, SubmitTask, TaskView, VersionView,
};
use serde::de::DeserializeOwned;
use tokio::net::UnixStream;

/// Why a call failed.
#[derive(Debug)]
pub enum Error {
    /// Nothing answers on the socket.
    Unavailable { socket: PathBuf, source: std::io::Error },
    /// ofrd answered with an error.
    Api { status: StatusCode, body: ErrorBody },
    /// Anything else: a broken connection or an unexpected response.
    Other(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable { socket, source } => write!(f, "ofrd is not running on {} ({source})", socket.display()),
            Self::Api { body, .. } => f.write_str(&body.error),
            Self::Other(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;

/// A client for one ofrd.
#[derive(Debug, Clone)]
pub struct Client {
    socket: PathBuf,
}

/// Which activity to stream.
#[derive(Debug, Clone, Default)]
pub struct ActivityQuery {
    pub factory: Option<String>,
    pub task: Option<String>,
    pub after: Option<u64>,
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
        if parts.is_empty() {
            String::new()
        } else {
            format!("?{}", parts.join("&"))
        }
    }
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
    pub fn new(socket: impl AsRef<Path>) -> Self {
        Self {
            socket: socket.as_ref().to_path_buf(),
        }
    }

    pub fn socket(&self) -> &Path {
        &self.socket
    }

    async fn send(&self, method: Method, path: &str, body: Option<Vec<u8>>) -> Result<Response<Incoming>> {
        let stream = UnixStream::connect(&self.socket)
            .await
            .map_err(|source| Error::Unavailable {
                socket: self.socket.clone(),
                source,
            })?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| Error::Other(format!("connecting to ofrd: {e}")))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut req = Request::builder().method(method).uri(path).header("host", "ofrd");
        if body.is_some() {
            req = req.header("content-type", "application/json");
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
        let resp = self.send(method, path, body).await?;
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
            Self::json(&AddFactory { path: path.into() }),
        )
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

    /// `POST /v1/factories/{f}/tasks`: a manual trigger.
    pub async fn submit(&self, factory: &str, request: &SubmitTask) -> Result<TaskView> {
        self.call(
            Method::POST,
            &format!("/v1/factories/{}/tasks", encode(factory)),
            Self::json(request),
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

    /// `POST /v1/tasks/{id}/gates/{stage}/{gate}`: a person answers a gate.
    pub async fn answer_gate(&self, task: &str, stage: &str, gate: &str, answer: &Answer) -> Result<QuestionView> {
        self.call(
            Method::POST,
            &format!("/v1/tasks/{}/gates/{}/{}", encode(task), encode(stage), encode(gate)),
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
}
