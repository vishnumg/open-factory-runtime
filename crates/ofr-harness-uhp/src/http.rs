//! HTTP to a server inside a sandbox.
//!
//! The server listens on the sandbox's own loopback, which nothing outside can
//! reach, whatever the sandbox's network. Each request goes through a process
//! in the sandbox that connects its stdin and stdout to the server's port.

use std::sync::Arc;

use anyhow::{Context, anyhow, bail};
use bytes::Bytes;
use futures::StreamExt;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Method, Request, StatusCode};
use hyper_util::rt::TokioIo;
use ofr_core::{ExecOptions, Process, ProcessOutput, Sandbox};
use serde_json::Value;
use tokio_util::io::StreamReader;

/// The protocol version this adapter speaks.
pub const VERSION: &str = "2026-10-19";

/// Connects stdin and stdout to a port. The write side ends with stdin, which
/// stays open until the response has been read. A shell gives a background
/// command no stdin of its own accord, so it is passed as another descriptor.
const TUNNEL: &str = r#"exec 3<>"/dev/tcp/127.0.0.1/$1" 4<&0 || exit 1; cat <&4 >&3 & cat <&3; kill $! 2>/dev/null"#;

#[derive(Clone)]
pub struct Client {
    pub sandbox: Arc<dyn Sandbox>,
    pub user: String,
    pub port: u16,
    /// The bearer token the server was given.
    pub token: Option<String>,
}

impl Client {
    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> anyhow::Result<hyper::Response<Incoming>> {
        let options = ExecOptions {
            user: Some(self.user.clone()),
            ..ExecOptions::default()
        };
        let argv = ["bash", "-c", TUNNEL, "tunnel", &self.port.to_string()].map(String::from);
        let Process { stdin, output, .. } = self.sandbox.spawn(&argv, &options).await?;
        let read = StreamReader::new(output.filter_map(|chunk| async move {
            match chunk {
                ProcessOutput::Stdout(b) => Some(Ok::<Bytes, std::io::Error>(b)),
                ProcessOutput::Stderr(_) => None,
            }
        }));
        let io = TokioIo::new(tokio::io::join(Box::pin(read), stdin));
        let (mut sender, connection) = hyper::client::conn::http1::handshake(io).await?;
        tokio::spawn(connection);
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("host", format!("127.0.0.1:{}", self.port))
            .header("connection", "close")
            .header("uhp-version", VERSION);
        if let Some(token) = &self.token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        let bytes = match body {
            Some(v) => {
                request = request.header("content-type", "application/json");
                Bytes::from(v.to_string())
            }
            None => Bytes::new(),
        };
        Ok(sender.send_request(request.body(Full::new(bytes))?).await?)
    }

    /// Call the server; a UHP error is an error with its message.
    async fn call(&self, method: Method, path: &str, body: Option<&Value>) -> anyhow::Result<Value> {
        let what = format!("{method} {path}");
        let response = self
            .send(method, path, body)
            .await
            .with_context(|| format!("{what} did not reach the UHP server"))?;
        let status = response.status();
        let body = response.into_body().collect().await?.to_bytes();
        if !status.is_success() {
            bail!("{what} failed: {}", failure(status, &body));
        }
        serde_json::from_slice(&body).with_context(|| format!("{what} did not answer in JSON"))
    }

    pub async fn get(&self, path: &str) -> anyhow::Result<Value> {
        self.call(Method::GET, path, None).await
    }

    pub async fn post(&self, path: &str, body: &Value) -> anyhow::Result<Value> {
        self.call(Method::POST, path, Some(body)).await
    }

    pub async fn put(&self, path: &str, body: &Value) -> anyhow::Result<Value> {
        self.call(Method::PUT, path, Some(body)).await
    }

    /// POST and give each server-sent event to `on`. Returns when the stream
    /// ends, however it ends: the caller knows whether it was complete.
    pub async fn stream(&self, path: &str, body: &Value, mut on: impl FnMut(Value) + Send) -> anyhow::Result<()> {
        let response = self
            .send(Method::POST, path, Some(body))
            .await
            .with_context(|| format!("POST {path} did not reach the UHP server"))?;
        let status = response.status();
        let mut body = response.into_body();
        if !status.is_success() {
            return Err(anyhow!(
                "POST {path} failed: {}",
                failure(status, &body.collect().await?.to_bytes())
            ));
        }
        let mut events = Events::default();
        while let Some(Ok(frame)) = body.frame().await {
            if let Ok(data) = frame.into_data() {
                events.push(&data).into_iter().for_each(&mut on);
            }
        }
        Ok(())
    }
}

/// What a failed response says, in UHP's error envelope or not.
fn failure(status: StatusCode, body: &[u8]) -> String {
    let v: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
    let at = |p: &str| v.pointer(p).and_then(Value::as_str);
    match (at("/error/message"), at("/error/code")) {
        (Some(m), Some(c)) => format!("{m} ({c})"),
        (Some(m), None) => m.to_string(),
        _ => format!(
            "HTTP {status} {}",
            ofr_harness_kit::clip(String::from_utf8_lossy(body).trim(), 500)
        ),
    }
}

/// Splits a server-sent event stream into its events' JSON data.
#[derive(Default)]
pub struct Events {
    pending: Vec<u8>,
    data: String,
}

impl Events {
    pub fn push(&mut self, bytes: &[u8]) -> Vec<Value> {
        self.pending.extend_from_slice(bytes);
        let mut out = vec![];
        while let Some(i) = self.pending.iter().position(|c| *c == b'\n') {
            let line: Vec<u8> = self.pending.drain(..=i).collect();
            let line = String::from_utf8_lossy(&line);
            let line = line.trim_end_matches(['\r', '\n']);
            if line.is_empty() {
                // A blank line ends an event.
                if let Ok(v) = serde_json::from_str(&std::mem::take(&mut self.data)) {
                    out.push(v);
                }
            } else if let Some(data) = line.strip_prefix("data:") {
                if !self.data.is_empty() {
                    self.data.push('\n');
                }
                self.data.push_str(data.strip_prefix(' ').unwrap_or(data));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn events_arrive_in_any_pieces() {
        let mut e = Events::default();
        assert!(e.push(b": ping\n\nevent: x\nda").is_empty());
        assert!(e.push(b"ta: {\"a\":\r\ndata: 1}\r\n").is_empty());
        assert_eq!(e.push(b"\r\ndata: {\"b\":2}\n\n"), [json!({"a": 1}), json!({"b": 2})]);
    }

    #[test]
    fn failures_use_the_error_envelope() {
        let body = json!({"error": {"type": "x", "code": "unsupported_base", "message": "no such base"}}).to_string();
        assert_eq!(
            failure(StatusCode::UNPROCESSABLE_ENTITY, body.as_bytes()),
            "no such base (unsupported_base)"
        );
        assert!(failure(StatusCode::BAD_GATEWAY, b"oops").contains("502"));
    }
}
