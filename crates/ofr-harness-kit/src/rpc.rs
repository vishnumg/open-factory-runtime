//! JSON-RPC 2.0 with an agent over its stdin and stdout, one message per line.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ofr_core::Sandbox;
use serde_json::{Value, json};
use tokio::sync::oneshot;

use crate::process::{Command, JsonProcess, Lines, Writer};

/// JSON-RPC's code for a method the receiver does not have.
pub const METHOD_NOT_FOUND: i64 = -32601;

/// What the agent sends by itself.
pub trait Handler: Send + 'static {
    fn notification(&mut self, method: &str, params: &Value);
    /// Answer a request; `Err` is a code and a message.
    fn request(&mut self, method: &str, params: &Value) -> Result<Value, (i64, String)>;
    /// The agent's output ended.
    fn end(&mut self) {}
}

type Pending = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<Result<Value, Value>>>>>>;

struct Dispatch<H> {
    handler: H,
    writer: Writer,
    pending: Pending,
}

impl<H: Handler> Lines for Dispatch<H> {
    fn line(&mut self, v: Value) {
        let empty = Value::Null;
        let params = v.get("params").unwrap_or(&empty);
        match (v.get("method").and_then(Value::as_str), v.get("id")) {
            (Some(method), Some(id)) => {
                let answer = match self.handler.request(method, params) {
                    Ok(result) => json!({"jsonrpc": "2.0", "id": id, "result": result}),
                    Err((code, message)) => {
                        json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
                    }
                };
                self.writer.send(&answer);
            }
            (Some(method), None) => self.handler.notification(method, params),
            (None, Some(id)) => {
                let waiting = id
                    .as_u64()
                    .and_then(|id| self.pending.lock().unwrap().as_mut()?.remove(&id));
                if let Some(tx) = waiting {
                    let _ = tx.send(match v.get("error") {
                        Some(e) => Err(e.clone()),
                        None => Ok(v.get("result").cloned().unwrap_or(Value::Null)),
                    });
                }
            }
            (None, None) => {}
        }
    }

    fn end(&mut self) {
        // Whoever waits for an answer learns there is none.
        self.pending.lock().unwrap().take();
        self.handler.end();
    }
}

/// The agent as a JSON-RPC peer.
pub struct Rpc {
    process: JsonProcess,
    pending: Pending,
    next: u64,
}

impl Rpc {
    pub async fn spawn<H: Handler>(sandbox: &dyn Sandbox, command: Command<'_>, handler: H) -> anyhow::Result<Self> {
        let pending: Pending = Arc::new(Mutex::new(Some(HashMap::new())));
        let shared = pending.clone();
        let process = JsonProcess::spawn(sandbox, command, |writer| Dispatch {
            handler,
            writer,
            pending: shared,
        })
        .await?;
        Ok(Self {
            process,
            pending,
            next: 0,
        })
    }

    /// Call a method and wait for its result. Everything the agent sent before
    /// its answer has been handled by then.
    pub async fn call(&mut self, method: &str, params: Value) -> anyhow::Result<Value> {
        self.next += 1;
        let (tx, rx) = oneshot::channel();
        if let Some(waiting) = self.pending.lock().unwrap().as_mut() {
            waiting.insert(self.next, tx);
        }
        let message = json!({"jsonrpc": "2.0", "id": self.next, "method": method, "params": params});
        self.process.writer().send(&message);
        match rx.await {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(e)) => Err(anyhow::anyhow!("`{method}` failed: {}", error_text(&e))),
            Err(_) => Err(self.exited(&format!("answering `{method}`")).await),
        }
    }

    pub fn notify(&self, method: &str, params: Value) {
        self.process
            .writer()
            .send(&json!({"jsonrpc": "2.0", "method": method, "params": params}));
    }

    /// The error for an agent whose output ended before `what`.
    pub async fn exited(&mut self, what: &str) -> anyhow::Error {
        self.process.exited(what).await
    }

    /// End the session, as [`JsonProcess::close`] does.
    pub async fn close(self, grace: Duration) {
        self.process.close(grace).await;
    }
}

/// A JSON-RPC error's message, with its data when that says more.
fn error_text(e: &Value) -> String {
    let message = e.get("message").and_then(Value::as_str).unwrap_or("unknown error");
    match e.get("data") {
        None | Some(Value::Null) => message.to_string(),
        Some(Value::String(s)) => format!("{message}: {s}"),
        Some(data) => match ["message", "details"]
            .iter()
            .find_map(|k| data.get(k).and_then(Value::as_str))
        {
            Some(s) => format!("{message}: {s}"),
            None => format!("{message}: {data}"),
        },
    }
}
