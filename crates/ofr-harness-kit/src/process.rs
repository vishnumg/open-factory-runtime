//! An agent process that prints one JSON value per line.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, anyhow};
use futures::StreamExt;
use ofr_core::{ExecOptions, Process, ProcessOutput, Sandbox};
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

use crate::clip;

/// How long a closed session has to finish what it is doing and exit.
pub const CLOSE_GRACE: Duration = Duration::from_secs(30);

/// How much of stderr is kept for the error when the agent exits.
const STDERR_TAIL: usize = 16 * 1024;

/// Takes each value the agent prints, in order, whether or not a turn is in
/// progress: an unread pipe would stall the agent.
pub trait Lines: Send + 'static {
    fn line(&mut self, value: Value);
    /// The agent's output ended.
    fn end(&mut self) {}
}

/// Writes lines to the agent's stdin, from anywhere.
#[derive(Clone)]
pub struct Writer(mpsc::UnboundedSender<Option<String>>);

impl Writer {
    /// Queue one JSON value. When the agent has exited it is dropped: the end
    /// of the agent's output says so.
    pub fn send(&self, value: &Value) {
        let _ = self.0.send(Some(format!("{value}\n")));
    }

    /// Queue plain text, for an agent that takes its input as a whole.
    pub fn text(&self, text: &str) {
        let _ = self.0.send(Some(text.to_string()));
    }

    fn close(&self) {
        let _ = self.0.send(None);
    }
}

/// A running agent.
pub struct JsonProcess {
    name: &'static str,
    writer: Writer,
    reader: Option<tokio::task::JoinHandle<()>>,
    exit: Option<Pin<Box<dyn Future<Output = Option<i64>> + Send>>>,
    stderr: Arc<Mutex<Vec<u8>>>,
    closing: Arc<AtomicBool>,
}

/// What to run, and where its raw output goes.
pub struct Command<'a> {
    /// The agent's name, for errors.
    pub name: &'static str,
    pub argv: &'a [String],
    pub options: ExecOptions,
    pub raw: Arc<dyn Fn(&str) + Send + Sync>,
}

impl JsonProcess {
    /// Start the agent; `lines` is made with the writer to its stdin, so it can
    /// answer what the agent asks.
    pub async fn spawn<L: Lines>(
        sandbox: &dyn Sandbox,
        command: Command<'_>,
        lines: impl FnOnce(Writer) -> L,
    ) -> anyhow::Result<Self> {
        let name = command.name;
        let Process {
            mut stdin,
            mut output,
            exit,
        } = sandbox
            .spawn(command.argv, &command.options)
            .await
            .with_context(|| format!("starting {name}"))?;
        let (tx, mut rx) = mpsc::unbounded_channel::<Option<String>>();
        tokio::spawn(async move {
            while let Some(Some(line)) = rx.recv().await {
                let written = async {
                    stdin.write_all(line.as_bytes()).await?;
                    stdin.flush().await
                };
                if written.await.is_err() {
                    break;
                }
            }
            let _ = stdin.shutdown().await;
        });
        let writer = Writer(tx);
        let mut lines = lines(writer.clone());
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let closing = Arc::new(AtomicBool::new(false));
        let (err, closed, raw) = (stderr.clone(), closing.clone(), command.raw);
        let reader = tokio::spawn(async move {
            let mut pending: Vec<u8> = Vec::new();
            while let Some(chunk) = output.next().await {
                match chunk {
                    ProcessOutput::Stderr(b) => {
                        let mut err = err.lock().unwrap();
                        err.extend_from_slice(&b);
                        let cut = err.len().saturating_sub(STDERR_TAIL);
                        err.drain(..cut);
                    }
                    ProcessOutput::Stdout(b) => pending.extend_from_slice(&b),
                }
                // Only a line feed ends a line: agents may print other Unicode
                // line separators inside JSON strings.
                while let Some(i) = pending.iter().position(|c| *c == b'\n') {
                    let line: Vec<u8> = pending.drain(..=i).collect();
                    let text = String::from_utf8_lossy(&line);
                    let text = text.trim();
                    if text.is_empty() {
                        continue;
                    }
                    raw(text);
                    // What a closing agent prints is only kept raw.
                    if closed.load(Ordering::SeqCst) {
                        continue;
                    }
                    match serde_json::from_str(text) {
                        Ok(v) => lines.line(v),
                        Err(_) => tracing::debug!(agent = name, line = %text, "a line is not JSON"),
                    }
                }
            }
            lines.end();
        });
        Ok(Self {
            name,
            writer,
            reader: Some(reader),
            exit: Some(exit),
            stderr,
            closing,
        })
    }

    pub fn writer(&self) -> &Writer {
        &self.writer
    }

    /// Close stdin: an agent that takes its whole input at once starts on it.
    pub fn end_input(&self) {
        self.writer.close();
    }

    /// Wait for the agent to exit; its exit code, when it has one.
    pub async fn wait(&mut self) -> Option<i64> {
        if let Some(reader) = self.reader.take() {
            let _ = reader.await;
        }
        self.exit.take()?.await
    }

    /// Whether the agent's output has ended.
    pub fn finished(&self) -> bool {
        self.reader.as_ref().is_none_or(|r| r.is_finished())
    }

    /// The end of what the agent printed on stderr.
    pub fn stderr(&self) -> String {
        String::from_utf8_lossy(&self.stderr.lock().unwrap()).trim().to_string()
    }

    /// The error for an agent whose output ended before `what`.
    pub async fn exited(&mut self, what: &str) -> anyhow::Error {
        let code = self.wait().await;
        let err = self.stderr();
        anyhow!(
            "{} exited{} before {what}{}",
            self.name,
            code.map(|c| format!(" with {c}")).unwrap_or_default(),
            if err.is_empty() {
                String::new()
            } else {
                format!(": {}", clip(&err, 2000))
            }
        )
    }

    /// End the session: the agent exits when its stdin closes. One that has not
    /// by the end of `grace` is left to end with its sandbox.
    pub async fn close(mut self, grace: Duration) {
        self.closing.store(true, Ordering::SeqCst);
        self.writer.close();
        let _ = tokio::time::timeout(grace, self.wait()).await;
    }
}

impl Drop for JsonProcess {
    /// A session dropped without [`JsonProcess::close`], such as one that
    /// failed to start, still lets the agent exit.
    fn drop(&mut self) {
        self.writer.close();
    }
}
