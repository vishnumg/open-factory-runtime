//! ofr-harness-gemini: the `gemini` harness, Google's Gemini CLI.
//!
//! Gemini CLI's interface for programs is its headless mode: one process takes
//! one prompt, prints its events as JSON lines and exits. So each message ofr
//! sends is one process, and Gemini CLI's own session, kept in the agent's home
//! directory under the run's id, carries the conversation from one to the next.
//!
//! ofrd mounts the host's Gemini CLI and Node.js read-only into the sandbox.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use ofr_core::{ExecOptions, Harness, HarnessAuthValue, HarnessOutcome, HarnessSession, Mount, Sandbox, Session};
use ofr_harness_kit::host::{self, Program};
use ofr_harness_kit::process::{Command, JsonProcess, Lines};
use ofr_harness_kit::{AGENTS_SKILLS, TOOL_OUTPUT, Transport, clip, files, login, transport};
use ofr_ofs::ResolvedHarness;
use ofr_types::ActivityKind;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

/// The `harness.type` this adapter serves.
pub const HARNESS_TYPE: &str = "gemini";

/// A Gemini API key.
const API_KEY: &str = "GEMINI_API_KEY";
/// The API to use instead of Google's.
const BASE_URL: &str = "GOOGLE_GEMINI_BASE_URL";

/// Runs `gemini` headless.
#[derive(Debug, Clone)]
pub struct Gemini {
    program: Program,
}

impl Gemini {
    /// Use the Gemini CLI at `path`, or the one on PATH, with Node.js at `node`
    /// or on PATH.
    pub fn find(path: Option<&Path>, node: Option<&Path>) -> anyhow::Result<Self> {
        Ok(Self {
            program: host::agent("gemini", path, "gemini_path", node)?,
        })
    }

    /// The host program that is mounted.
    pub fn path(&self) -> &Path {
        &self.program.path
    }
}

/// The run's Gemini CLI settings, which are the agent user's own.
pub fn settings(servers: &Map<String, Value>, harness: &ResolvedHarness) -> Value {
    let mut mcp = Map::new();
    for (name, server) in servers {
        let mut entry = server.as_object().cloned().unwrap_or_default();
        // Gemini CLI tells the two HTTP transports apart by the key.
        if transport(server) == Transport::Http
            && let Some(url) = entry.remove("url")
        {
            entry.insert("httpUrl".into(), url);
        }
        // spawn_worker waits for a whole child run.
        entry.insert("timeout".into(), json!(86_400_000));
        entry.insert("trust".into(), json!(true));
        mcp.insert(name.clone(), Value::Object(entry));
    }
    let mut out = json!({
        "mcpServers": mcp,
        "security": {"auth": {"selectedType": "gemini-api-key"}},
        "general": {"enableAutoUpdate": false, "enableAutoUpdateNotification": false},
        "privacy": {"usageStatisticsEnabled": false},
    });
    if let Some(level) = harness.reasoning_level.as_deref().filter(|l| !l.is_empty()) {
        // Gemini CLI may use another model than the one named, such as a
        // newer version, so this matches every model a conversation uses.
        out["modelConfigs"] = json!({"customOverrides": [{
            "match": {"isChatModel": true},
            "modelConfig": {"generateContentConfig": {"thinkingConfig": {"thinkingLevel": level.to_uppercase()}}},
        }]});
    }
    out
}

#[async_trait]
impl Harness for Gemini {
    fn login_secrets(&self, _: &ResolvedHarness) -> Vec<String> {
        vec![API_KEY.into()]
    }

    fn login_settings(&self) -> Vec<String> {
        vec![BASE_URL.into()]
    }

    fn mounts(&self) -> Vec<Mount> {
        self.program.mounts.clone()
    }

    fn hosts(&self, _: &ResolvedHarness, auth: &HarnessAuthValue) -> Vec<String> {
        let base = login(auth, BASE_URL).and_then(ofr_core::egress::url_host);
        vec![base.unwrap_or_else(|| "generativelanguage.googleapis.com".into())]
    }

    async fn start(&self, s: HarnessSession) -> anyhow::Result<Box<dyn Session>> {
        files::install_skills(&s, AGENTS_SKILLS).await?;
        // The settings hold credentials, so only the agent reads them. The
        // worker's prompt is the agent user's own context file, which Gemini CLI
        // adds to its instructions; its system prompt can only be replaced.
        let dir = format!("{}/.gemini", s.user.home);
        files::make_dir(&s, &dir).await?;
        let body = serde_json::to_vec_pretty(&settings(&s.mcp_servers, &s.spec.harness))?;
        files::write_private(&s, &format!("{dir}/settings.json"), &body).await?;
        files::write_prompt(&s, &format!("{dir}/GEMINI.md")).await?;

        let mut env = vec![
            ("HOME".to_string(), s.user.home.clone()),
            // The sandbox is the boundary, so the workspace is trusted (ofr's choice).
            ("GEMINI_CLI_TRUST_WORKSPACE".to_string(), "true".to_string()),
        ];
        match &s.auth {
            HarnessAuthValue::Secret(v) => env.push((API_KEY.into(), v.clone())),
            HarnessAuthValue::Environment(vars) => {
                env.extend(vars.iter().cloned());
                if login(&s.auth, API_KEY).is_none() {
                    (s.emit)(ActivityKind::Notice {
                        message: format!(
                            "no Gemini login for this factory: set {API_KEY} where ofrd reads secrets (its \
                             environment), or give the harness `auth` a secret"
                        ),
                    });
                }
            }
        }
        let mut argv = self.program.argv.clone();
        argv.extend(["--output-format", "stream-json", "--approval-mode", "yolo"].map(String::from));
        // An empty model defers to Gemini CLI's own default (schema).
        if !s.spec.harness.model.is_empty() {
            argv.extend(["--model".into(), s.spec.harness.model.clone()]);
        }
        Ok(Box::new(GeminiSession {
            sandbox: s.sandbox,
            argv,
            options: ExecOptions {
                user: Some(s.user.name),
                workdir: Some(s.workdir),
                env,
            },
            id: s.run.to_string(),
            started: s.resume,
            emit: s.emit,
            raw: s.raw,
        }))
    }
}

struct GeminiSession {
    sandbox: Arc<dyn Sandbox>,
    argv: Vec<String>,
    options: ExecOptions,
    /// The run's id, which is also the Gemini CLI session's.
    id: String,
    /// Whether the session exists, so the next process continues it.
    started: bool,
    emit: Arc<dyn Fn(ActivityKind) + Send + Sync>,
    raw: Arc<dyn Fn(&str) + Send + Sync>,
}

#[async_trait]
impl Session for GeminiSession {
    async fn send(&mut self, message: &str) -> anyhow::Result<HarnessOutcome> {
        let mut argv = self.argv.clone();
        let flag = if self.started { "--resume" } else { "--session-id" };
        argv.extend([flag.to_string(), self.id.clone()]);
        let (tx, mut results) = mpsc::unbounded_channel();
        let mapper = Mapper::new(tx, self.emit.clone(), !self.started);
        let command = Command {
            name: "gemini",
            argv: &argv,
            options: self.options.clone(),
            raw: self.raw.clone(),
        };
        let mut process = JsonProcess::spawn(self.sandbox.as_ref(), command, |_| mapper).await?;
        // The prompt goes in on stdin: a command line is visible and limited.
        process.writer().text(message);
        process.end_input();
        let outcome = results.recv().await;
        let Some(outcome) = outcome else {
            return Err(process.exited("giving a result").await);
        };
        // The next process reads the session this one writes, so it must end first.
        process.wait().await;
        self.started = true;
        Ok(outcome)
    }

    async fn close(self: Box<Self>) {}
}

/// Maps Gemini CLI's events onto activity.
struct Mapper {
    results: mpsc::UnboundedSender<HarnessOutcome>,
    emit: Arc<dyn Fn(ActivityKind) + Send + Sync>,
    /// Whether this process starts the session.
    first: bool,
    /// The message being written, which arrives in pieces.
    writing: String,
    /// The last whole message, which is the turn's result.
    last: Option<String>,
}

impl Mapper {
    fn new(
        results: mpsc::UnboundedSender<HarnessOutcome>,
        emit: Arc<dyn Fn(ActivityKind) + Send + Sync>,
        first: bool,
    ) -> Self {
        Self {
            results,
            emit,
            first,
            writing: String::new(),
            last: None,
        }
    }

    fn finish_message(&mut self) {
        let text = std::mem::take(&mut self.writing);
        if !text.trim().is_empty() {
            self.last = Some(text.clone());
            (self.emit)(ActivityKind::Message { text, agent: None });
        }
    }
}

impl Lines for Mapper {
    fn line(&mut self, v: Value) {
        let at = |key: &str| v.get(key).and_then(Value::as_str).unwrap_or_default().to_string();
        let error = || v.pointer("/error/message").and_then(Value::as_str).map(String::from);
        match at("type").as_str() {
            "init" if self.first => (self.emit)(ActivityKind::HarnessStarted {
                harness: HARNESS_TYPE.into(),
                model: Some(at("model")).filter(|m| !m.is_empty()),
                session: Some(at("session_id")).filter(|s| !s.is_empty()),
            }),
            "message" if at("role") == "assistant" => {
                self.writing.push_str(&at("content"));
                if v.get("delta").and_then(Value::as_bool) != Some(true) {
                    self.finish_message();
                }
            }
            "tool_use" => {
                self.finish_message();
                (self.emit)(ActivityKind::ToolCall {
                    id: at("tool_id"),
                    name: at("tool_name"),
                    input: v.get("parameters").cloned().unwrap_or(Value::Null),
                    agent: None,
                });
            }
            "tool_result" => (self.emit)(ActivityKind::ToolResult {
                id: at("tool_id"),
                output: clip(&error().unwrap_or_else(|| at("output")), TOOL_OUTPUT),
                is_error: at("status") != "success",
                agent: None,
            }),
            "error" => (self.emit)(ActivityKind::Notice { message: at("message") }),
            "result" => {
                self.finish_message();
                let is_error = at("status") != "success";
                let text = if is_error {
                    error().or(self.last.take())
                } else {
                    self.last.take()
                };
                let stat = |k: &str| v.get("stats").and_then(|s| s.get(k)).and_then(Value::as_u64);
                (self.emit)(ActivityKind::Result {
                    text: text.clone(),
                    is_error,
                    cost_usd: None,
                    input_tokens: stat("input_tokens"),
                    output_tokens: stat("output_tokens"),
                    turns: None,
                    duration_ms: stat("duration_ms"),
                    unprompted: false,
                });
                let _ = self.results.send(HarnessOutcome {
                    result: text,
                    is_error,
                    cost_usd: None,
                    over_budget: false,
                });
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn servers() -> Map<String, Value> {
        let Value::Object(m) = json!({
            "http": {"type": "http", "url": "https://a.example/mcp", "headers": {"Authorization": "Bearer x"}},
            "sse": {"type": "sse", "url": "https://b.example/sse"},
            "local": {"command": "tool", "args": ["-v"], "env": {"A": "b"}},
        }) else {
            unreachable!()
        };
        m
    }

    fn harness(model: &str, level: Option<&str>) -> ResolvedHarness {
        ResolvedHarness {
            kind: HARNESS_TYPE.into(),
            model: model.into(),
            reasoning_level: level.map(String::from),
            auth: None,
        }
    }

    #[test]
    fn settings_hold_the_mcp_servers_and_the_reasoning_level() {
        let s = settings(&servers(), &harness("gemini-3-pro", Some("high")));
        // `httpUrl` is streamable HTTP, `url` is SSE.
        assert_eq!(s["mcpServers"]["http"]["httpUrl"], "https://a.example/mcp");
        assert!(s["mcpServers"]["http"].get("url").is_none());
        assert_eq!(s["mcpServers"]["sse"]["url"], "https://b.example/sse");
        assert_eq!(s["mcpServers"]["local"]["command"], "tool");
        let config = &s["modelConfigs"]["customOverrides"][0]["modelConfig"]["generateContentConfig"];
        assert_eq!(config["thinkingConfig"]["thinkingLevel"], "HIGH");
        let plain = settings(&Map::new(), &harness("gemini-3-pro", None));
        assert!(plain.get("modelConfigs").is_none());
    }
}
