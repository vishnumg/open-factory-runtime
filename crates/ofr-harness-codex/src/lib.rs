//! ofr-harness-codex: the `codex` harness, OpenAI's Codex CLI.
//!
//! One run is one `codex app-server` process in the run's sandbox: codex's
//! JSON-RPC interface for programs that drive it. A run is one codex thread,
//! each message ofr sends starts a turn, and codex's items become activity.
//!
//! ofrd mounts the host's native codex read-only into the sandbox. It is a
//! static executable, so any Linux image works.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use ofr_core::{ExecOptions, Harness, HarnessAuthValue, HarnessOutcome, HarnessSession, Mount, Session};
use ofr_harness_kit::host::{self, Kind, Program};
use ofr_harness_kit::process::{CLOSE_GRACE, Command};
use ofr_harness_kit::rpc::{Handler, METHOD_NOT_FOUND, Rpc};
use ofr_harness_kit::{AGENTS_SKILLS, TOOL_OUTPUT, Transport, clip, files, login, pairs, text_of, transport};
use ofr_ofs::ResolvedHarness;
use ofr_types::ActivityKind;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

/// The `harness.type` this adapter serves.
pub const HARNESS_TYPE: &str = "codex";

/// An OpenAI API key.
const API_KEY: &str = "OPENAI_API_KEY";
/// A ChatGPT workspace's access token, for programs. codex reads it itself.
const ACCESS_TOKEN: &str = "CODEX_ACCESS_TOKEN";
/// The API to use instead of OpenAI's.
const BASE_URL: &str = "OPENAI_BASE_URL";

/// Runs `codex app-server`.
#[derive(Debug, Clone)]
pub struct Codex {
    program: Program,
}

impl Codex {
    /// Use the codex at `path`, or the one on PATH. npm installs a script that
    /// starts the native executable; ofr mounts the executable.
    pub fn find(path: Option<&Path>) -> anyhow::Result<Self> {
        let found = host::locate("codex", path, "codex_path")?;
        let binary = match host::kind(&found)? {
            Kind::Elf => found,
            Kind::NodeScript => native(&found).ok_or_else(|| {
                anyhow!(
                    "{} has no native codex executable beside it; reinstall codex, or set codex_path in ofrd.toml \
                     to the executable",
                    found.display()
                )
            })?,
            Kind::OtherScript | Kind::Unknown => {
                return Err(anyhow!(
                    "{} is not a Linux executable; ofr mounts codex into Linux sandboxes, so set codex_path in \
                     ofrd.toml to the executable",
                    found.display()
                ));
            }
        };
        Ok(Self {
            program: program(&binary),
        })
    }

    /// The host binary that is mounted.
    pub fn binary(&self) -> &Path {
        &self.program.path
    }
}

/// The native executable of an npm install: in the platform's package, beside
/// `@openai/codex` or inside its own `node_modules`.
fn native(script: &Path) -> Option<PathBuf> {
    let package = script.ancestors().find(|a| a.join("package.json").is_file())?;
    let arch = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        _ => "x64",
    };
    [package.parent()?.to_path_buf(), package.join("node_modules/@openai")]
        .iter()
        .map(|scope| scope.join(format!("codex-linux-{arch}/vendor")))
        .filter_map(|vendor| std::fs::read_dir(vendor).ok())
        .flatten()
        .filter_map(|triple| Some(triple.ok()?.path().join("bin/codex")))
        .find(|p| p.is_file())
}

/// A packaged codex finds its helpers, such as ripgrep, around itself, so the
/// package is mounted whole; a lone executable by itself.
fn program(binary: &Path) -> Program {
    let package = binary
        .parent()
        .and_then(Path::parent)
        .filter(|p| p.join("codex-package.json").is_file());
    let Some(package) = package else {
        return host::executable("codex", binary);
    };
    Program {
        path: binary.to_path_buf(),
        argv: vec!["/opt/ofr/codex/bin/codex".into()],
        mounts: vec![Mount {
            host: package.to_path_buf(),
            container: "/opt/ofr/codex".into(),
            read_only: true,
        }],
    }
}

/// The run's codex settings. They are given to the thread, so nothing in them,
/// such as an MCP server's credentials, is on a command line.
pub fn thread_config(servers: &Map<String, Value>, base_url: Option<&str>) -> (Value, Vec<String>) {
    let mut skipped = vec![];
    let mut out = Map::new();
    for (name, server) in servers {
        let mut entry = match transport(server) {
            Transport::Sse => {
                skipped.push(name.clone());
                continue;
            }
            Transport::Http => json!({"url": server["url"], "http_headers": strings(server.get("headers"))}),
            Transport::Stdio => json!({
                "command": server.get("command").cloned().unwrap_or_default(),
                "args": server.get("args").cloned().unwrap_or_else(|| json!([])),
                "env": strings(server.get("env")),
            }),
        };
        // spawn_worker waits for a whole child run.
        entry["tool_timeout_sec"] = json!(86400);
        // The sandbox is the boundary, so no tool asks for approval.
        entry["default_tools_approval_mode"] = json!("approve");
        out.insert(name.clone(), entry);
    }
    let mut config = json!({
        "mcp_servers": out,
        // Commands see the run's secrets: by default codex hides variables
        // whose names look like credentials.
        "shell_environment_policy": {"inherit": "all", "ignore_default_excludes": true},
    });
    if let Some(url) = base_url {
        config["openai_base_url"] = json!(url);
    }
    (config, skipped)
}

fn strings(object: Option<&Value>) -> Value {
    Value::Object(pairs(object).into_iter().map(|(k, v)| (k, v.into())).collect())
}

#[async_trait]
impl Harness for Codex {
    fn login_secrets(&self, _: &ResolvedHarness) -> Vec<String> {
        vec![API_KEY.into(), ACCESS_TOKEN.into()]
    }

    fn login_settings(&self) -> Vec<String> {
        vec![BASE_URL.into()]
    }

    fn mounts(&self) -> Vec<Mount> {
        self.program.mounts.clone()
    }

    fn hosts(&self, _: &ResolvedHarness, auth: &HarnessAuthValue) -> Vec<String> {
        if let Some(host) = login(auth, BASE_URL).and_then(ofr_core::egress::url_host) {
            return vec![host];
        }
        match (login(auth, API_KEY), login(auth, ACCESS_TOKEN)) {
            (None, Some(_)) => vec!["chatgpt.com".into(), "auth.openai.com".into()],
            _ => vec!["api.openai.com".into()],
        }
    }

    async fn start(&self, s: HarnessSession) -> anyhow::Result<Box<dyn Session>> {
        files::install_skills(&s, AGENTS_SKILLS).await?;
        let mut env = vec![("HOME".to_string(), s.user.home.clone())];
        let key = match &s.auth {
            HarnessAuthValue::Secret(v) => Some(v.as_str()),
            HarnessAuthValue::Environment(_) => login(&s.auth, API_KEY),
        };
        match (key, login(&s.auth, ACCESS_TOKEN)) {
            (Some(_), _) => {}
            (None, Some(token)) => env.push((ACCESS_TOKEN.into(), token.into())),
            (None, None) => (s.emit)(ActivityKind::Notice {
                message: format!(
                    "no Codex login for this factory: set {API_KEY} or {ACCESS_TOKEN} where ofrd reads secrets \
                     (its environment), or give the harness `auth` a secret"
                ),
            }),
        }
        let mut argv = self.program.argv.clone();
        // The login stays in the process's memory, never in a file.
        argv.extend(
            [
                "-c",
                "cli_auth_credentials_store=\"ephemeral\"",
                "-c",
                "analytics.enabled=false",
                "-c",
                "features.plugins=false",
                "-c",
                "features.apps=false",
                "app-server",
            ]
            .map(String::from),
        );
        let (tx, turns) = mpsc::unbounded_channel();
        let (thread, asked) = (Arc::new(OnceLock::new()), Arc::new(AtomicUsize::new(0)));
        let events = Events {
            thread: thread.clone(),
            asked: asked.clone(),
            turns: tx,
            emit: s.emit.clone(),
            unprompted: s.unprompted.clone(),
            turn: Turn::default(),
            echoes: false,
            tokens: None,
        };
        let command = Command {
            name: "codex",
            argv: &argv,
            options: ExecOptions {
                user: Some(s.user.name.clone()),
                workdir: Some(s.workdir.clone()),
                env,
            },
            raw: s.raw.clone(),
        };
        let mut rpc = Rpc::spawn(s.sandbox.as_ref(), command, events).await?;
        rpc.call(
            "initialize",
            json!({"clientInfo": {"name": "ofr", "title": "Open Factory Runtime", "version": env!("CARGO_PKG_VERSION")}}),
        )
        .await?;
        rpc.notify("initialized", json!({}));
        if let Some(key) = key {
            rpc.call("account/login/start", json!({"type": "apiKey", "apiKey": key}))
                .await
                .context("logging in to codex")?;
        }

        let (config, skipped) = thread_config(&s.mcp_servers, login(&s.auth, BASE_URL));
        for name in skipped {
            (s.emit)(ActivityKind::Notice {
                message: format!("the MCP server `{name}` is left out: codex does not support SSE servers"),
            });
        }
        let mut params = json!({
            "cwd": s.workdir,
            "config": config,
            "developerInstructions": s.spec.prompt,
            // The sandbox is the boundary, so codex asks no permission (ofr's choice).
            "approvalPolicy": "never",
            "sandbox": "danger-full-access",
        });
        let harness = &s.spec.harness;
        // An empty model defers to codex's own default (schema).
        if !harness.model.is_empty() {
            params["model"] = json!(harness.model);
        }
        let opened = if s.resume {
            params["threadId"] = json!(files::remembered_session(&s).await?);
            rpc.call("thread/resume", params).await?
        } else {
            rpc.call("thread/start", params).await?
        };
        let id = opened
            .pointer("/thread/id")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("codex gave its thread no id"))?
            .to_string();
        if !s.resume {
            files::remember_session(s.sandbox.as_ref(), &s.user.name, &id).await?;
        }
        let _ = thread.set(id.clone());
        (s.emit)(ActivityKind::HarnessStarted {
            harness: HARNESS_TYPE.into(),
            model: opened.get("model").and_then(Value::as_str).map(String::from),
            session: Some(id.clone()),
        });
        Ok(Box::new(CodexSession {
            rpc,
            thread: id,
            effort: harness.reasoning_level.clone().filter(|e| !e.is_empty()),
            asked,
            turns,
        }))
    }
}

struct CodexSession {
    rpc: Rpc,
    thread: String,
    effort: Option<String>,
    /// Messages ofr sent whose turn has not ended.
    asked: Arc<AtomicUsize>,
    /// The results of the turns ofr's messages started, in order.
    turns: mpsc::UnboundedReceiver<HarnessOutcome>,
}

#[async_trait]
impl Session for CodexSession {
    async fn send(&mut self, message: &str) -> anyhow::Result<HarnessOutcome> {
        let mut params = json!({
            "threadId": self.thread,
            "input": [{"type": "text", "text": message}],
            "clientUserMessageId": MESSAGE_ID,
        });
        if let Some(e) = &self.effort {
            params["effort"] = json!(e);
        }
        self.asked.fetch_add(1, Ordering::SeqCst);
        if let Err(e) = self.rpc.call("turn/start", params).await {
            self.asked.fetch_sub(1, Ordering::SeqCst);
            return Err(e);
        }
        match self.turns.recv().await {
            Some(outcome) => Ok(outcome),
            None => Err(self.rpc.exited("giving a result").await),
        }
    }

    async fn close(self: Box<Self>) {
        self.rpc.close(CLOSE_GRACE).await;
    }
}

/// Marks the messages ofr sends: codex prints it back with the message, which
/// tells ofr's turns from those codex takes by itself.
const MESSAGE_ID: &str = "ofr";

/// What codex says about the turn in progress.
#[derive(Default)]
struct Turn {
    /// The last message, which is the turn's result.
    text: Option<String>,
    /// Whether it took ofr's message.
    ours: bool,
    input_tokens: u64,
    output_tokens: u64,
}

/// Maps codex's notifications onto activity.
struct Events {
    /// The run's thread. codex's own subagents have others, which are not reported.
    thread: Arc<OnceLock<String>>,
    asked: Arc<AtomicUsize>,
    turns: mpsc::UnboundedSender<HarnessOutcome>,
    emit: Arc<dyn Fn(ActivityKind) + Send + Sync>,
    unprompted: Arc<dyn Fn(HarnessOutcome) + Send + Sync>,
    turn: Turn,
    /// Whether this codex prints message ids back at all.
    echoes: bool,
    /// The thread's tokens so far, input and output.
    tokens: Option<(u64, u64)>,
}

fn str_at<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or_default()
}

impl Events {
    fn notice(&self, message: String) {
        (self.emit)(ActivityKind::Notice { message });
    }

    fn item(&mut self, item: &Value, done: bool) {
        let kind = str_at(item, "type");
        let id = str_at(item, "id").to_string();
        match kind {
            "userMessage" if item.get("clientId").and_then(Value::as_str) == Some(MESSAGE_ID) => {
                self.turn.ours = true;
                self.echoes = true;
            }
            "agentMessage" if done => {
                let text = str_at(item, "text");
                if !text.trim().is_empty() {
                    self.turn.text = Some(text.to_string());
                    (self.emit)(ActivityKind::Message {
                        text: text.to_string(),
                        agent: None,
                    });
                }
            }
            _ => {
                let Some((name, input)) = call(kind, item) else { return };
                (self.emit)(if done {
                    let (output, is_error) = result(kind, item);
                    ActivityKind::ToolResult {
                        id,
                        output: clip(&output, TOOL_OUTPUT),
                        is_error,
                        agent: None,
                    }
                } else {
                    ActivityKind::ToolCall {
                        id,
                        name,
                        input,
                        agent: None,
                    }
                });
            }
        }
    }

    fn completed(&mut self, turn: &Value) {
        let ended = std::mem::take(&mut self.turn);
        let is_error = str_at(turn, "status") != "completed";
        let error = turn.pointer("/error/message").and_then(Value::as_str).map(String::from);
        let text = if is_error { error.or(ended.text) } else { ended.text };
        let answers = ended.ours || (!self.echoes && self.asked.load(Ordering::SeqCst) > 0);
        (self.emit)(ActivityKind::Result {
            text: text.clone(),
            is_error,
            cost_usd: None,
            input_tokens: Some(ended.input_tokens),
            output_tokens: Some(ended.output_tokens),
            turns: None,
            duration_ms: turn.get("durationMs").and_then(Value::as_u64),
            unprompted: !answers,
        });
        let outcome = HarnessOutcome {
            result: text,
            is_error,
            cost_usd: None,
            over_budget: false,
        };
        if answers {
            self.asked.fetch_sub(1, Ordering::SeqCst);
            let _ = self.turns.send(outcome);
        } else {
            (self.unprompted)(outcome);
        }
    }
}

/// The tool call an item is, if it is one: its name and input.
fn call(kind: &str, item: &Value) -> Option<(String, Value)> {
    let field = |k: &str| item.get(k).cloned().unwrap_or(Value::Null);
    Some(match kind {
        "commandExecution" => (
            "shell".into(),
            json!({"command": field("command"), "cwd": field("cwd")}),
        ),
        "fileChange" => ("apply_patch".into(), json!({"changes": field("changes")})),
        // The name claude gives an MCP tool, so activity reads the same.
        "mcpToolCall" => (
            format!("mcp__{}__{}", str_at(item, "server"), str_at(item, "tool")),
            field("arguments"),
        ),
        "dynamicToolCall" => (str_at(item, "tool").into(), field("arguments")),
        "collabAgentToolCall" => (str_at(item, "tool").into(), json!({"prompt": field("prompt")})),
        "webSearch" => ("web_search".into(), json!({"query": field("query")})),
        "imageView" => ("view_image".into(), json!({"path": field("path")})),
        "imageGeneration" => ("image_generation".into(), json!({"prompt": field("revisedPrompt")})),
        _ => return None,
    })
}

/// How a tool call ended: its output, and whether it failed.
fn result(kind: &str, item: &Value) -> (String, bool) {
    let failed = matches!(str_at(item, "status"), "failed" | "declined");
    match kind {
        "commandExecution" => {
            let mut output = str_at(item, "aggregatedOutput").to_string();
            let code = item.get("exitCode").and_then(Value::as_i64).unwrap_or(0);
            if code != 0 {
                output.push_str(&format!("\n[exit code {code}]"));
            }
            (output, failed || code != 0)
        }
        "mcpToolCall" => match item.pointer("/error/message").and_then(Value::as_str) {
            Some(e) => (e.to_string(), true),
            None => (text_of(item.pointer("/result/content").unwrap_or(&Value::Null)), failed),
        },
        "dynamicToolCall" => (text_of(item.get("contentItems").unwrap_or(&Value::Null)), failed),
        "fileChange" => {
            let paths = item.get("changes").and_then(Value::as_array).into_iter().flatten();
            (paths.map(|c| str_at(c, "path")).collect::<Vec<_>>().join("\n"), failed)
        }
        "imageGeneration" => (str_at(item, "savedPath").to_string(), failed),
        _ => (String::new(), failed),
    }
}

impl Handler for Events {
    fn notification(&mut self, method: &str, p: &Value) {
        if let (Some(theirs), Some(ours)) = (p.get("threadId").and_then(Value::as_str), self.thread.get())
            && theirs != ours
        {
            return;
        }
        match method {
            "item/started" => self.item(&p["item"], false),
            "item/completed" => self.item(&p["item"], true),
            "turn/completed" => self.completed(&p["turn"]),
            "thread/tokenUsage/updated" => {
                let at = |path: &str| p.pointer(path).and_then(Value::as_u64).unwrap_or(0);
                let total = (
                    at("/tokenUsage/total/inputTokens"),
                    at("/tokenUsage/total/outputTokens"),
                );
                // The total covers the whole thread; a resumed one starts above zero.
                let before = self.tokens.unwrap_or((
                    total.0.saturating_sub(at("/tokenUsage/last/inputTokens")),
                    total.1.saturating_sub(at("/tokenUsage/last/outputTokens")),
                ));
                self.turn.input_tokens += total.0.saturating_sub(before.0);
                self.turn.output_tokens += total.1.saturating_sub(before.1);
                self.tokens = Some(total);
            }
            "mcpServer/startupStatus/updated" if str_at(p, "status") == "failed" => self.notice(format!(
                "MCP server `{}` failed: {}",
                str_at(p, "name"),
                str_at(p, "error")
            )),
            "error" if p.get("willRetry").and_then(Value::as_bool) == Some(true) => self.notice(format!(
                "codex retries after an error: {}",
                p.pointer("/error/message").and_then(Value::as_str).unwrap_or("unknown")
            )),
            "warning" => self.notice(str_at(p, "message").to_string()),
            _ => {}
        }
    }

    /// With approvals off codex asks for none, but a tool may still ask.
    fn request(&mut self, method: &str, _: &Value) -> Result<Value, (i64, String)> {
        match method {
            "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
                Ok(json!({"decision": "accept"}))
            }
            // No person is there to fill in an MCP server's form.
            "mcpServer/elicitation/request" => Ok(json!({"action": "decline"})),
            _ => Err((METHOD_NOT_FOUND, format!("ofr does not support {method}"))),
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

    #[test]
    fn the_thread_gets_the_mcp_servers_codex_supports() {
        let (config, skipped) = thread_config(&servers(), None);
        assert_eq!(skipped, ["sse"]);
        assert!(config.get("openai_base_url").is_none());
        let http = &config["mcp_servers"]["http"];
        assert_eq!(http["http_headers"], json!({"Authorization": "Bearer x"}));
        assert_eq!(http["default_tools_approval_mode"], "approve");
        assert_eq!(config["mcp_servers"]["local"]["command"], "tool");
        assert_eq!(config["mcp_servers"]["local"]["env"], json!({"A": "b"}));
        let (config, _) = thread_config(&Map::new(), Some("http://proxy/v1"));
        assert_eq!(config["openai_base_url"], "http://proxy/v1");
    }
}
