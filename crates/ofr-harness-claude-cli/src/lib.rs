//! ofr-harness-claude-cli: the `claude-code` harness, the default for ofr.
//!
//! One run is one `claude -p` process in the run's sandbox, in streaming JSON
//! mode. ofrd mounts the host's claude binary read-only into the sandbox, so any
//! glibc-based image works. The worker's prompt is appended to claude's system
//! prompt, each message ofr sends is one user message, and every line claude
//! prints becomes activity.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::anyhow;
use async_trait::async_trait;
use ofr_core::{ExecOptions, Harness, HarnessAuthValue, HarnessOutcome, HarnessSession, Mount, Session, SessionLost};
use ofr_harness_kit::process::{CLOSE_GRACE, Command, JsonProcess, Lines};
use ofr_harness_kit::{OFR_DIR, TOOL_OUTPUT, clip, files, host, login, text_of, transport};
use ofr_ofs::ResolvedHarness;
use ofr_types::ActivityKind;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

/// The `harness.type` this adapter serves.
pub const HARNESS_TYPE: &str = "claude-code";

/// Where the binary is mounted in the sandbox.
pub const CLAUDE_IN_SANDBOX: &str = "/opt/ofr/bin/claude";

/// The variables claude logs in with under `auth.source: environment`; any
/// one is enough. Core reads each from the run's factory's secrets (ofrd's
/// environment, or a value set through the API) and passes those that have a
/// value.
pub const LOGIN_SECRETS: [&str; 3] = ["CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"];

/// Where claude reaches Anthropic's API when no `ANTHROPIC_BASE_URL` is set.
pub const ANTHROPIC_API_HOST: &str = "api.anthropic.com";

/// Passed along with a login when set, such as a proxy in front of the API.
pub const LOGIN_SETTINGS: [&str; 1] = ["ANTHROPIC_BASE_URL"];

/// Runs `claude -p`.
#[derive(Debug, Clone)]
pub struct ClaudeCli {
    binary: PathBuf,
}

impl ClaudeCli {
    /// Use the claude binary at `path`, or the one on PATH. It must be the native
    /// Linux build, since it runs inside the sandbox.
    pub fn find(path: Option<&Path>) -> anyhow::Result<Self> {
        let binary = host::locate("claude", path, "claude_path")?;
        match host::kind(&binary)? {
            host::Kind::Elf => {}
            host::Kind::NodeScript | host::Kind::OtherScript => {
                return Err(anyhow!(
                    "{} is a script, not the native claude binary; ofr mounts claude into Linux sandboxes, \
                     so install the native build (`claude install`)",
                    binary.display()
                ));
            }
            host::Kind::Unknown => {
                return Err(anyhow!(
                    "{} is not a Linux executable; ofr mounts claude into Linux sandboxes",
                    binary.display()
                ));
            }
        }
        Ok(Self { binary })
    }

    /// The host binary that is mounted.
    pub fn binary(&self) -> &Path {
        &self.binary
    }
}

/// The MCP config claude reads: the run spec's servers with claude's `type` key.
pub fn mcp_config(servers: &Map<String, Value>) -> Value {
    let mut out = Map::new();
    for (name, entry) in servers {
        let kind = transport(entry).name();
        let mut entry = entry.as_object().cloned().unwrap_or_default();
        entry.insert("type".into(), kind.into());
        out.insert(name.clone(), Value::Object(entry));
    }
    json!({ "mcpServers": out })
}

/// The command line for one session. `resume` continues the session's
/// earlier conversation, kept in the sandbox, after ofrd restarted.
/// `budget_usd` is what this process may spend: claude does not count what a
/// resumed session cost before.
pub fn command(
    session_id: &str,
    model: &str,
    effort: Option<&str>,
    budget_usd: Option<f64>,
    resume: bool,
) -> Vec<String> {
    let mut argv: Vec<String> = [
        CLAUDE_IN_SANDBOX,
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
        // Each message is printed back when a turn takes it, so a result can
        // be matched to the message it answers.
        "--replay-user-messages",
    ]
    .map(String::from)
    .to_vec();
    // An empty model defers to the harness's own default (schema).
    if !model.is_empty() {
        argv.extend(["--model".into(), model.into()]);
    }
    if let Some(e) = effort.filter(|e| !e.is_empty()) {
        argv.extend(["--effort".into(), e.into()]);
    }
    if let Some(usd) = budget_usd {
        argv.extend(["--max-budget-usd".into(), format!("{usd:.4}")]);
    }
    argv.extend(
        [
            "--append-system-prompt-file",
            &format!("{OFR_DIR}/worker.md"),
            "--mcp-config",
            &format!("{OFR_DIR}/mcp.json"),
            "--strict-mcp-config",
            if resume { "--resume" } else { "--session-id" },
            session_id,
            // The sandbox is the boundary, so claude asks no permission (ofr's choice).
            "--permission-mode",
            "bypassPermissions",
        ]
        .map(String::from),
    );
    argv
}

/// The first and only user message of a turn.
pub fn user_message(prompt: &str) -> Value {
    json!({"type": "user", "message": {"role": "user", "content": prompt}})
}

/// What one line of claude's stream-json output means.
#[derive(Debug, Clone, PartialEq)]
pub enum Line {
    Activity(Vec<ActivityKind>),
    /// A turn's final result. `origin` is what started the turn when claude
    /// says, such as `task-notification` for a background task that ended.
    Result {
        outcome: HarnessOutcome,
        kind: ActivityKind,
        origin: Option<String>,
    },
    /// claude took one of ofr's messages: `--replay-user-messages` prints
    /// each back when its turn takes it.
    Taken,
    Ignored,
}

/// Maps claude's lines onto activity, remembering which background tasks are
/// subagents so their state changes are reported and the rest are not.
#[derive(Debug, Default)]
pub struct Mapper {
    /// Each running subagent's task id, with the id of the tool call that started it.
    agents: HashMap<String, String>,
}

impl Mapper {
    /// The subagents that started and have not ended, by the id of the call
    /// that started each, and forgets them.
    pub fn running(&mut self) -> Vec<String> {
        let mut ids: Vec<String> = self.agents.drain().map(|(_, id)| id).collect();
        ids.sort();
        ids
    }
}

/// Map one line of claude's output onto activity, on its own.
pub fn map_line(v: &Value) -> Line {
    Mapper::default().line(v)
}

impl Mapper {
    /// Map one line of claude's output onto activity.
    pub fn line(&mut self, v: &Value) -> Line {
        let u64_at = |path: &[&str]| {
            let mut cur = v;
            for p in path {
                cur = cur.get(p)?;
            }
            cur.as_u64()
        };
        let str_at = |key: &str| v.get(key).and_then(Value::as_str).map(String::from);
        // A subagent's own lines name the tool call that started it.
        let agent = str_at("parent_tool_use_id");
        match (
            v.get("type").and_then(Value::as_str),
            v.get("subtype").and_then(Value::as_str),
        ) {
            (Some("system"), Some("init")) => {
                let mut out = vec![ActivityKind::HarnessStarted {
                    harness: HARNESS_TYPE.into(),
                    model: str_at("model"),
                    session: str_at("session_id"),
                }];
                for s in v.get("mcp_servers").and_then(Value::as_array).into_iter().flatten() {
                    let name = s.get("name").and_then(Value::as_str).unwrap_or("?");
                    let status = s.get("status").and_then(Value::as_str).unwrap_or("?");
                    if status != "connected" {
                        out.push(ActivityKind::Notice {
                            message: format!("MCP server `{name}` is {status}"),
                        });
                    }
                }
                Line::Activity(out)
            }
            (Some("system"), Some("task_started")) => {
                if v.get("task_type").and_then(Value::as_str) != Some("local_agent") {
                    return Line::Ignored;
                }
                let (Some(task), Some(id)) = (str_at("task_id"), str_at("tool_use_id")) else {
                    return Line::Ignored;
                };
                self.agents.insert(task, id.clone());
                Line::Activity(vec![ActivityKind::Subagent {
                    id,
                    status: "running".into(),
                    description: str_at("description"),
                    activity: None,
                    summary: None,
                }])
            }
            (Some("system"), Some("task_progress")) => {
                let Some(id) = str_at("task_id").and_then(|t| self.agents.get(&t).cloned()) else {
                    return Line::Ignored;
                };
                Line::Activity(vec![ActivityKind::Subagent {
                    id,
                    status: "running".into(),
                    description: None,
                    activity: str_at("description").map(|d| clip(&d, 300)),
                    summary: None,
                }])
            }
            (Some("system"), Some("task_notification")) => {
                let Some(id) = str_at("task_id").and_then(|t| self.agents.remove(&t)) else {
                    return Line::Ignored;
                };
                let status = match v.get("status").and_then(Value::as_str) {
                    Some("completed") => "completed",
                    Some("failed") => "failed",
                    _ => "stopped",
                };
                Line::Activity(vec![ActivityKind::Subagent {
                    id,
                    status: status.into(),
                    description: None,
                    activity: None,
                    summary: str_at("summary").map(|s| clip(&s, 4000)),
                }])
            }
            (Some("assistant"), _) => {
                let mut out = vec![];
                for block in v
                    .pointer("/message/content")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    match block.get("type").and_then(Value::as_str) {
                        Some("text") => {
                            let text = block.get("text").and_then(Value::as_str).unwrap_or_default();
                            if !text.trim().is_empty() {
                                out.push(ActivityKind::Message {
                                    text: text.to_string(),
                                    agent: agent.clone(),
                                });
                            }
                        }
                        Some("tool_use") => out.push(ActivityKind::ToolCall {
                            id: block.get("id").and_then(Value::as_str).unwrap_or_default().into(),
                            name: block.get("name").and_then(Value::as_str).unwrap_or_default().into(),
                            input: block.get("input").cloned().unwrap_or(Value::Null),
                            agent: agent.clone(),
                        }),
                        _ => {}
                    }
                }
                Line::Activity(out)
            }
            (Some("user"), _) => {
                if v.get("isReplay").and_then(Value::as_bool) == Some(true) && agent.is_none() {
                    return Line::Taken;
                }
                let mut out = vec![];
                for block in v
                    .pointer("/message/content")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    if block.get("type").and_then(Value::as_str) == Some("tool_result") {
                        out.push(ActivityKind::ToolResult {
                            id: block
                                .get("tool_use_id")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .into(),
                            output: clip(&text_of(block.get("content").unwrap_or(&Value::Null)), TOOL_OUTPUT),
                            is_error: block.get("is_error").and_then(Value::as_bool).unwrap_or(false),
                            agent: agent.clone(),
                        });
                    }
                }
                Line::Activity(out)
            }
            (Some("result"), _) => {
                let is_error = v.get("is_error").and_then(Value::as_bool).unwrap_or(false)
                    || v.get("subtype").and_then(Value::as_str).is_some_and(|s| s != "success");
                let text = str_at("result");
                let cost = v.get("total_cost_usd").and_then(Value::as_f64);
                let origin = v.pointer("/origin/kind").and_then(Value::as_str).map(String::from);
                let outcome = HarnessOutcome {
                    result: text.clone(),
                    is_error,
                    cost_usd: cost,
                    over_budget: v.get("subtype").and_then(Value::as_str) == Some("error_max_budget_usd"),
                };
                let kind = ActivityKind::Result {
                    text,
                    is_error,
                    cost_usd: cost,
                    input_tokens: u64_at(&["usage", "input_tokens"]),
                    output_tokens: u64_at(&["usage", "output_tokens"]),
                    turns: u64_at(&["num_turns"]),
                    duration_ms: u64_at(&["duration_ms"]),
                    unprompted: origin.is_some(),
                };
                Line::Result { outcome, kind, origin }
            }
            _ => Line::Ignored,
        }
    }
}

#[async_trait]
impl Harness for ClaudeCli {
    fn login_secrets(&self, _: &ResolvedHarness) -> Vec<String> {
        LOGIN_SECRETS.map(String::from).to_vec()
    }

    fn login_settings(&self) -> Vec<String> {
        LOGIN_SETTINGS.map(String::from).to_vec()
    }

    fn mounts(&self) -> Vec<Mount> {
        vec![Mount {
            host: self.binary.clone(),
            container: CLAUDE_IN_SANDBOX.into(),
            read_only: true,
        }]
    }

    /// Anthropic's API, or the `ANTHROPIC_BASE_URL` the login sets instead.
    fn hosts(&self, _: &ResolvedHarness, auth: &HarnessAuthValue) -> Vec<String> {
        let base = login(auth, "ANTHROPIC_BASE_URL").and_then(ofr_core::egress::url_host);
        vec![base.unwrap_or_else(|| ANTHROPIC_API_HOST.to_string())]
    }

    async fn start(&self, s: HarnessSession) -> anyhow::Result<Box<dyn Session>> {
        files::write_prompt(&s, &format!("{OFR_DIR}/worker.md")).await?;
        let mcp = serde_json::to_vec_pretty(&mcp_config(&s.mcp_servers))?;
        files::write_private(&s, &format!("{OFR_DIR}/mcp.json"), &mcp).await?;
        files::install_skills(&s, ".claude/skills").await?;

        let mut env = vec![
            ("HOME".to_string(), s.user.home.clone()),
            ("DISABLE_AUTOUPDATER".to_string(), "1".to_string()),
            // No telemetry or error reporting: a run reaches only its model
            // provider, so a networkPolicy needs no Anthropic hosts but the API.
            ("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".to_string(), "1".to_string()),
            // spawn_worker waits for a whole child run.
            ("MCP_TOOL_TIMEOUT".to_string(), "86400000".to_string()),
        ];
        match &s.auth {
            HarnessAuthValue::Secret(v) => env.push(("ANTHROPIC_API_KEY".into(), v.clone())),
            HarnessAuthValue::Environment(login) => {
                env.extend(login.iter().cloned());
                // claude's own login (~/.claude) is never copied into a sandbox,
                // so without one of these claude reports "Not logged in".
                if !env.iter().any(|(k, _)| LOGIN_SECRETS.contains(&k.as_str())) {
                    (s.emit)(ActivityKind::Notice {
                        message: "no Claude login for this factory: set CLAUDE_CODE_OAUTH_TOKEN \
                                  (from `claude setup-token`) or ANTHROPIC_API_KEY where ofrd reads \
                                  secrets (its environment), or give the harness `auth` a secret"
                            .into(),
                    });
                }
            }
        }
        let argv = command(
            &s.run.to_string(),
            &s.spec.harness.model,
            s.spec.harness.reasoning_level.as_deref(),
            s.budget_usd,
            s.resume,
        );
        let (tx, turns) = mpsc::unbounded_channel();
        let asked = Arc::new(AtomicUsize::new(0));
        let reader = Reader {
            asked: asked.clone(),
            turns: tx,
            emit: s.emit,
            unprompted: s.unprompted,
            mapper: Mapper::default(),
            taken: 0,
            replays: false,
        };
        let command = Command {
            name: "claude",
            argv: &argv,
            options: ExecOptions {
                user: Some(s.user.name.clone()),
                workdir: Some(s.workdir.clone()),
                env,
            },
            raw: s.raw,
        };
        let process = JsonProcess::spawn(s.sandbox.as_ref(), command, |_| reader).await?;
        Ok(Box::new(ClaudeSession { process, turns, asked }))
    }
}

/// One `claude -p` process. Its streaming JSON input takes one user message per
/// line and answers each with a turn that ends in a `result` line; the process
/// keeps running, waiting for the next message, until stdin closes.
struct ClaudeSession {
    process: JsonProcess,
    /// The results of the turns ofr's messages started, in order.
    turns: mpsc::UnboundedReceiver<HarnessOutcome>,
    /// Messages ofr sent whose turn has not ended.
    asked: Arc<AtomicUsize>,
}

/// Reads everything claude prints, as it prints it: background subagents keep
/// working between turns.
///
/// A result answers ofr's message only once claude has taken that message
/// (it prints it back); any other result ends a turn claude took by itself,
/// such as when a background subagent finished, and goes to `unprompted`.
struct Reader {
    asked: Arc<AtomicUsize>,
    turns: mpsc::UnboundedSender<HarnessOutcome>,
    emit: Arc<dyn Fn(ActivityKind) + Send + Sync>,
    unprompted: Arc<dyn Fn(HarnessOutcome) + Send + Sync>,
    mapper: Mapper,
    /// ofr's messages claude has taken since the last result.
    taken: usize,
    /// Whether this claude prints messages back at all.
    replays: bool,
}

impl Lines for Reader {
    fn line(&mut self, v: Value) {
        match self.mapper.line(&v) {
            Line::Activity(items) => items.into_iter().for_each(|k| (self.emit)(k)),
            Line::Taken => {
                self.taken += 1;
                self.replays = true;
            }
            Line::Result {
                outcome,
                mut kind,
                origin,
            } => {
                // Without replays, fall back on what claude says started the turn.
                let answers =
                    self.taken > 0 || (!self.replays && origin.is_none() && self.asked.load(Ordering::SeqCst) > 0);
                if let ActivityKind::Result { unprompted, .. } = &mut kind {
                    *unprompted = !answers;
                }
                (self.emit)(kind);
                if answers {
                    self.taken = 0;
                    // Only `send` adds, so this cannot go below zero.
                    if self.asked.load(Ordering::SeqCst) > 0 {
                        self.asked.fetch_sub(1, Ordering::SeqCst);
                    }
                    let _ = self.turns.send(outcome);
                } else {
                    (self.unprompted)(outcome);
                }
            }
            Line::Ignored => {}
        }
    }

    /// claude exited, so subagents it never reported ending ended with it.
    fn end(&mut self) {
        for id in self.mapper.running() {
            (self.emit)(ActivityKind::Subagent {
                id,
                status: "stopped".into(),
                description: None,
                activity: None,
                summary: Some("Its session ended before it finished.".into()),
            });
        }
    }
}

#[async_trait]
impl Session for ClaudeSession {
    async fn send(&mut self, message: &str) -> anyhow::Result<HarnessOutcome> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        self.process.writer().send(&user_message(message));
        match self.turns.recv().await {
            Some(outcome) => Ok(outcome),
            None => {
                let e = self.process.exited("giving a result").await;
                if self.process.stderr().contains("No conversation found with session ID") {
                    return Err(SessionLost.into());
                }
                Err(e)
            }
        }
    }

    async fn close(self: Box<Self>) {
        self.process.close(CLOSE_GRACE).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[test]
    fn maps_a_recorded_session() {
        let fixture = include_str!("../tests/fixtures/session.jsonl");
        let mut kinds = vec![];
        let mut result = None;
        for line in fixture.lines().filter(|l| !l.trim().is_empty()) {
            match map_line(&serde_json::from_str(line).unwrap()) {
                Line::Activity(k) => kinds.extend(k),
                Line::Result { outcome, kind, .. } => {
                    kinds.push(kind);
                    result = Some(outcome);
                }
                Line::Taken | Line::Ignored => {}
            }
        }
        let names: Vec<&str> = kinds
            .iter()
            .map(|k| match k {
                ActivityKind::HarnessStarted { .. } => "started",
                ActivityKind::Notice { .. } => "notice",
                ActivityKind::Message { .. } => "message",
                ActivityKind::ToolCall { .. } => "tool_call",
                ActivityKind::ToolResult { .. } => "tool_result",
                ActivityKind::Result { .. } => "result",
                _ => "other",
            })
            .collect();
        assert_eq!(
            names,
            ["started", "message", "tool_call", "tool_result", "message", "result"]
        );
        assert_eq!(
            kinds[0],
            ActivityKind::HarnessStarted {
                harness: "claude-code".into(),
                model: Some("claude-sonnet-5-5".into()),
                session: Some("0193b0e0-0000-7000-8000-000000000001".into())
            }
        );
        assert!(
            matches!(&kinds[3], ActivityKind::ToolResult { output, is_error: false, .. } if output == "README.md\nsrc")
        );
        let o = result.unwrap();
        assert!(!o.is_error);
        assert_eq!(o.result.as_deref(), Some("Added CONTRIBUTING.md."));
        assert_eq!(o.cost_usd, Some(0.0123));
        assert!(matches!(
            kinds[5],
            ActivityKind::Result {
                input_tokens: Some(1200),
                turns: Some(3),
                ..
            }
        ));
    }

    #[test]
    fn error_results_and_failed_mcp_servers() {
        let v = json!({"type": "result", "subtype": "error_max_turns", "is_error": false});
        assert!(matches!(
            map_line(&v),
            Line::Result {
                outcome: HarnessOutcome { is_error: true, .. },
                ..
            }
        ));
        let v = json!({"type": "system", "subtype": "init", "mcp_servers": [{"name": "ofr", "status": "failed"}]});
        let Line::Activity(k) = map_line(&v) else { panic!() };
        assert_eq!(
            k[1],
            ActivityKind::Notice {
                message: "MCP server `ofr` is failed".into()
            }
        );
    }

    #[test]
    fn command_and_mcp_config() {
        let argv = command("sid", "", Some("high"), None, false);
        assert!(!argv.contains(&"--model".to_string()));
        assert!(argv.windows(2).any(|w| w == ["--effort", "high"]));
        assert!(argv.windows(2).any(|w| w == ["--session-id", "sid"]));
        let resumed = command("sid", "", None, Some(1.23456), true);
        assert!(resumed.windows(2).any(|w| w == ["--max-budget-usd", "1.2346"]));
        assert!(!argv.contains(&"--max-budget-usd".to_string()));
        assert!(resumed.windows(2).any(|w| w == ["--resume", "sid"]));
        assert!(!resumed.contains(&"--session-id".to_string()));
        let servers = json!({
            "ofr": {"url": "http://host.docker.internal:1/mcp/x", "headers": {"Authorization": "Bearer t"}},
            "linear": {"url": "https://mcp.linear.app/sse"},
            "local": {"command": "npx", "args": ["x"]}
        });
        let cfg = mcp_config(servers.as_object().unwrap());
        assert_eq!(cfg["mcpServers"]["ofr"]["type"], "http");
        assert_eq!(cfg["mcpServers"]["linear"]["type"], "sse");
        assert_eq!(cfg["mcpServers"]["local"]["type"], "stdio");
        assert_eq!(cfg["mcpServers"]["ofr"]["headers"]["Authorization"], "Bearer t");
    }

    #[test]
    fn subagents_and_their_lines() {
        let mut m = Mapper::default();
        let started = json!({"type": "system", "subtype": "task_started", "task_id": "a1", "tool_use_id": "toolu_A",
                             "description": "Port the renderer", "task_type": "local_agent"});
        let Line::Activity(k) = m.line(&started) else { panic!() };
        assert_eq!(
            k,
            [ActivityKind::Subagent {
                id: "toolu_A".into(),
                status: "running".into(),
                description: Some("Port the renderer".into()),
                activity: None,
                summary: None
            }]
        );
        // A background shell is no subagent.
        let shell = json!({"type": "system", "subtype": "task_started", "task_id": "b1", "tool_use_id": "toolu_B", "task_type": "local_bash"});
        assert_eq!(m.line(&shell), Line::Ignored);
        let progress =
            json!({"type": "system", "subtype": "task_progress", "task_id": "a1", "description": "Running npm test"});
        let Line::Activity(k) = m.line(&progress) else { panic!() };
        assert!(
            matches!(&k[0], ActivityKind::Subagent { activity: Some(a), status, .. } if a == "Running npm test" && status == "running")
        );
        let said = json!({"type": "assistant", "parent_tool_use_id": "toolu_A",
                          "message": {"content": [{"type": "text", "text": "PR is open"}]}});
        let Line::Activity(k) = m.line(&said) else { panic!() };
        assert_eq!(
            k,
            [ActivityKind::Message {
                text: "PR is open".into(),
                agent: Some("toolu_A".into())
            }]
        );
        let done = json!({"type": "system", "subtype": "task_notification", "task_id": "a1", "status": "completed", "summary": "Opened PR 5"});
        let Line::Activity(k) = m.line(&done) else { panic!() };
        assert!(
            matches!(&k[0], ActivityKind::Subagent { id, status, summary: Some(s), .. }
            if id == "toolu_A" && status == "completed" && s == "Opened PR 5")
        );
        let shell_done =
            json!({"type": "system", "subtype": "task_notification", "task_id": "b1", "status": "completed"});
        assert_eq!(m.line(&shell_done), Line::Ignored);
        let replay = json!({"type": "user", "isReplay": true, "parent_tool_use_id": null, "message": {"role": "user", "content": "hi"}});
        assert_eq!(m.line(&replay), Line::Taken);
    }

    fn result(text: &str, origin: Option<&str>) -> String {
        let mut v = json!({"type": "result", "subtype": "success", "is_error": false, "result": text});
        if let Some(o) = origin {
            v["origin"] = json!({"kind": o});
        }
        v.to_string()
    }

    /// Runs the reader over `lines` with `asked` messages sent, and returns
    /// the results it gave ofr's turns and those it called unprompted.
    fn read_lines(lines: Vec<String>, asked: usize) -> (Vec<String>, Vec<String>, Vec<ActivityKind>) {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let emitted = Arc::new(Mutex::new(vec![]));
        let unprompted = Arc::new(Mutex::new(vec![]));
        let (e, u) = (emitted.clone(), unprompted.clone());
        let mut reader = Reader {
            asked: Arc::new(AtomicUsize::new(asked)),
            turns: tx,
            emit: Arc::new(move |k| e.lock().unwrap().push(k)),
            unprompted: Arc::new(move |o: HarnessOutcome| u.lock().unwrap().push(o.result.unwrap_or_default())),
            mapper: Mapper::default(),
            taken: 0,
            replays: false,
        };
        for l in lines {
            reader.line(serde_json::from_str(&l).unwrap());
        }
        reader.end();
        let mut answered = vec![];
        while let Ok(o) = rx.try_recv() {
            answered.push(o.result.unwrap_or_default());
        }
        let u = unprompted.lock().unwrap().clone();
        let e = emitted.lock().unwrap().clone();
        (answered, u, e)
    }

    #[test]
    fn a_result_answers_a_message_only_once_claude_took_it() {
        let taken =
            json!({"type": "user", "isReplay": true, "message": {"role": "user", "content": "moebis?"}}).to_string();
        // A subagent finished while the task waited, then a person wrote.
        let (answered, unprompted, emitted) = read_lines(
            vec![
                result("PR 5 is ready", Some("task-notification")),
                taken.clone(),
                result("Their app differs", None),
            ],
            1,
        );
        assert_eq!(answered, ["Their app differs"]);
        assert_eq!(unprompted, ["PR 5 is ready"]);
        assert!(matches!(&emitted[0], ActivityKind::Result { unprompted: true, .. }));
        assert!(matches!(&emitted[1], ActivityKind::Result { unprompted: false, .. }));
        // Even when claude does not say what started a turn, once it prints
        // messages back, one before the message was taken is not its answer.
        let (answered, unprompted, _) = read_lines(
            vec![
                taken.clone(),
                result("first", None),
                result("early", None),
                taken,
                result("reply", None),
            ],
            2,
        );
        assert_eq!(answered, ["first", "reply"]);
        assert_eq!(unprompted, ["early"]);
    }

    #[test]
    fn without_replays_a_result_answers_the_open_message() {
        let (answered, unprompted, _) = read_lines(
            vec![result("done", Some("task-notification")), result("reply", None)],
            1,
        );
        assert_eq!(answered, ["reply"]);
        assert_eq!(unprompted, ["done"]);
    }

    #[test]
    fn a_subagent_still_running_when_claude_exits_is_stopped() {
        let started = json!({"type": "system", "subtype": "task_started", "task_id": "a1", "tool_use_id": "toolu_A",
                             "task_type": "local_agent"});
        let (_, _, emitted) = read_lines(vec![started.to_string()], 0);
        assert!(
            matches!(emitted.last(), Some(ActivityKind::Subagent { id, status, .. }) if id == "toolu_A" && status == "stopped")
        );
    }
}
