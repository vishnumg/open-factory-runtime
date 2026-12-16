//! ofr-harness-claude-cli: the `claude-code` harness, the default for ofr.
//!
//! One run is one `claude -p` process in the run's sandbox, in streaming JSON
//! mode. ofrd mounts the host's claude binary read-only into the sandbox, so any
//! glibc-based image works. The worker's prompt is appended to claude's system
//! prompt, each message ofr sends is one user message, and every line claude
//! prints becomes activity.

use std::path::{Path, PathBuf};

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use futures::StreamExt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use futures::Stream;
use ofr_core::{ExecOptions, Harness, HarnessAuthValue, HarnessOutcome, HarnessSession, Mount, ProcessOutput, Session};
use ofr_types::ActivityKind;
use serde_json::{Map, Value, json};
use tokio::io::{AsyncWrite, AsyncWriteExt};

/// The `harness.type` this adapter serves.
pub const HARNESS_TYPE: &str = "claude-code";

/// Where the binary is mounted in the sandbox.
pub const CLAUDE_IN_SANDBOX: &str = "/opt/ofr/bin/claude";

/// Where ofr puts the session's files in the sandbox.
const OFR_DIR: &str = "/ofr";

/// The variables claude logs in with under `auth.source: environment`; any
/// one is enough. Core reads each from the run's factory's secrets (ofrd's
/// environment, or a value set through the API) and passes those that have a
/// value.
pub const LOGIN_SECRETS: &[&str] = &["CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"];

/// Where claude reaches Anthropic's API when no `ANTHROPIC_BASE_URL` is set.
pub const ANTHROPIC_API_HOST: &str = "api.anthropic.com";

/// Passed along with a login when set, such as a proxy in front of the API.
pub const LOGIN_SETTINGS: &[&str] = &["ANTHROPIC_BASE_URL"];

/// Runs `claude -p`.
#[derive(Debug, Clone)]
pub struct ClaudeCli {
    binary: PathBuf,
}

impl ClaudeCli {
    /// Use the claude binary at `path`, or the one on PATH. It must be the native
    /// Linux build, since it runs inside the sandbox.
    pub fn find(path: Option<&Path>) -> anyhow::Result<Self> {
        let found = match path {
            Some(p) => p.to_path_buf(),
            None => which("claude")
                .ok_or_else(|| anyhow!("no `claude` on PATH; install Claude Code, or set claude_path in ofrd.toml"))?,
        };
        let binary = std::fs::canonicalize(&found).with_context(|| format!("resolving {}", found.display()))?;
        let mut head = [0u8; 4];
        use std::io::Read;
        std::fs::File::open(&binary)
            .and_then(|mut f| f.read_exact(&mut head))
            .with_context(|| format!("reading {}", binary.display()))?;
        if head.starts_with(b"#!") {
            return Err(anyhow!(
                "{} is a script, not the native claude binary; ofr mounts claude into Linux sandboxes, \
                 so install the native build (`claude install`)",
                binary.display()
            ));
        }
        if head != *b"\x7fELF" {
            return Err(anyhow!(
                "{} is not a Linux executable; ofr mounts claude into Linux sandboxes",
                binary.display()
            ));
        }
        Ok(Self { binary })
    }

    /// The host binary that is mounted.
    pub fn binary(&self) -> &Path {
        &self.binary
    }
}

fn which(name: &str) -> Option<PathBuf> {
    std::env::var_os("PATH")
        .into_iter()
        .flat_map(|p| std::env::split_paths(&p).collect::<Vec<_>>())
        .map(|d| d.join(name))
        .find(|p| p.is_file())
}

/// The MCP config claude reads: the run spec's servers with claude's `type` key.
/// A URL ending in `/sse` is an SSE server; any other URL is streamable HTTP
/// (ofr's choice: the spec says only "HTTP/SSE").
pub fn mcp_config(servers: &Map<String, Value>) -> Value {
    let mut out = Map::new();
    for (name, entry) in servers {
        let mut entry = entry.as_object().cloned().unwrap_or_default();
        let kind = match entry.get("url").and_then(Value::as_str) {
            Some(url) if url.trim_end_matches('/').ends_with("/sse") => "sse",
            Some(_) => "http",
            None => "stdio",
        };
        entry.insert("type".into(), kind.into());
        out.insert(name.clone(), Value::Object(entry));
    }
    json!({ "mcpServers": out })
}

/// The command line for one session. `resume` continues the session's
/// earlier conversation, kept in the sandbox, after ofrd restarted.
pub fn command(session_id: &str, model: &str, effort: Option<&str>, resume: bool) -> Vec<String> {
    let mut argv: Vec<String> = [
        CLAUDE_IN_SANDBOX,
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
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
pub fn user_message(prompt: &str) -> String {
    json!({"type": "user", "message": {"role": "user", "content": prompt}}).to_string()
}

fn text_of(content: &Value) -> String {
    match content {
        Value::String(s) => s.clone(),
        Value::Array(items) => items
            .iter()
            .filter_map(|i| i.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn clip(s: String, max: usize) -> String {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &s[..end])
}

/// What one line of claude's stream-json output means.
#[derive(Debug, Clone, PartialEq)]
pub enum Line {
    Activity(Vec<ActivityKind>),
    /// The turn's final result.
    Result(HarnessOutcome, ActivityKind),
    Ignored,
}

/// Map one line of claude's output onto activity.
pub fn map_line(v: &Value) -> Line {
    let u64_at = |path: &[&str]| {
        let mut cur = v;
        for p in path {
            cur = cur.get(p)?;
        }
        cur.as_u64()
    };
    match v.get("type").and_then(Value::as_str) {
        Some("system") if v.get("subtype").and_then(Value::as_str) == Some("init") => {
            let mut out = vec![ActivityKind::HarnessStarted {
                harness: HARNESS_TYPE.into(),
                model: v.get("model").and_then(Value::as_str).map(String::from),
                session: v.get("session_id").and_then(Value::as_str).map(String::from),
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
        Some("assistant") => {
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
                            out.push(ActivityKind::Message { text: text.to_string() });
                        }
                    }
                    Some("tool_use") => out.push(ActivityKind::ToolCall {
                        id: block.get("id").and_then(Value::as_str).unwrap_or_default().into(),
                        name: block.get("name").and_then(Value::as_str).unwrap_or_default().into(),
                        input: block.get("input").cloned().unwrap_or(Value::Null),
                    }),
                    _ => {}
                }
            }
            Line::Activity(out)
        }
        Some("user") => {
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
                        output: clip(text_of(block.get("content").unwrap_or(&Value::Null)), 4000),
                        is_error: block.get("is_error").and_then(Value::as_bool).unwrap_or(false),
                    });
                }
            }
            Line::Activity(out)
        }
        Some("result") => {
            let is_error = v.get("is_error").and_then(Value::as_bool).unwrap_or(false)
                || v.get("subtype").and_then(Value::as_str).is_some_and(|s| s != "success");
            let text = v.get("result").and_then(Value::as_str).map(String::from);
            let cost = v.get("total_cost_usd").and_then(Value::as_f64);
            let outcome = HarnessOutcome {
                result: text.clone(),
                is_error,
                cost_usd: cost,
            };
            let kind = ActivityKind::Result {
                text,
                is_error,
                cost_usd: cost,
                input_tokens: u64_at(&["usage", "input_tokens"]),
                output_tokens: u64_at(&["usage", "output_tokens"]),
                turns: u64_at(&["num_turns"]),
                duration_ms: u64_at(&["duration_ms"]),
            };
            Line::Result(outcome, kind)
        }
        _ => Line::Ignored,
    }
}

#[async_trait]
impl Harness for ClaudeCli {
    fn login_secrets(&self) -> &'static [&'static str] {
        LOGIN_SECRETS
    }

    fn login_settings(&self) -> &'static [&'static str] {
        LOGIN_SETTINGS
    }

    fn mounts(&self) -> Vec<Mount> {
        vec![Mount {
            host: self.binary.clone(),
            container: CLAUDE_IN_SANDBOX.into(),
            read_only: true,
        }]
    }

    /// Anthropic's API, or the `ANTHROPIC_BASE_URL` the login sets instead.
    fn hosts(&self, auth: &HarnessAuthValue) -> Vec<String> {
        let base = match auth {
            HarnessAuthValue::Environment(login) => login
                .iter()
                .find(|(k, _)| k == "ANTHROPIC_BASE_URL")
                .and_then(|(_, v)| ofr_core::egress::url_host(v)),
            HarnessAuthValue::Secret(_) => None,
        };
        vec![base.unwrap_or_else(|| ANTHROPIC_API_HOST.to_string())]
    }

    async fn start(&self, s: HarnessSession) -> anyhow::Result<Box<dyn Session>> {
        let user = s.user.name.as_str();
        let sandbox = s.sandbox.as_ref();

        // The session's files. mcp.json holds credentials, so only the agent reads it.
        sandbox
            .write_file(
                &format!("{OFR_DIR}/worker.md"),
                s.spec.prompt.as_bytes(),
                0o644,
                Some(user),
            )
            .await?;
        let mcp = serde_json::to_vec_pretty(&mcp_config(&s.mcp_servers))?;
        sandbox
            .write_file(&format!("{OFR_DIR}/mcp.json"), &mcp, 0o600, Some(user))
            .await?;
        // Skills, worker skills winning on a name collision (§4), as the agent
        // user's own skills, so a checked-out repository is left untouched.
        // The agent makes the directory, so ~/.claude stays its own.
        if !s.spec.skills.is_empty() {
            let mkdir = ExecOptions {
                user: Some(user.into()),
                ..ExecOptions::default()
            };
            let skills_dir = format!("{}/.claude/skills", s.user.home);
            let out = sandbox
                .exec(&["mkdir".into(), "-p".into(), skills_dir.clone()], &mkdir)
                .await?;
            anyhow::ensure!(
                out.exit_code == 0,
                "could not create {skills_dir}: {}",
                out.output.trim()
            );
        }
        for skill in &s.spec.skills {
            let dest = format!("{}/.claude/skills/{}", s.user.home, skill.name);
            sandbox
                .copy_dir(&s.factory_root.join(&skill.path), &dest, Some(user))
                .await?;
        }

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
            s.resume,
        );
        let options = ExecOptions {
            user: Some(user.into()),
            workdir: Some(s.workdir.clone()),
            env,
        };
        let process = sandbox.spawn(&argv, &options).await.context("starting claude")?;
        Ok(Box::new(ClaudeSession {
            stdin: Some(process.stdin),
            output: process.output,
            exit: Some(process.exit),
            pending: Vec::new(),
            stderr: Vec::new(),
            emit: s.emit,
            raw: s.raw,
        }))
    }
}

/// One `claude -p` process. Its streaming JSON input takes one user message per
/// line and answers each with a turn that ends in a `result` line; the process
/// keeps running, waiting for the next message, until stdin closes.
struct ClaudeSession {
    stdin: Option<Pin<Box<dyn AsyncWrite + Send>>>,
    output: Pin<Box<dyn Stream<Item = ProcessOutput> + Send>>,
    exit: Option<Pin<Box<dyn Future<Output = Option<i64>> + Send>>>,
    pending: Vec<u8>,
    stderr: Vec<u8>,
    emit: Arc<dyn Fn(ActivityKind) + Send + Sync>,
    raw: Arc<dyn Fn(&str) + Send + Sync>,
}

impl ClaudeSession {
    /// Read output until a turn's result, or until the process ends.
    async fn read_turn(&mut self) -> Option<HarnessOutcome> {
        loop {
            while let Some(i) = self.pending.iter().position(|c| *c == b'\n') {
                let raw: Vec<u8> = self.pending.drain(..=i).collect();
                let text = String::from_utf8_lossy(&raw);
                let text = text.trim();
                if text.is_empty() {
                    continue;
                }
                (self.raw)(text);
                let Ok(v) = serde_json::from_str::<Value>(text) else {
                    tracing::debug!(line = %text, "claude printed a line that is not JSON");
                    continue;
                };
                match map_line(&v) {
                    Line::Activity(items) => items.into_iter().for_each(|k| (self.emit)(k)),
                    Line::Result(o, kind) => {
                        (self.emit)(kind);
                        return Some(o);
                    }
                    Line::Ignored => {}
                }
            }
            match self.output.next().await? {
                ProcessOutput::Stderr(b) => {
                    self.stderr.extend_from_slice(&b);
                    if self.stderr.len() > 16 * 1024 {
                        self.stderr.drain(..self.stderr.len() - 16 * 1024);
                    }
                }
                ProcessOutput::Stdout(b) => self.pending.extend_from_slice(&b),
            }
        }
    }
}

#[async_trait]
impl Session for ClaudeSession {
    async fn send(&mut self, message: &str) -> anyhow::Result<HarnessOutcome> {
        let mut line = user_message(message);
        line.push('\n');
        let stdin = self.stdin.as_mut().ok_or_else(|| anyhow!("the session is closed"))?;
        // A process that has exited fails the write; the read below says why.
        let written = async {
            stdin.write_all(line.as_bytes()).await?;
            stdin.flush().await
        }
        .await;
        if written.is_ok()
            && let Some(o) = self.read_turn().await
        {
            return Ok(o);
        }
        let code = match self.exit.take() {
            Some(exit) => exit.await,
            None => None,
        };
        let err = String::from_utf8_lossy(&self.stderr);
        let err = err.trim();
        Err(anyhow!(
            "claude exited{} before giving a result{}",
            code.map(|c| format!(" with {c}")).unwrap_or_default(),
            if err.is_empty() {
                String::new()
            } else {
                format!(": {}", clip(err.to_string(), 2000))
            }
        ))
    }

    async fn close(mut self: Box<Self>) {
        // Closing stdin lets claude exit; what it prints on the way out is still kept.
        if let Some(mut w) = self.stdin.take() {
            let _ = w.shutdown().await;
        }
        let drain = async {
            while let Some(chunk) = self.output.next().await {
                if let ProcessOutput::Stdout(b) = chunk {
                    for line in String::from_utf8_lossy(&b).lines() {
                        (self.raw)(line.trim());
                    }
                }
            }
            if let Some(exit) = self.exit.take() {
                exit.await;
            }
        };
        let _ = tokio::time::timeout(std::time::Duration::from_secs(30), drain).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_a_recorded_session() {
        let fixture = include_str!("../tests/fixtures/session.jsonl");
        let mut kinds = vec![];
        let mut result = None;
        for line in fixture.lines().filter(|l| !l.trim().is_empty()) {
            match map_line(&serde_json::from_str(line).unwrap()) {
                Line::Activity(k) => kinds.extend(k),
                Line::Result(o, k) => {
                    kinds.push(k);
                    result = Some(o);
                }
                Line::Ignored => {}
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
            Line::Result(HarnessOutcome { is_error: true, .. }, _)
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
        let argv = command("sid", "", Some("high"), false);
        assert!(!argv.contains(&"--model".to_string()));
        assert!(argv.windows(2).any(|w| w == ["--effort", "high"]));
        assert!(argv.windows(2).any(|w| w == ["--session-id", "sid"]));
        let resumed = command("sid", "", None, true);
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
}
