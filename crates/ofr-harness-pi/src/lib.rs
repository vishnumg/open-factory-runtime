//! ofr-harness-pi: the `pi` harness, the pi coding agent.
//!
//! One run is one `pi --mode rpc` process in the run's sandbox, which takes
//! commands and prints events as JSON lines. Its session is kept in the agent's
//! home directory under the run's id.
//!
//! pi works with many model providers, so the harness's `model` names one:
//! `anthropic/claude-opus-5-6`. The provider decides which login the run needs.
//!
//! ofrd mounts the host's pi and Node.js read-only into the sandbox.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::anyhow;
use async_trait::async_trait;
use ofr_core::{ExecOptions, Harness, HarnessAuthValue, HarnessOutcome, HarnessSession, Mount, Session};
use ofr_harness_kit::host::{self, Program};
use ofr_harness_kit::process::{CLOSE_GRACE, Command, JsonProcess, Lines, Writer};
use ofr_harness_kit::{AGENTS_SKILLS, OFR_DIR, TOOL_OUTPUT, Transport, clip, files, text_of, transport};
use ofr_ofs::ResolvedHarness;
use ofr_types::ActivityKind;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;

/// The `harness.type` this adapter serves.
pub const HARNESS_TYPE: &str = "pi";

/// A model provider pi reaches with one API key.
struct Provider {
    name: &'static str,
    key: &'static str,
    host: &'static str,
}

const fn provider(name: &'static str, key: &'static str, host: &'static str) -> Provider {
    Provider { name, key, host }
}

/// pi's names for providers, and the variables it reads their keys from. The
/// first three are offered when the model names no provider.
const PROVIDERS: &[Provider] = &[
    provider("anthropic", "ANTHROPIC_API_KEY", "api.anthropic.com"),
    provider("openai", "OPENAI_API_KEY", "api.openai.com"),
    provider("google", "GEMINI_API_KEY", "generativelanguage.googleapis.com"),
    provider("cerebras", "CEREBRAS_API_KEY", "api.cerebras.ai"),
    provider("deepseek", "DEEPSEEK_API_KEY", "api.deepseek.com"),
    provider("fireworks", "FIREWORKS_API_KEY", "api.fireworks.ai"),
    provider("groq", "GROQ_API_KEY", "api.groq.com"),
    provider("minimax", "MINIMAX_API_KEY", "api.minimax.io"),
    provider("mistral", "MISTRAL_API_KEY", "api.mistral.ai"),
    provider("moonshotai", "MOONSHOT_API_KEY", "api.moonshot.ai"),
    provider("openrouter", "OPENROUTER_API_KEY", "openrouter.ai"),
    provider("together", "TOGETHER_API_KEY", "api.together.ai"),
    provider("xai", "XAI_API_KEY", "api.x.ai"),
    provider("zai", "ZAI_API_KEY", "api.z.ai"),
];

/// The provider a model names: the part before its first `/`.
fn named(model: &str) -> Option<&'static Provider> {
    let (name, _) = model.split_once('/')?;
    PROVIDERS.iter().find(|p| p.name == name)
}

/// The providers a run may use: the one its model names, or the common ones.
fn providers(model: &str) -> Vec<&'static Provider> {
    match named(model) {
        Some(p) => vec![p],
        None => PROVIDERS.iter().take(3).collect(),
    }
}

/// Runs `pi --mode rpc`.
#[derive(Debug, Clone)]
pub struct Pi {
    program: Program,
}

impl Pi {
    /// Use the pi at `path`, or the one on PATH, with Node.js at `node` or on PATH.
    pub fn find(path: Option<&Path>, node: Option<&Path>) -> anyhow::Result<Self> {
        Ok(Self {
            program: host::agent("pi", path, "pi_path", node)?,
        })
    }

    /// The host program that is mounted.
    pub fn path(&self) -> &Path {
        &self.program.path
    }
}

/// pi's MCP settings, and the servers left out: pi has no SSE transport.
pub fn mcp_config(servers: &Map<String, Value>) -> (Value, Vec<String>) {
    let mut out = Map::new();
    let mut skipped = vec![];
    for (name, server) in servers {
        if transport(server) == Transport::Sse {
            skipped.push(name.clone());
            continue;
        }
        let mut entry = server.as_object().cloned().unwrap_or_default();
        // spawn_worker waits for a whole child run. In seconds.
        entry.insert("timeout".into(), json!(86_400));
        // The agent sees each tool, rather than one that searches for them.
        entry.insert("exposure".into(), json!("direct"));
        out.insert(name.clone(), Value::Object(entry));
    }
    (json!({ "mcpServers": out }), skipped)
}

#[async_trait]
impl Harness for Pi {
    fn login_secrets(&self, harness: &ResolvedHarness) -> Vec<String> {
        providers(&harness.model).iter().map(|p| p.key.to_string()).collect()
    }

    fn mounts(&self) -> Vec<Mount> {
        self.program.mounts.clone()
    }

    fn hosts(&self, harness: &ResolvedHarness, auth: &HarnessAuthValue) -> Vec<String> {
        let has = |p: &&Provider| match auth {
            HarnessAuthValue::Secret(_) => true,
            HarnessAuthValue::Environment(vars) => vars.iter().any(|(k, _)| k == p.key),
        };
        let used = providers(&harness.model).into_iter().filter(has);
        used.map(|p| p.host.to_string()).collect()
    }

    async fn start(&self, s: HarnessSession) -> anyhow::Result<Box<dyn Session>> {
        let harness = &s.spec.harness;
        let mut env = vec![
            ("HOME".to_string(), s.user.home.clone()),
            // No update checks: a run reaches only its model provider.
            ("PI_OFFLINE".to_string(), "1".to_string()),
        ];
        match &s.auth {
            HarnessAuthValue::Secret(v) => {
                let p = named(&harness.model).ok_or_else(|| {
                    anyhow!(
                        "the harness's `auth` names a secret, but its model `{}` does not say which provider the \
                         secret is for; write it as provider/model, with one of: {}",
                        harness.model,
                        PROVIDERS.iter().map(|p| p.name).collect::<Vec<_>>().join(", ")
                    )
                })?;
                env.push((p.key.into(), v.clone()));
            }
            HarnessAuthValue::Environment(vars) if vars.is_empty() => (s.emit)(ActivityKind::Notice {
                message: format!(
                    "no pi login for this factory: set {} where ofrd reads secrets (its environment), or give \
                     the harness `auth` a secret",
                    self.login_secrets(harness).join(" or ")
                ),
            }),
            HarnessAuthValue::Environment(vars) => env.extend(vars.iter().cloned()),
        }

        files::install_skills(&s, AGENTS_SKILLS).await?;
        let prompt = format!("{OFR_DIR}/worker.md");
        files::write_prompt(&s, &prompt).await?;
        let (mcp, skipped) = mcp_config(&s.mcp_servers);
        for name in skipped {
            (s.emit)(ActivityKind::Notice {
                message: format!("the MCP server `{name}` is left out: pi does not support SSE servers"),
            });
        }
        let dir = format!("{}/.pi/agent", s.user.home);
        files::make_dir(&s, &dir).await?;
        files::write_private(&s, &format!("{dir}/mcp.json"), &serde_json::to_vec_pretty(&mcp)?).await?;

        let id = s.run.to_string();
        let mut argv = self.program.argv.clone();
        // `--approve` trusts the workspace's own pi settings: the sandbox is
        // the boundary (ofr's choice). The session id continues an earlier
        // session when there is one.
        argv.extend(
            [
                "--mode",
                "rpc",
                "--approve",
                "--session-id",
                &id,
                "--append-system-prompt",
                &prompt,
            ]
            .map(String::from),
        );
        // An empty model defers to pi's own default (schema).
        if !harness.model.is_empty() {
            argv.extend(["--model".into(), harness.model.clone()]);
        }
        if let Some(level) = harness.reasoning_level.as_ref().filter(|l| !l.is_empty()) {
            argv.extend(["--thinking".into(), level.clone()]);
        }
        let (tx, turns) = mpsc::unbounded_channel();
        let asked = Arc::new(AtomicUsize::new(0));
        let (theirs, emit, unprompted) = (asked.clone(), s.emit.clone(), s.unprompted.clone());
        let command = Command {
            name: "pi",
            argv: &argv,
            options: ExecOptions {
                user: Some(s.user.name.clone()),
                workdir: Some(s.workdir.clone()),
                env,
            },
            raw: s.raw.clone(),
        };
        let process = JsonProcess::spawn(s.sandbox.as_ref(), command, |writer| Events {
            writer,
            asked: theirs,
            turns: tx,
            emit,
            unprompted,
            turn: Turn::default(),
            cost: 0.0,
        })
        .await?;
        process.writer().send(&json!({"type": "get_state"}));
        // A continued session has a cost already.
        process.writer().send(&json!({"type": "get_session_stats"}));
        Ok(Box::new(PiSession { process, asked, turns }))
    }
}

struct PiSession {
    process: JsonProcess,
    /// Messages ofr sent whose turn has not ended.
    asked: Arc<AtomicUsize>,
    turns: mpsc::UnboundedReceiver<HarnessOutcome>,
}

#[async_trait]
impl Session for PiSession {
    async fn send(&mut self, message: &str) -> anyhow::Result<HarnessOutcome> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        // A turn pi took by itself may still be going; the message then follows it.
        let prompt = json!({"type": "prompt", "message": message, "streamingBehavior": "followUp"});
        self.process.writer().send(&prompt);
        match self.turns.recv().await {
            Some(outcome) => Ok(outcome),
            None => Err(self.process.exited("giving a result").await),
        }
    }

    async fn close(self: Box<Self>) {
        self.process.close(CLOSE_GRACE).await;
    }
}

/// What pi says about the turn in progress.
#[derive(Default)]
struct Turn {
    text: Option<String>,
    error: Option<String>,
    input_tokens: u64,
    output_tokens: u64,
    /// Model calls.
    calls: u64,
}

/// Maps pi's events onto activity.
struct Events {
    writer: Writer,
    asked: Arc<AtomicUsize>,
    turns: mpsc::UnboundedSender<HarnessOutcome>,
    emit: Arc<dyn Fn(ActivityKind) + Send + Sync>,
    unprompted: Arc<dyn Fn(HarnessOutcome) + Send + Sync>,
    turn: Turn,
    /// The session's cost so far.
    cost: f64,
}

impl Events {
    fn message(&mut self, m: &Value) {
        if m.get("role").and_then(Value::as_str) != Some("assistant") {
            return;
        }
        let text = text_of(m.get("content").unwrap_or(&Value::Null));
        if !text.trim().is_empty() {
            self.turn.text = Some(text.clone());
            (self.emit)(ActivityKind::Message { text, agent: None });
        }
        // An error pi retried is followed by another message.
        self.turn.error = match m.get("stopReason").and_then(Value::as_str) {
            Some("error" | "aborted") => Some(
                m.get("errorMessage")
                    .and_then(Value::as_str)
                    .unwrap_or("the model call failed")
                    .to_string(),
            ),
            _ => None,
        };
        let tokens = |k: &str| {
            m.pointer(&format!("/usage/{k}"))
                .and_then(Value::as_u64)
                .unwrap_or_default()
        };
        self.turn.calls += 1;
        self.turn.input_tokens += tokens("input");
        self.turn.output_tokens += tokens("output");
        self.cost += m.pointer("/usage/cost/total").and_then(Value::as_f64).unwrap_or(0.0);
    }

    fn settled(&mut self) {
        let turn = std::mem::take(&mut self.turn);
        let is_error = turn.error.is_some();
        let outcome = HarnessOutcome {
            result: turn.error.or(turn.text),
            is_error,
            cost_usd: Some(self.cost),
            over_budget: false,
        };
        let answers = self.asked.load(Ordering::SeqCst) > 0;
        (self.emit)(ActivityKind::Result {
            text: outcome.result.clone(),
            is_error,
            cost_usd: outcome.cost_usd,
            input_tokens: Some(turn.input_tokens),
            output_tokens: Some(turn.output_tokens),
            turns: Some(turn.calls),
            duration_ms: None,
            unprompted: !answers,
        });
        if answers {
            self.asked.store(0, Ordering::SeqCst);
            let _ = self.turns.send(outcome);
        } else {
            (self.unprompted)(outcome);
        }
    }

    fn response(&mut self, v: &Value) {
        let failed = v.get("success").and_then(Value::as_bool) == Some(false);
        match v.get("command").and_then(Value::as_str) {
            Some("get_state") if !failed => {
                let at = |path: &str| v.pointer(path).and_then(Value::as_str);
                (self.emit)(ActivityKind::HarnessStarted {
                    harness: HARNESS_TYPE.into(),
                    model: at("/data/model/id").map(|id| match at("/data/model/provider") {
                        Some(p) => format!("{p}/{id}"),
                        None => id.to_string(),
                    }),
                    session: at("/data/sessionId").map(String::from),
                });
            }
            Some("get_session_stats") => {
                self.cost = v.pointer("/data/cost").and_then(Value::as_f64).unwrap_or(0.0);
            }
            // A refused prompt starts no turn, and neither does one an
            // extension of the workspace handled.
            Some("prompt") if failed => {
                let error = v
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("pi refused the message");
                self.turn.error = Some(error.to_string());
                self.settled();
            }
            Some("prompt") if v.pointer("/data/disposition").and_then(Value::as_str) == Some("handled") => {
                self.settled();
            }
            _ => {}
        }
    }
}

impl Lines for Events {
    fn line(&mut self, v: Value) {
        let at = |key: &str| v.get(key).and_then(Value::as_str).unwrap_or_default().to_string();
        match at("type").as_str() {
            "response" => self.response(&v),
            "message_end" => self.message(&v["message"]),
            "tool_execution_start" => (self.emit)(ActivityKind::ToolCall {
                id: at("toolCallId"),
                name: at("toolName"),
                input: v.get("args").cloned().unwrap_or(Value::Null),
                agent: None,
            }),
            "tool_execution_end" => (self.emit)(ActivityKind::ToolResult {
                id: at("toolCallId"),
                output: clip(
                    &text_of(v.pointer("/result/content").unwrap_or(&Value::Null)),
                    TOOL_OUTPUT,
                ),
                is_error: v.get("isError").and_then(Value::as_bool).unwrap_or(false),
                agent: None,
            }),
            "agent_settled" => self.settled(),
            "extension_ui_request" => match at("method").as_str() {
                "notify" if at("notifyType") != "info" => (self.emit)(ActivityKind::Notice { message: at("message") }),
                // No person is there to answer an extension's question.
                "select" | "confirm" | "input" | "editor" => self
                    .writer
                    .send(&json!({"type": "extension_ui_response", "id": at("id"), "cancelled": true})),
                _ => {}
            },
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
    fn the_model_names_the_provider() {
        let pi = Pi {
            program: Program {
                path: "pi".into(),
                argv: vec![],
                mounts: vec![],
            },
        };
        let groq = harness("groq/some/model", None);
        assert_eq!(pi.login_secrets(&groq), ["GROQ_API_KEY"]);
        assert_eq!(pi.hosts(&groq, &HarnessAuthValue::Secret("k".into())), ["api.groq.com"]);
        // Without a provider, the common ones: a run reaches those it has keys for.
        let bare = harness("some-model", None);
        assert_eq!(
            pi.login_secrets(&bare),
            ["ANTHROPIC_API_KEY", "OPENAI_API_KEY", "GEMINI_API_KEY"]
        );
        let vars = vec![("OPENAI_API_KEY".to_string(), "k".to_string())];
        assert_eq!(
            pi.hosts(&bare, &HarnessAuthValue::Environment(vars)),
            ["api.openai.com"]
        );
    }

    #[test]
    fn mcp_config_leaves_out_sse() {
        let (config, skipped) = mcp_config(&servers());
        assert_eq!(skipped, ["sse"]);
        assert_eq!(config["mcpServers"]["http"]["exposure"], "direct");
        assert_eq!(config["mcpServers"]["local"]["command"], "tool");
    }
}
