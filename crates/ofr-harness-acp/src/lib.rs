//! ofr-harness-acp: any agent that speaks the Agent Client Protocol (ACP),
//! version 1 (<https://agentclientprotocol.com>).
//!
//! ACP is the interface editors drive coding agents with: JSON-RPC over the
//! agent's stdin and stdout. An agent is named in ofrd.toml, `[acp.<type>]`,
//! and factories use it as `harness: {type: <type>}`. One run is one agent
//! process and one ACP session.
//!
//! An agent ofr supports by name has its own adapter: that one can use what the
//! agent offers beyond ACP.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{anyhow, bail, ensure};
use async_trait::async_trait;
use ofr_core::{ExecOptions, Harness, HarnessAuthValue, HarnessOutcome, HarnessSession, Mount, Session};
use ofr_harness_kit::configured::Configured;
use ofr_harness_kit::process::Command;
use ofr_harness_kit::rpc::{Handler, METHOD_NOT_FOUND, Rpc};
use ofr_harness_kit::{AGENTS_SKILLS, TOOL_OUTPUT, Transport, clip, files, pairs, transport};
use ofr_ofs::ResolvedHarness;
use ofr_types::ActivityKind;
use serde_json::{Map, Value, json};

/// The protocol version this adapter speaks.
const VERSION: u64 = 1;

/// The name of ofr's control server among a run's MCP servers.
const CONTROL_SERVER: &str = "ofr";

/// An ACP agent, as ofrd.toml describes it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AcpAgent {
    pub agent: Configured,
    /// The ACP authentication method to call, for an agent that needs one.
    pub auth_method: Option<String>,
}

/// Runs an ACP agent.
#[derive(Debug, Clone)]
pub struct Acp {
    config: AcpAgent,
}

impl Acp {
    pub fn new(config: AcpAgent) -> Self {
        Self { config }
    }
}

/// The run's MCP servers in ACP's shape, and those the agent cannot use.
pub fn mcp_servers(servers: &Map<String, Value>, capabilities: &Value) -> (Vec<Value>, Vec<String>) {
    let can = |k: &str| capabilities.get(k).and_then(Value::as_bool).unwrap_or(false);
    let list = |v: Option<&Value>| -> Vec<Value> {
        pairs(v)
            .into_iter()
            .map(|(name, value)| json!({"name": name, "value": value}))
            .collect()
    };
    let (mut out, mut skipped) = (vec![], vec![]);
    for (name, server) in servers {
        match transport(server) {
            // Every agent supports stdio.
            Transport::Stdio => out.push(json!({
                "name": name,
                "command": server.get("command").cloned().unwrap_or_default(),
                "args": server.get("args").cloned().unwrap_or_else(|| json!([])),
                "env": list(server.get("env")),
            })),
            remote if can(remote.name()) => out.push(json!({
                "type": remote.name(),
                "name": name,
                "url": server["url"],
                "headers": list(server.get("headers")),
            })),
            _ => skipped.push(name.clone()),
        }
    }
    (out, skipped)
}

/// The session setting in `category`, such as `model`: its id, and the values
/// it can have, which may be in groups.
fn setting(session: &Value, category: &str) -> Option<(String, Vec<String>)> {
    let options = session.get("configOptions")?.as_array()?;
    let option = options
        .iter()
        .find(|o| o.get("category").and_then(Value::as_str) == Some(category))?;
    let mut values = vec![];
    for choice in option.get("options").and_then(Value::as_array).into_iter().flatten() {
        let group = choice.get("options").and_then(Value::as_array);
        for one in group.map_or(std::slice::from_ref(choice), Vec::as_slice) {
            values.extend(one.get("value").and_then(Value::as_str).map(String::from));
        }
    }
    Some((option.get("id")?.as_str()?.to_string(), values))
}

#[async_trait]
impl Harness for Acp {
    fn login_secrets(&self, _: &ResolvedHarness) -> Vec<String> {
        self.config.agent.login_secrets.clone()
    }

    fn mounts(&self) -> Vec<Mount> {
        self.config.agent.mounts()
    }

    fn hosts(&self, _: &ResolvedHarness, _: &HarnessAuthValue) -> Vec<String> {
        self.config.agent.hosts.clone()
    }

    async fn start(&self, s: HarnessSession) -> anyhow::Result<Box<dyn Session>> {
        let agent = &self.config.agent;
        let kind = agent.kind.as_str();
        files::install_skills(&s, AGENTS_SKILLS).await?;
        let env = agent.env(&s)?;

        let shared = Arc::new(Mutex::new(Turn::default()));
        let events = Events {
            turn: shared.clone(),
            emit: s.emit.clone(),
        };
        let command = Command {
            name: "the ACP agent",
            argv: &agent.command,
            options: ExecOptions {
                user: Some(s.user.name.clone()),
                workdir: Some(s.workdir.clone()),
                env,
            },
            raw: s.raw.clone(),
        };
        let mut rpc = Rpc::spawn(s.sandbox.as_ref(), command, events).await?;
        let hello = rpc
            .call(
                "initialize",
                json!({
                    "protocolVersion": VERSION,
                    // The agent works in the sandbox itself, so it needs neither
                    // ofr's file system nor its terminals.
                    "clientCapabilities": {"fs": {"readTextFile": false, "writeTextFile": false}, "terminal": false},
                    "clientInfo": {"name": "ofr", "title": "Open Factory Runtime", "version": env!("CARGO_PKG_VERSION")},
                }),
            )
            .await?;
        let theirs = hello.get("protocolVersion").and_then(Value::as_u64);
        ensure!(
            theirs == Some(VERSION),
            "the agent `{kind}` speaks ACP version {}; ofr speaks version {VERSION}",
            theirs.map_or("unknown".into(), |v| v.to_string())
        );
        if let Some(method) = &self.config.auth_method {
            rpc.call("authenticate", json!({"methodId": method})).await?;
        }
        let none = Value::Null;
        let can = hello.get("agentCapabilities").unwrap_or(&none);
        let has = |name: &str| {
            can.pointer(&format!("/sessionCapabilities/{name}"))
                .is_some_and(|v| !v.is_null())
        };

        let (servers, skipped) = mcp_servers(&s.mcp_servers, can.get("mcpCapabilities").unwrap_or(&none));
        for name in skipped {
            (s.emit)(ActivityKind::Notice {
                message: if name == CONTROL_SERVER {
                    format!(
                        "the agent `{kind}` does not support MCP servers over HTTP, so this worker has none of ofr's \
                         tools, such as spawn_worker and finish_stage"
                    )
                } else {
                    format!("the MCP server `{name}` is left out: the agent `{kind}` does not support its transport")
                },
            });
        }
        let mut params = json!({"cwd": s.workdir, "mcpServers": servers});
        // Without this the prompt goes in front of the first message: ACP has
        // no other place for it.
        let prompt = s.spec.prompt.trim();
        let system = has("systemPrompt");
        if system && !prompt.is_empty() {
            params["systemPrompt"] = json!({"mode": "append", "content": [{"type": "text", "text": prompt}]});
        }

        let (session, id) = if s.resume {
            let id = files::remembered_session(&s).await?;
            params["sessionId"] = json!(id);
            let session = if has("resume") {
                rpc.call("session/resume", params).await?
            } else if can.get("loadSession").and_then(Value::as_bool) == Some(true) {
                // Loading replays the whole conversation, which activity has already.
                shared.lock().unwrap().muted = true;
                let loaded = rpc.call("session/load", params).await?;
                let mut turn = shared.lock().unwrap();
                *turn = Turn {
                    cost: turn.cost,
                    ..Turn::default()
                };
                loaded
            } else {
                bail!(
                    "the agent `{kind}` cannot continue an earlier session (ACP's `session/resume` or `session/load`)"
                );
            };
            (session, id)
        } else {
            let session = rpc.call("session/new", params).await?;
            let id = session
                .get("sessionId")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow!("the agent `{kind}` gave its session no id"))?
                .to_string();
            files::remember_session(s.sandbox.as_ref(), &s.user.name, &id).await?;
            (session, id)
        };

        let harness = &s.spec.harness;
        let level = harness.reasoning_level.as_deref().unwrap_or_default();
        // Setting the model can change which levels it has, so the settings are
        // read again from each answer.
        let mut settings = session;
        for (field, category, value) in [
            ("model", "model", harness.model.as_str()),
            ("reasoningLevel", "thought_level", level),
        ] {
            // An empty one defers to the agent's own default (schema).
            if value.is_empty() {
                continue;
            }
            let (option, choices) = setting(&settings, category).ok_or_else(|| {
                anyhow!(
                    "the agent `{kind}` does not let ofr choose its {field} over ACP; leave the harness's `{field}` \
                     empty and set it in ofrd.toml, under `[acp.{kind}]`"
                )
            })?;
            ensure!(
                choices.is_empty() || choices.iter().any(|c| c == value),
                "the agent `{kind}` has no {field} `{value}`; it has: {}",
                choices.join(", ")
            );
            settings = rpc
                .call(
                    "session/set_config_option",
                    json!({"sessionId": id, "configId": option, "value": value}),
                )
                .await
                .map_err(|e| anyhow!("the agent `{kind}` refused {field} `{value}`: {e:#}"))?;
        }
        (s.emit)(ActivityKind::HarnessStarted {
            harness: kind.into(),
            model: Some(harness.model.clone()).filter(|m| !m.is_empty()),
            session: Some(id.clone()),
        });
        Ok(Box::new(AcpSession {
            rpc,
            id,
            preface: (!system && !s.resume && !prompt.is_empty()).then(|| prompt.to_string()),
            turn: shared,
            emit: s.emit,
        }))
    }
}

struct AcpSession {
    rpc: Rpc,
    id: String,
    /// The worker's prompt, until the first message carries it.
    preface: Option<String>,
    turn: Arc<Mutex<Turn>>,
    emit: Arc<dyn Fn(ActivityKind) + Send + Sync>,
}

#[async_trait]
impl Session for AcpSession {
    async fn send(&mut self, message: &str) -> anyhow::Result<HarnessOutcome> {
        let mut prompt = vec![];
        if let Some(preface) = self.preface.take() {
            prompt.push(json!({"type": "text", "text": format!("<instructions>\n{preface}\n</instructions>\n\n")}));
        }
        prompt.push(json!({"type": "text", "text": message}));
        let began = std::time::Instant::now();
        let ended = self
            .rpc
            .call("session/prompt", json!({"sessionId": self.id, "prompt": prompt}))
            .await?;
        let (text, cost) = {
            let mut turn = self.turn.lock().unwrap();
            turn.finish_message(&self.emit);
            (turn.last.take(), turn.cost)
        };
        let (is_error, result) = match ended.get("stopReason").and_then(Value::as_str) {
            Some("end_turn") => (false, text),
            reason => {
                let reason = reason.unwrap_or("unknown");
                let why = format!("the agent stopped before finishing: {reason}");
                (true, Some(text.map_or(why.clone(), |t| format!("{t}\n\n[{why}]"))))
            }
        };
        (self.emit)(ActivityKind::Result {
            text: result.clone(),
            is_error,
            cost_usd: cost,
            input_tokens: ended.pointer("/usage/inputTokens").and_then(Value::as_u64),
            output_tokens: ended.pointer("/usage/outputTokens").and_then(Value::as_u64),
            turns: None,
            duration_ms: Some(began.elapsed().as_millis() as u64),
            unprompted: false,
        });
        Ok(HarnessOutcome {
            result,
            is_error,
            cost_usd: cost,
            over_budget: false,
        })
    }

    async fn close(self: Box<Self>) {
        // ACP does not say that an agent exits when its stdin closes, and some
        // do not. No turn is in progress, so there is nothing to wait for.
        self.rpc.close(Duration::from_secs(3)).await;
    }
}

/// What the agent says about the turn in progress.
#[derive(Default)]
struct Turn {
    /// The message being written, which arrives in pieces.
    writing: String,
    message_id: Option<String>,
    /// The last whole message, which is the turn's result.
    last: Option<String>,
    /// Tool calls that have not ended, by id, with the output shown so far.
    calls: BTreeMap<String, String>,
    /// The session's cost so far, for an agent that reports it in dollars.
    cost: Option<f64>,
    /// Whether what the agent says is a replay.
    muted: bool,
}

impl Turn {
    fn finish_message(&mut self, emit: &Arc<dyn Fn(ActivityKind) + Send + Sync>) {
        let text = std::mem::take(&mut self.writing);
        self.message_id = None;
        if !text.trim().is_empty() && !self.muted {
            self.last = Some(text.clone());
            emit(ActivityKind::Message { text, agent: None });
        }
    }
}

/// Maps the agent's updates onto activity, and answers what it asks.
struct Events {
    turn: Arc<Mutex<Turn>>,
    emit: Arc<dyn Fn(ActivityKind) + Send + Sync>,
}

/// The text a tool call shows: its content, or its raw output.
fn output(update: &Value) -> Option<String> {
    let shown: Vec<String> = update
        .get("content")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|c| match c.get("type").and_then(Value::as_str) {
            Some("content") => c.pointer("/content/text").and_then(Value::as_str).map(String::from),
            Some("diff") => c.get("path").and_then(Value::as_str).map(|p| format!("changed {p}")),
            _ => None,
        })
        .collect();
    if !shown.is_empty() {
        return Some(shown.join("\n"));
    }
    match update.get("rawOutput")? {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        other => Some(other.to_string()),
    }
}

impl Events {
    fn update(&mut self, u: &Value) {
        let mut turn = self.turn.lock().unwrap();
        let at = |key: &str| u.get(key).and_then(Value::as_str);
        match at("sessionUpdate") {
            Some("agent_message_chunk") => {
                let id = at("messageId").map(String::from);
                if id.is_some() && id != turn.message_id {
                    turn.finish_message(&self.emit);
                }
                turn.message_id = id;
                turn.writing
                    .push_str(u.pointer("/content/text").and_then(Value::as_str).unwrap_or_default());
            }
            Some(kind @ ("tool_call" | "tool_call_update")) => {
                turn.finish_message(&self.emit);
                if turn.muted {
                    return;
                }
                let id = at("toolCallId").unwrap_or_default().to_string();
                if kind == "tool_call" {
                    turn.calls.insert(id.clone(), String::new());
                    (self.emit)(ActivityKind::ToolCall {
                        id: id.clone(),
                        name: at("name").or(at("title")).unwrap_or("tool").into(),
                        input: match u.get("rawInput") {
                            None | Some(Value::Null) => json!({"title": at("title")}),
                            Some(input) => input.clone(),
                        },
                        agent: None,
                    });
                }
                let Some(shown) = turn.calls.get_mut(&id) else { return };
                if let Some(o) = output(u) {
                    *shown = o;
                }
                let status = at("status");
                if matches!(status, Some("completed" | "failed")) {
                    let shown = turn.calls.remove(&id).unwrap_or_default();
                    (self.emit)(ActivityKind::ToolResult {
                        id,
                        output: clip(&shown, TOOL_OUTPUT),
                        is_error: status == Some("failed"),
                        agent: None,
                    });
                }
            }
            Some("usage_update") if u.pointer("/cost/currency").and_then(Value::as_str) == Some("USD") => {
                turn.cost = u.pointer("/cost/amount").and_then(Value::as_f64);
            }
            // Thoughts, plans and settings are not reported.
            _ => {}
        }
    }
}

impl Handler for Events {
    fn notification(&mut self, method: &str, params: &Value) {
        if method == "session/update" {
            self.update(&params["update"]);
        }
    }

    fn request(&mut self, method: &str, params: &Value) -> Result<Value, (i64, String)> {
        if method != "session/request_permission" {
            return Err((METHOD_NOT_FOUND, format!("ofr does not support {method}")));
        }
        // The sandbox is the boundary, so ofr allows what the agent asks for
        // (ofr's choice).
        let options = params.get("options").and_then(Value::as_array);
        let pick = |kind: &str| {
            options?
                .iter()
                .find(|o| o.get("kind").and_then(Value::as_str) == Some(kind))?
                .get("optionId")
        };
        Ok(match pick("allow_always").or_else(|| pick("allow_once")) {
            Some(id) => json!({"outcome": {"outcome": "selected", "optionId": id}}),
            None => json!({"outcome": {"outcome": "cancelled"}}),
        })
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
    fn an_agent_gets_the_mcp_servers_it_supports() {
        let (out, skipped) = mcp_servers(&servers(), &json!({"http": true}));
        assert_eq!(skipped, ["sse"]);
        let named = |n: &str| out.iter().find(|s| s["name"] == n).unwrap();
        assert_eq!(
            named("http")["headers"],
            json!([{"name": "Authorization", "value": "Bearer x"}])
        );
        assert_eq!(named("local")["env"], json!([{"name": "A", "value": "b"}]));
        assert!(named("local").get("type").is_none());
        let (out, skipped) = mcp_servers(&servers(), &Value::Null);
        assert_eq!((out.len(), skipped.len()), (1, 2));
    }

    #[test]
    fn settings_are_found_by_category_with_grouped_values() {
        let session = json!({"configOptions": [
            {"id": "x", "category": "mode", "options": []},
            {"id": "llm", "category": "model", "options": [
                {"value": "a"}, {"group": "g", "options": [{"value": "b"}, {"value": "c"}]}]}]});
        let expected = ("llm".to_string(), ["a", "b", "c"].map(String::from).to_vec());
        assert_eq!(setting(&session, "model"), Some(expected));
        assert_eq!(setting(&session, "thought_level"), None);
    }
}
