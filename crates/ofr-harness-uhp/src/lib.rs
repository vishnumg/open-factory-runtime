//! ofr-harness-uhp: any agent behind a server that speaks the Unified Harness
//! Protocol (UHP), version 2026-10-19 (<https://unifiedharnessprotocol.org>).
//!
//! UHP is an HTTP interface to a server that runs agents. The server is named
//! in ofrd.toml, `[uhp.<type>]`, and factories use it as
//! `harness: {type: <type>}`. ofr is UHP's client.
//!
//! ofr starts the server inside the run's own sandbox, so the agent has the
//! run's repositories, secrets and network policy, and nothing else. A UHP
//! server elsewhere would run agents where none of those apply, so ofr does not
//! use one. Each message ofr sends is one UHP task, which continues the last.

mod http;

use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail, ensure};
use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ofr_core::{ExecOptions, Harness, HarnessAuthValue, HarnessOutcome, HarnessSession, Mount, Session};
use ofr_harness_kit::configured::Configured;
use ofr_harness_kit::process::{Command, JsonProcess, Lines};
use ofr_harness_kit::{AGENTS_SKILLS, TOOL_OUTPUT, Transport, clip, files, text_of, transport};
use ofr_ofs::ResolvedHarness;
use ofr_types::ActivityKind;
use serde_json::{Map, Value, json};

use http::Client;
pub use http::VERSION;

/// How long the server has to start answering.
const START: Duration = Duration::from_secs(60);

/// Where the server's process id is, to stop it: unlike an agent on stdio, a
/// server does not exit when its stdin closes.
const PID_FILE: &str = "/tmp/ofr-uhp.pid";

/// A UHP server, as ofrd.toml describes it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UhpServer {
    pub agent: Configured,
    /// The port it listens on, on the sandbox's loopback.
    pub port: u16,
    /// The UHP `base` ofr configures a harness on, for a server that manages
    /// harnesses. Without it ofr uses the one harness the server has.
    pub base: Option<String>,
    /// The variable the server reads its API key from: ofr makes one up for
    /// each run. Without it the server is called with no key.
    pub token_env: Option<String>,
}

/// Runs an agent behind a UHP server.
#[derive(Debug, Clone)]
pub struct Uhp {
    server: UhpServer,
}

impl Uhp {
    pub fn new(server: UhpServer) -> Self {
        Self { server }
    }
}

/// The run's MCP servers in UHP's shape, and those left out: UHP carries none
/// that run as a command.
pub fn mcp_servers(servers: &Map<String, Value>) -> (Vec<Value>, Vec<String>) {
    let (mut out, mut skipped) = (vec![], vec![]);
    for (name, server) in servers {
        match transport(server) {
            Transport::Stdio => skipped.push(name.clone()),
            remote => out.push(json!({
                "name": name,
                "url": server["url"],
                "transport": remote.name(),
                "headers": server.get("headers").cloned().unwrap_or_else(|| json!({})),
                "enabled": true,
            })),
        }
    }
    (out, skipped)
}

/// The server's own output is only kept raw.
struct Log;

impl Lines for Log {
    fn line(&mut self, _: Value) {}
}

#[async_trait]
impl Harness for Uhp {
    fn login_secrets(&self, _: &ResolvedHarness) -> Vec<String> {
        self.server.agent.login_secrets.clone()
    }

    fn mounts(&self) -> Vec<Mount> {
        self.server.agent.mounts()
    }

    fn hosts(&self, _: &ResolvedHarness, _: &HarnessAuthValue) -> Vec<String> {
        self.server.agent.hosts.clone()
    }

    async fn start(&self, s: HarnessSession) -> anyhow::Result<Box<dyn Session>> {
        let server = &self.server;
        let kind = server.agent.kind.as_str();
        let mut env = server.agent.env(&s)?;
        let token = server
            .token_env
            .as_ref()
            .map(|_| format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple()));
        if let (Some(name), Some(token)) = (&server.token_env, &token) {
            env.push((name.clone(), token.clone()));
        }

        // A server an earlier ofrd started in this sandbox still has the port.
        stop_server(&s).await?;
        let start = format!("echo $$ > {PID_FILE}; exec \"$@\"");
        let mut argv = ["sh", "-c", &start, "uhp"].map(String::from).to_vec();
        argv.extend(server.agent.command.iter().cloned());
        let command = Command {
            name: "the UHP server",
            argv: &argv,
            options: ExecOptions {
                user: Some(s.user.name.clone()),
                workdir: Some(s.workdir.clone()),
                env,
            },
            raw: s.raw.clone(),
        };
        let mut process = JsonProcess::spawn(s.sandbox.as_ref(), command, |_| Log).await?;
        let client = Client {
            sandbox: s.sandbox.clone(),
            user: s.user.name.clone(),
            port: server.port,
            token,
        };
        let discovery = ready(&client, &mut process).await?;
        ensure!(
            discovery.get("protocol").and_then(Value::as_str) == Some("uhp"),
            "what answers on port {} is not a UHP server",
            server.port
        );
        let versions = discovery.get("versions").and_then(Value::as_array);
        if !versions.is_some_and(|v| v.iter().any(|v| v == VERSION)) {
            bail!(
                "the UHP server of `{kind}` does not speak version {VERSION}; it speaks {}",
                versions.map_or("none".into(), |v| text_list(v))
            );
        }

        let saved = if s.resume {
            let saved = files::remembered_session(&s).await?;
            serde_json::from_str(&saved).context("the run's earlier session cannot be read")?
        } else {
            Value::Null
        };
        let harness = saved.get("harness").and_then(Value::as_str);
        let harness = open_harness(server, &client, &discovery, &s, harness).await?;
        (s.emit)(ActivityKind::HarnessStarted {
            harness: kind.into(),
            model: Some(s.spec.harness.model.clone()).filter(|m| !m.is_empty()),
            session: None,
        });
        Ok(Box::new(UhpSession {
            client,
            process,
            harness,
            previous: saved.get("response").and_then(Value::as_str).map(String::from),
            // Only a harness ofr configured has the worker's prompt already.
            instructions: server.base.is_none().then(|| s.spec.prompt.clone()),
            model: s.spec.harness.model.clone(),
            s,
        }))
    }
}

fn text_list(values: &[Value]) -> String {
    values.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", ")
}

/// The server's harness for this run: one configured with the worker's prompt,
/// MCP servers and skills when the server lets ofr, or the one it has. A
/// resumed run keeps its harness, `current`, brought up to date: ofr's own MCP
/// server has a new address after ofrd restarts.
async fn open_harness(
    server: &UhpServer,
    client: &Client,
    discovery: &Value,
    s: &HarnessSession,
    current: Option<&str>,
) -> anyhow::Result<String> {
    let kind = server.agent.kind.as_str();
    let notice = |message: String| (s.emit)(ActivityKind::Notice { message });
    if s.spec.harness.reasoning_level.as_deref().is_some_and(|l| !l.is_empty()) {
        notice("`reasoningLevel` is ignored: UHP has no such setting".to_string());
    }
    let Some(base) = &server.base else {
        files::install_skills(s, AGENTS_SKILLS).await?;
        notice(format!(
            "`[uhp.{kind}]` names no base, so this worker has only the tools its UHP server was set up with: none of \
             the run's MCP servers, and none of ofr's tools, such as spawn_worker and finish_stage"
        ));
        if let Some(id) = current {
            return Ok(id.to_string());
        }
        let listed = client.get("/v1/harnesses").await?;
        let ids: Vec<&str> = listed
            .get("harnesses")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|h| h.get("id")?.as_str())
            .collect();
        return match ids.as_slice() {
            [only] => Ok(only.to_string()),
            _ => bail!(
                "the UHP server of `{kind}` has {} harnesses; set base in ofrd.toml, under `[uhp.{kind}]`, for ofr \
                 to configure its own",
                ids.len()
            ),
        };
    };
    ensure!(
        discovery
            .pointer("/capabilities/harness_management")
            .and_then(Value::as_bool)
            == Some(true),
        "the UHP server of `{kind}` does not let its clients configure harnesses (UHP's `harness_management`); remove \
         base from `[uhp.{kind}]` to use the harness it has"
    );
    let (servers, skipped) = mcp_servers(&s.mcp_servers);
    for name in skipped {
        notice(format!(
            "the MCP server `{name}` is left out: UHP carries only servers with a URL"
        ));
    }
    let mut skills = vec![];
    for skill in &s.spec.skills {
        let root = s.factory_root.join(&skill.path);
        skills.push(json!({"name": skill.name, "enabled": true, "files": skill_files(&root)?}));
    }
    let mut body = json!({
        "name": format!("ofr {}", s.run),
        "base": base,
        "system_prompt": s.spec.prompt,
        "mcp_servers": servers,
        "skills": skills,
        // Questions for a person go through ofr.
        "ask_user": false,
    });
    if !s.spec.harness.model.is_empty() {
        body["default_model"] = json!(s.spec.harness.model);
    }
    if let Some(id) = current {
        client.put(&format!("/v1/harnesses/{id}"), &body).await?;
        return Ok(id.to_string());
    }
    let made = client.post("/v1/harnesses", &body).await?;
    made.get("id")
        .and_then(Value::as_str)
        .map(String::from)
        .ok_or_else(|| anyhow!("the UHP server gave the harness no id"))
}

/// A skill's files, as UHP carries them.
fn skill_files(root: &std::path::Path) -> anyhow::Result<Vec<Value>> {
    let mut out = vec![];
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).with_context(|| format!("reading {}", dir.display()))? {
            let path = entry?.path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            let content = std::fs::read(&path).with_context(|| format!("reading {}", path.display()))?;
            let name = path
                .strip_prefix(root)
                .expect("inside the skill")
                .to_string_lossy()
                .into_owned();
            out.push((name, content));
        }
    }
    out.sort();
    let file = |(name, content): (String, Vec<u8>)| match String::from_utf8(content) {
        Ok(text) => json!({"path": name, "content": text}),
        Err(binary) => json!({"path": name, "content_b64": STANDARD.encode(binary.as_bytes())}),
    };
    Ok(out.into_iter().map(file).collect())
}

/// Stop the server whose id is in the pid file, if there is one.
async fn stop_server(s: &HarnessSession) -> anyhow::Result<()> {
    let script = format!(
        "[ -f {PID_FILE} ] || exit 0; p=$(cat {PID_FILE}); rm -f {PID_FILE}; kill $p 2>/dev/null || exit 0; \
         for i in 1 2 3 4 5 6 7 8 9 10; do kill -0 $p 2>/dev/null || exit 0; sleep 0.5; done; kill -9 $p 2>/dev/null; true"
    );
    let options = ExecOptions {
        user: Some(s.user.name.clone()),
        ..ExecOptions::default()
    };
    s.sandbox.exec(&["sh".into(), "-c".into(), script], &options).await?;
    Ok(())
}

/// Wait until the server answers, and return what it says about itself.
async fn ready(client: &Client, process: &mut JsonProcess) -> anyhow::Result<Value> {
    let began = Instant::now();
    loop {
        let answer = tokio::time::timeout(START, client.get("/v1/uhp"));
        match answer.await.unwrap_or_else(|_| Err(anyhow!("no answer"))) {
            Ok(v) => return Ok(v),
            Err(_) if process.finished() => return Err(process.exited("answering").await),
            Err(e) if began.elapsed() >= START => {
                let said = process.stderr();
                return Err(e.context(format!(
                    "the UHP server did not answer within {}s{}{said}",
                    START.as_secs(),
                    if said.is_empty() { "" } else { ": " }
                )));
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(300)).await,
        }
    }
}

struct UhpSession {
    client: Client,
    process: JsonProcess,
    /// The server's id for the run's harness.
    harness: String,
    /// The last task, which the next one continues.
    previous: Option<String>,
    /// The worker's prompt, when the harness does not have it.
    instructions: Option<String>,
    model: String,
    s: HarnessSession,
}

#[async_trait]
impl Session for UhpSession {
    async fn send(&mut self, message: &str) -> anyhow::Result<HarnessOutcome> {
        let mut body = json!({
            "input": message,
            "stream": true,
            "metadata": {"harness_id": self.harness},
        });
        if !self.model.is_empty() {
            body["model"] = json!(self.model);
        }
        if let Some(id) = &self.previous {
            body["previous_response_id"] = json!(id);
        }
        if let Some(i) = self.instructions.as_ref().filter(|i| !i.trim().is_empty()) {
            body["instructions"] = json!(i);
        }
        let began = Instant::now();
        let mut id = None;
        let mut last = None;
        let (emit, raw) = (self.s.emit.clone(), self.s.raw.clone());
        self.client
            .stream("/v1/responses", &body, |event| {
                raw(&event.to_string());
                if let Some(response) = event.get("response") {
                    id = response
                        .get("id")
                        .and_then(Value::as_str)
                        .map(String::from)
                        .or(id.take());
                    last = Some(response.clone());
                }
                activity(&event).into_iter().for_each(|k| emit(k));
            })
            .await?;
        // A dropped stream leaves the task running (UHP, Streaming §5).
        let mut response = last.unwrap_or(Value::Null);
        while !terminal(&response) {
            if self.process.finished() {
                return Err(self.process.exited("giving a result").await);
            }
            let Some(id) = &id else {
                bail!("the UHP server ended its answer before accepting the message");
            };
            tokio::time::sleep(Duration::from_secs(2)).await;
            response = self.client.get(&format!("/v1/responses/{id}")).await?;
        }
        if let Some(id) = id {
            let saved = json!({"harness": self.harness, "response": id}).to_string();
            files::remember_session(self.s.sandbox.as_ref(), &self.s.user.name, &saved).await?;
            self.previous = Some(id);
        }
        if response.pointer("/metadata/model_fallback").and_then(Value::as_bool) == Some(true) {
            (self.s.emit)(ActivityKind::Notice {
                message: format!(
                    "the UHP server used the model {} instead of {}",
                    response.get("model").and_then(Value::as_str).unwrap_or("?"),
                    self.model
                ),
            });
        }
        let outcome = outcome(&response);
        let tokens = |k: &str| response.pointer(&format!("/usage/{k}")).and_then(Value::as_u64);
        (self.s.emit)(ActivityKind::Result {
            text: outcome.result.clone(),
            is_error: outcome.is_error,
            cost_usd: None,
            input_tokens: tokens("input_tokens"),
            output_tokens: tokens("output_tokens"),
            turns: None,
            duration_ms: Some(began.elapsed().as_millis() as u64),
            unprompted: false,
        });
        Ok(outcome)
    }

    async fn close(self: Box<Self>) {
        let _ = stop_server(&self.s).await;
        self.process.close(Duration::from_secs(3)).await;
    }
}

fn terminal(response: &Value) -> bool {
    matches!(
        response.get("status").and_then(Value::as_str),
        Some("completed" | "failed" | "incomplete" | "cancelled")
    )
}

/// The activity in one event: finished items, and errors the agent survived.
fn activity(event: &Value) -> Option<ActivityKind> {
    let str_at = |v: &Value, k: &str| v.get(k).and_then(Value::as_str).unwrap_or_default().to_string();
    match event.get("type").and_then(Value::as_str)? {
        "error" => Some(ActivityKind::Notice {
            message: str_at(event, "message"),
        }),
        "response.output_item.done" => {
            let item = event.get("item")?;
            match item.get("type").and_then(Value::as_str)? {
                "message" => {
                    let text = text_of(item.get("content")?);
                    (!text.trim().is_empty()).then_some(ActivityKind::Message { text, agent: None })
                }
                "function_call" => {
                    let arguments = str_at(item, "arguments");
                    Some(ActivityKind::ToolCall {
                        id: str_at(item, "call_id"),
                        name: str_at(item, "name"),
                        input: serde_json::from_str(&arguments).unwrap_or(Value::String(arguments)),
                        agent: None,
                    })
                }
                "function_call_output" => Some(ActivityKind::ToolResult {
                    id: str_at(item, "call_id"),
                    output: clip(&text_of(item.get("output").unwrap_or(&Value::Null)), TOOL_OUTPUT),
                    is_error: matches!(
                        item.get("status").and_then(Value::as_str),
                        Some("failed" | "incomplete")
                    ),
                    agent: None,
                }),
                _ => None,
            }
        }
        _ => None,
    }
}

/// How a finished task ended. Its result is its last message.
fn outcome(response: &Value) -> HarnessOutcome {
    let items = response.get("output").and_then(Value::as_array);
    let last = |kind: &str, field: &str| {
        items?
            .iter()
            .rev()
            .find(|i| i.get("type").and_then(Value::as_str) == Some(kind))
            .map(|i| text_of(i.get(field).unwrap_or(&Value::Null)))
            .filter(|t| !t.trim().is_empty())
    };
    let text = last("message", "content");
    let reason = response.pointer("/incomplete_details/reason").and_then(Value::as_str);
    let (is_error, result) = match response.get("status").and_then(Value::as_str) {
        Some("completed") => (false, text),
        // The agent's question is its result: a person's reply is the next message.
        Some("incomplete") if reason == Some("input_required") => (false, last("input_request", "prompt").or(text)),
        Some("incomplete") => {
            let why = format!("the agent stopped before finishing: {}", reason.unwrap_or("unknown"));
            (true, Some(text.map_or(why.clone(), |t| format!("{t}\n\n[{why}]"))))
        }
        status => {
            let error = response.pointer("/error/message").and_then(Value::as_str);
            let status = status.unwrap_or("unknown");
            (
                true,
                Some(error.map_or(format!("the task ended {status}"), String::from)),
            )
        }
    };
    HarnessOutcome {
        result,
        is_error,
        cost_usd: None,
        over_budget: false,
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
    fn a_harness_gets_the_mcp_servers_with_a_url() {
        let (out, skipped) = mcp_servers(&servers());
        assert_eq!(skipped, ["local"]);
        let of = |n: &str| out.iter().find(|s| s["name"] == n).unwrap()["transport"].clone();
        assert_eq!((of("http"), of("sse")), (json!("http"), json!("sse")));
    }

    #[test]
    fn a_question_is_a_result_and_a_cut_off_task_is_an_error() {
        let message = json!({"type": "message", "content": [{"type": "output_text", "text": "so far"}]});
        let asked = json!({"status": "incomplete", "incomplete_details": {"reason": "input_required"},
            "output": [message, {"type": "input_request", "prompt": "Which one?"}]});
        let o = outcome(&asked);
        assert_eq!((o.is_error, o.result.as_deref()), (false, Some("Which one?")));
        let cut = json!({"status": "incomplete", "incomplete_details": {"reason": "max_output_tokens"},
            "output": [message]});
        let o = outcome(&cut);
        assert!(o.is_error);
        assert!(o.result.unwrap().contains("max_output_tokens"));
        let failed = json!({"status": "failed", "error": {"message": "no credit"}, "output": []});
        let o = outcome(&failed);
        assert_eq!((o.is_error, o.result.as_deref()), (true, Some("no credit")));
    }
}
