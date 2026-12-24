//! A stand-in for the agents other than claude, for conformance cases: each
//! speaks its own protocol, as the real one was recorded speaking it, and
//! follows each message as a script, described in the crate's documentation.
//!
//! The command line says which it is: `app-server` is codex, `--mode rpc` is
//! pi, `--output-format stream-json` is Gemini CLI, `acp` an ACP agent and
//! `uhp PORT` a UHP server. Each reads its settings, MCP servers among them,
//! from where the real one does, and keeps its sessions in its home directory.

use std::cell::RefCell;
use std::io::{BufRead, Read, Write};

use ofr_conformance::{Agent, arg, history, history_file, out, remember, turn};
use serde_json::{Value, json};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let has = |a: &str| args.iter().any(|x| x == a);
    let run = async {
        if has("app-server") {
            codex().await
        } else if has("rpc") {
            pi(&args).await
        } else if has("stream-json") {
            gemini(&args).await
        } else if has("acp") {
            acp().await
        } else if let Some(port) = arg(&args, "uhp") {
            uhp(port.parse().expect("a port")).await
        } else {
            panic!("stub-agent: unknown command line {args:?}")
        }
    };
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(run)
}

/// Each JSON value on stdin, one per line.
fn values() -> impl Iterator<Item = Value> {
    std::io::stdin()
        .lines()
        .map_while(Result::ok)
        .filter_map(|l| serde_json::from_str(&l).ok())
}

fn home_file(path: &str) -> Value {
    let path = std::path::Path::new(&std::env::var("HOME").unwrap()).join(path);
    let text = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("reading {}: {e}", path.display()));
    serde_json::from_str(&text).unwrap()
}

/// The `ofr` server as the script runner reads it.
fn ofr_server(url: &Value, authorization: &Value) -> Value {
    json!({"mcpServers": {"ofr": {"url": url, "headers": {"Authorization": authorization}}}})
}

/// `NAME=VALUE` lines an adapter sets, so a case can check them: the settings
/// are appended to the session's first reply.
fn show(agent: &dyn Agent, what: &str, value: &Value) {
    agent.say(&format!(
        "{what}: {}",
        value.as_str().map_or_else(|| value.to_string(), String::from)
    ));
}

// codex app-server

struct Codex(String);

impl Codex {
    fn item(&self, done: bool, item: Value) {
        let method = if done { "item/completed" } else { "item/started" };
        out(json!({"method": method, "params": {"threadId": self.0, "turnId": "t", "item": item}}));
    }
}

impl Agent for Codex {
    fn session(&self) -> String {
        self.0.clone()
    }

    fn say(&self, text: &str) {
        let item = |text| json!({"type": "agentMessage", "id": "m", "text": text});
        self.item(false, item(""));
        self.item(true, item(text));
    }

    fn call(&self, id: &str, name: &str, input: &Value) {
        self.item(
            false,
            json!({"type": "mcpToolCall", "id": id, "server": "ofr", "tool": name, "status": "inProgress",
                   "arguments": input, "result": null, "error": null}),
        );
    }

    fn result(&self, id: &str, name: &str, text: &str, is_error: bool) {
        let result = json!({"content": [{"type": "text", "text": text}]});
        let error = json!({"message": text});
        self.item(
            true,
            json!({"type": "mcpToolCall", "id": id, "server": "ofr", "tool": name,
                   "status": if is_error { "failed" } else { "completed" }, "arguments": {},
                   "result": if is_error { Value::Null } else { result },
                   "error": if is_error { error } else { Value::Null }}),
        );
    }
}

async fn codex() {
    let mut mcp = Value::Null;
    let mut agent = Codex(String::new());
    let mut login = Value::Null;
    let mut settings = Value::Null;
    let (mut n, mut turns) = (0, 0u64);
    for v in values() {
        let (id, p) = (v["id"].clone(), &v["params"]);
        let reply = |result: Value| out(json!({"id": id, "result": result}));
        match v["method"].as_str().unwrap_or_default() {
            "initialize" => reply(json!({"userAgent": "stub"})),
            "account/login/start" => {
                login = p["apiKey"].clone();
                reply(json!({"type": "apiKey"}));
            }
            method @ ("thread/start" | "thread/resume") => {
                let session = match p["threadId"].as_str() {
                    Some(t) if !history_file(t).exists() => {
                        out(
                            json!({"id": id, "error": {"code": -32600, "message": format!("no rollout found for {t}")}}),
                        );
                        continue;
                    }
                    Some(t) => t.to_string(),
                    None => format!("thread-{}", std::process::id()),
                };
                assert_eq!(method == "thread/resume", p["threadId"].is_string());
                agent = Codex(session);
                let ofr = &p["config"]["mcp_servers"]["ofr"];
                mcp = ofr_server(&ofr["url"], &ofr["http_headers"]["Authorization"]);
                settings = p.clone();
                let model = p.get("model").cloned().unwrap_or_else(|| json!("default"));
                reply(json!({"thread": {"id": agent.0}, "model": model}));
            }
            "turn/start" => {
                turns += 1;
                let prompt = p["input"][0]["text"].as_str().unwrap().to_string();
                remember(&agent.0, &prompt);
                reply(json!({"turn": {"id": "t", "status": "inProgress"}}));
                // Another thread's items, such as a subagent's, are not the run's.
                Codex("other-thread".into()).say("a subagent's own words");
                agent.item(
                    true,
                    json!({"type": "userMessage", "id": "u", "clientId": p["clientUserMessageId"], "content": []}),
                );
                if prompt.contains("settings") {
                    show(&agent, "instructions", &settings["developerInstructions"]);
                    show(&agent, "login chars", &json!(login.as_str().map(str::len)));
                    show(&agent, "effort", &p["effort"]);
                }
                let (_, failed) = turn(&agent, &mcp, &prompt, &mut n).await;
                out(
                    json!({"method": "thread/tokenUsage/updated", "params": {"threadId": agent.0, "turnId": "t",
                    "tokenUsage": {"total": {"inputTokens": 10 * turns, "outputTokens": turns},
                                   "last": {"inputTokens": 10, "outputTokens": 1}}}}),
                );
                let error = json!({"message": "the model call failed"});
                out(
                    json!({"method": "turn/completed", "params": {"threadId": agent.0, "turn": {"id": "t",
                    "status": if failed { "failed" } else { "completed" },
                    "error": if failed { error } else { Value::Null }, "durationMs": 1}}}),
                );
            }
            _ => {}
        }
    }
}

// pi --mode rpc

struct Pi(String);

impl Agent for Pi {
    fn session(&self) -> String {
        self.0.clone()
    }

    fn say(&self, text: &str) {
        out(
            json!({"type": "message_end", "message": {"role": "assistant", "stopReason": "stop",
            "content": [{"type": "text", "text": text}],
            "usage": {"input": 1, "output": 1, "cost": {"total": 0.25}}}}),
        );
    }

    fn call(&self, id: &str, name: &str, input: &Value) {
        out(
            json!({"type": "tool_execution_start", "toolCallId": id, "toolName": format!("mcp__ofr__{name}"),
                   "args": input}),
        );
    }

    fn result(&self, id: &str, name: &str, text: &str, is_error: bool) {
        out(
            json!({"type": "tool_execution_end", "toolCallId": id, "toolName": format!("mcp__ofr__{name}"),
                   "result": {"content": [{"type": "text", "text": text}]}, "isError": is_error}),
        );
    }
}

async fn pi(args: &[String]) {
    let agent = Pi(arg(args, "--session-id").unwrap());
    let ofr = &home_file(".pi/agent/mcp.json")["mcpServers"]["ofr"];
    let mcp = ofr_server(&ofr["url"], &ofr["headers"]["Authorization"]);
    let model = arg(args, "--model").unwrap_or("anthropic/default".into());
    let (provider, id) = model.split_once('/').unwrap();
    let mut n = 0;
    for v in values() {
        match v["type"].as_str().unwrap_or_default() {
            "get_state" => out(
                json!({"type": "response", "command": "get_state", "success": true, "data": {
                "model": {"id": id, "provider": provider}, "sessionId": agent.0}}),
            ),
            "get_session_stats" => {
                let cost = history(&agent.0).len() as f64 * 0.25;
                out(
                    json!({"type": "response", "command": "get_session_stats", "success": true, "data": {"cost": cost}}),
                );
            }
            "prompt" => {
                let prompt = v["message"].as_str().unwrap().to_string();
                remember(&agent.0, &prompt);
                out(
                    json!({"type": "response", "command": "prompt", "success": true, "data": {"disposition": "started"}}),
                );
                if prompt.contains("settings") {
                    let file = arg(args, "--append-system-prompt").unwrap();
                    show(&agent, "instructions", &json!(std::fs::read_to_string(file).unwrap()));
                    show(&agent, "effort", &json!(arg(args, "--thinking")));
                }
                let (_, failed) = turn(&agent, &mcp, &prompt, &mut n).await;
                if failed {
                    out(
                        json!({"type": "message_end", "message": {"role": "assistant", "content": [],
                        "stopReason": "error", "errorMessage": "the model call failed"}}),
                    );
                }
                out(json!({"type": "agent_settled", "aborted": false}));
            }
            _ => {}
        }
    }
}

// gemini --output-format stream-json

struct Gemini(String);

impl Agent for Gemini {
    fn session(&self) -> String {
        self.0.clone()
    }

    fn say(&self, text: &str) {
        // Text arrives in pieces; what follows it ends the message.
        let (a, b) = text.split_at(text.char_indices().nth(1).map_or(text.len(), |(i, _)| i));
        for piece in [a, b] {
            out(json!({"type": "message", "role": "assistant", "content": piece, "delta": true}));
        }
        // The real one says so with the tool call that follows, or the result.
        out(json!({"type": "message", "role": "assistant", "content": ""}));
    }

    fn call(&self, id: &str, name: &str, input: &Value) {
        out(json!({"type": "tool_use", "tool_name": format!("mcp_ofr_{name}"), "tool_id": id, "parameters": input}));
    }

    fn result(&self, id: &str, _: &str, text: &str, is_error: bool) {
        out(if is_error {
            json!({"type": "tool_result", "tool_id": id, "status": "error",
                   "error": {"type": "MCP_TOOL_ERROR", "message": text}})
        } else {
            json!({"type": "tool_result", "tool_id": id, "status": "success", "output": text})
        });
    }
}

async fn gemini(args: &[String]) {
    let resume = arg(args, "--resume");
    let agent = Gemini(resume.clone().or_else(|| arg(args, "--session-id")).unwrap());
    if resume.is_some() != history_file(&agent.0).exists() {
        eprintln!("Invalid session identifier {}", agent.0);
        std::process::exit(42);
    }
    let settings = home_file(".gemini/settings.json");
    let ofr = &settings["mcpServers"]["ofr"];
    let mcp = ofr_server(&ofr["httpUrl"], &ofr["headers"]["Authorization"]);
    let mut prompt = String::new();
    std::io::stdin().read_to_string(&mut prompt).unwrap();
    remember(&agent.0, &prompt);
    let model = arg(args, "--model").unwrap_or("auto".into());
    out(json!({"type": "init", "session_id": agent.0, "model": model}));
    out(json!({"type": "message", "role": "user", "content": prompt}));
    if prompt.contains("settings") {
        let file = format!("{}/.gemini/GEMINI.md", std::env::var("HOME").unwrap());
        show(&agent, "instructions", &json!(std::fs::read_to_string(file).unwrap()));
        let config = &settings["modelConfigs"]["customOverrides"][0]["modelConfig"]["generateContentConfig"];
        show(&agent, "effort", &config["thinkingConfig"]["thinkingLevel"]);
    }
    let (_, failed) = turn(&agent, &mcp, &prompt, &mut 0).await;
    let mut result = json!({"type": "result", "status": "success", "stats": {"input_tokens": 1, "output_tokens": 1}});
    if failed {
        result["status"] = json!("error");
        result["error"] = json!({"type": "ApiError", "message": "the model call failed"});
    }
    out(result);
    std::process::exit(if failed { 1 } else { 0 });
}

// An ACP agent

struct Acp(String);

impl Acp {
    fn update(&self, update: Value) {
        out(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": self.0, "update": update}}));
    }
}

impl Agent for Acp {
    fn session(&self) -> String {
        self.0.clone()
    }

    fn say(&self, text: &str) {
        static MESSAGES: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let id = MESSAGES.fetch_add(1, std::sync::atomic::Ordering::SeqCst).to_string();
        let (a, b) = text.split_at(text.char_indices().nth(1).map_or(text.len(), |(i, _)| i));
        for piece in [a, b] {
            self.update(json!({"sessionUpdate": "agent_message_chunk", "messageId": id,
                               "content": {"type": "text", "text": piece}}));
        }
    }

    fn call(&self, id: &str, name: &str, input: &Value) {
        self.update(
            json!({"sessionUpdate": "tool_call", "toolCallId": id, "title": format!("ofr: {name}"),
                           "name": name, "status": "pending", "rawInput": input}),
        );
    }

    fn result(&self, id: &str, _: &str, text: &str, is_error: bool) {
        self.update(json!({"sessionUpdate": "tool_call_update", "toolCallId": id,
            "status": if is_error { "failed" } else { "completed" },
            "content": [{"type": "content", "content": {"type": "text", "text": text}}]}));
    }
}

async fn acp() {
    let mut agent = Acp(String::new());
    let mut mcp = Value::Null;
    let mut model = json!("small");
    let mut n = 0;
    let options = |model: &Value| {
        json!([{"id": "m", "name": "Model", "category": "model", "type": "select", "currentValue": model,
                "options": [{"value": "small", "name": "Small"}, {"value": "large", "name": "Large"}]}])
    };
    let mut input = values();
    while let Some(v) = input.next() {
        let (id, p) = (v["id"].clone(), &v["params"]);
        let reply = |result: Value| out(json!({"jsonrpc": "2.0", "id": id, "result": result}));
        match v["method"].as_str().unwrap_or_default() {
            "initialize" => reply(json!({"protocolVersion": 1, "agentCapabilities": {
                "loadSession": true, "mcpCapabilities": {"http": true}}, "authMethods": []})),
            method @ ("session/new" | "session/load") => {
                agent = Acp(match p["sessionId"].as_str() {
                    Some(s) => s.to_string(),
                    None => format!("session-{}", std::process::id()),
                });
                let servers = p["mcpServers"].as_array().unwrap();
                let ofr = servers.iter().find(|s| s["name"] == "ofr").unwrap();
                let headers = ofr["headers"].as_array().unwrap();
                let token = headers.iter().find(|h| h["name"] == "Authorization").unwrap();
                mcp = ofr_server(&ofr["url"], &token["value"]);
                let mut result = json!({"configOptions": options(&model)});
                if method == "session/load" {
                    // Loading replays the conversation.
                    history(&agent.0)
                        .iter()
                        .for_each(|m| agent.say(&format!("replayed: {m}")));
                } else {
                    result["sessionId"] = json!(agent.0);
                }
                reply(result);
            }
            "session/set_config_option" => {
                model = p["value"].clone();
                reply(json!({"configOptions": options(&model)}));
            }
            "session/prompt" => {
                let blocks = p["prompt"].as_array().unwrap();
                let prompt = blocks.last().unwrap()["text"].as_str().unwrap().to_string();
                remember(&agent.0, &prompt);
                if prompt.contains("settings") {
                    show(&agent, "instructions", &blocks[0]["text"]);
                    show(&agent, "model", &model);
                    // Ask, as an agent does before a command, and wait for the answer.
                    out(
                        json!({"jsonrpc": "2.0", "id": "ask-1", "method": "session/request_permission", "params": {
                        "sessionId": agent.0, "toolCall": {"toolCallId": "x"}, "options": [
                            {"optionId": "no", "name": "No", "kind": "reject_once"},
                            {"optionId": "yes", "name": "Yes", "kind": "allow_once"}]}}),
                    );
                    let answer = input.next().unwrap();
                    show(&agent, "permission", &answer["result"]["outcome"]["optionId"]);
                }
                let (_, failed) = turn(&agent, &mcp, &prompt, &mut n).await;
                agent.update(json!({"sessionUpdate": "usage_update", "used": 1, "size": 100,
                                    "cost": {"amount": 0.5, "currency": "USD"}}));
                reply(json!({"stopReason": if failed { "refusal" } else { "end_turn" }}));
            }
            _ => {}
        }
    }
}

// A UHP server

/// One task: its output so far, and the connection its events go to.
struct Uhp {
    session: String,
    stream: RefCell<std::net::TcpStream>,
    output: RefCell<Vec<Value>>,
    sequence: RefCell<u64>,
}

impl Uhp {
    fn event(&self, mut event: Value) {
        event["sequence_number"] = json!(*self.sequence.borrow());
        *self.sequence.borrow_mut() += 1;
        let _ = write!(self.stream.borrow_mut(), "data: {event}\n\n");
    }

    fn item(&self, item: Value) {
        let index = self.output.borrow().len();
        for kind in ["response.output_item.added", "response.output_item.done"] {
            self.event(json!({"type": kind, "output_index": index, "item": item}));
        }
        self.output.borrow_mut().push(item);
    }
}

impl Agent for Uhp {
    fn session(&self) -> String {
        self.session.clone()
    }

    fn say(&self, text: &str) {
        self.item(
            json!({"id": "msg_1", "type": "message", "status": "completed", "role": "assistant",
                         "content": [{"type": "output_text", "text": text, "annotations": []}]}),
        );
    }

    fn call(&self, id: &str, name: &str, input: &Value) {
        self.item(
            json!({"id": "fc_1", "type": "function_call", "status": "completed", "call_id": id,
                         "name": format!("mcp__ofr__{name}"), "arguments": input.to_string()}),
        );
    }

    fn result(&self, id: &str, _: &str, text: &str, is_error: bool) {
        self.item(
            json!({"id": "fco_1", "type": "function_call_output", "call_id": id, "output": text,
                         "status": if is_error { "failed" } else { "completed" }}),
        );
    }
}

/// Answers UHP requests one at a time. Harnesses are kept in the agent's home
/// directory, so they outlive the process, as a real server's do.
async fn uhp(port: u16) {
    let key = std::env::var("STUB_UHP_KEY").unwrap();
    let listener = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
    let (mut n, mut tasks) = (0, 0u32);
    for stream in listener.incoming() {
        let mut stream = stream.unwrap();
        let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
        let mut head = vec![];
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 || line.trim().is_empty() {
                break;
            }
            head.push(line.trim().to_string());
        }
        let Some(request) = head.first().cloned() else { continue };
        let header = |name: &str| {
            head.iter()
                .filter_map(|l| l.split_once(": "))
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.to_string())
                .unwrap_or_default()
        };
        let mut body = vec![0; header("content-length").parse().unwrap_or(0)];
        reader.read_exact(&mut body).unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        // A server's log, which ofr keeps with the run's raw output.
        out(json!({"request": request, "body": body}));
        let mut answer = |status: &str, v: Value| {
            let v = v.to_string();
            let _ = write!(
                stream,
                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{v}",
                v.len()
            );
        };
        if request.starts_with("GET /v1/uhp ") {
            answer(
                "200 OK",
                json!({"object": "uhp.discovery", "protocol": "uhp", "versions": ["2026-10-19"],
                "default_version": "2026-10-19", "conformance_class": "full",
                "capabilities": {"streaming": true, "sessions": true, "harness_management": true}}),
            );
            continue;
        }
        if header("authorization") != format!("Bearer {key}") {
            answer(
                "401 Unauthorized",
                json!({"error": {"type": "authentication_error", "code": "invalid_credential",
                "message": "wrong key"}}),
            );
            continue;
        }
        if request.starts_with("POST /v1/harnesses ") {
            if body["base"] != "stub" {
                answer(
                    "422 Unprocessable Entity",
                    json!({"error": {"type": "invalid_request_error",
                    "code": "unsupported_base", "message": "this server runs only the base `stub`"}}),
                );
                continue;
            }
            remember("chrn_1.json", &body.to_string());
            answer(
                "201 Created",
                json!({"object": "harness", "id": "chrn_1", "name": body["name"], "base": "stub"}),
            );
            continue;
        }
        if request.starts_with("PUT /v1/harnesses/chrn_1 ") {
            remember("chrn_1.json", &body.to_string());
            answer(
                "200 OK",
                json!({"object": "harness", "id": "chrn_1", "name": body["name"], "base": "stub"}),
            );
            continue;
        }
        assert!(request.starts_with("POST /v1/responses "), "{request}");
        tasks += 1;
        let harness: Value = serde_json::from_str(history("chrn_1.json").last().unwrap()).unwrap();
        let servers = harness["mcp_servers"].as_array().unwrap();
        let ofr = servers.iter().find(|s| s["name"] == "ofr").unwrap();
        let mcp = ofr_server(&ofr["url"], &ofr["headers"]["Authorization"]);
        // Every task but a conversation's first must name the one before.
        let previous = body["previous_response_id"].as_str();
        assert_eq!(previous.is_some(), history_file("uhp").exists());
        let _ = write!(
            stream,
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n"
        );
        let agent = Uhp {
            session: "uhp".into(),
            stream: RefCell::new(stream),
            output: RefCell::default(),
            sequence: RefCell::default(),
        };
        let prompt = body["input"].as_str().unwrap().to_string();
        remember("uhp", &prompt);
        let id = format!("resp_{}_{tasks}", std::process::id());
        let response = |status: &str, output: &[Value]| {
            json!({"id": id, "object": "response", "created_at": 1, "status": status, "output": output,
                   "model": body.get("model").cloned().unwrap_or(json!("default")), "error": null,
                   "usage": {"input_tokens": 1, "output_tokens": 1}, "metadata": {"session_id": "s"}})
        };
        agent.event(json!({"type": "response.created", "response": response("in_progress", &[])}));
        if prompt.contains("settings") {
            show(&agent, "instructions", &harness["system_prompt"]);
            show(&agent, "skills", &harness["skills"]);
        }
        let (_, failed) = turn(&agent, &mcp, &prompt, &mut n).await;
        let status = if failed { "failed" } else { "completed" };
        let mut last = response(status, &agent.output.borrow());
        if failed {
            last["error"] =
                json!({"type": "harness_error", "code": "provider_error", "message": "the model call failed"});
        }
        agent.event(json!({"type": format!("response.{status}"), "response": last}));
    }
}
