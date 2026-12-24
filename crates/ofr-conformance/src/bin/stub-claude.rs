//! A stand-in for `claude -p` in streaming JSON mode, for conformance cases.
//!
//! It is mounted into sandboxes exactly where the real binary goes. Like claude
//! in streaming input mode, it reads user messages one per line until stdin
//! closes, and answers each with a turn that ends in a result. It follows each
//! message as a script, one instruction per line; lines that are not
//! instructions, such as the text ofr wraps around a stage's prompt, are skipped:
//!
//! - `say: TEXT`: the agent writes TEXT.
//! - `env: NAME`: the agent writes `NAME=<value>` or `NAME is unset`.
//! - `env-shape: NAME`: the agent writes `NAME has N chars, ends XYZ`, which
//!   tells values apart without showing them, so redaction leaves it alone.
//! - `file: PATH`: the agent writes the file's contents.
//! - `whoami`: the agent writes its user name.
//! - `fetch: URL`: the agent GETs an `http://` URL, through `HTTP_PROXY` when
//!   it is set, and writes `fetch URL: STATUS` (or `: error ...`) and, on 403,
//!   the response body's first line.
//! - `connect: HOST:PORT`: the agent opens a TCP connection directly, ignoring
//!   any proxy, and writes `connect HOST:PORT: ok` or `: failed`.
//! - `spawn: WORKER: PROMPT`: the agent calls `spawn_worker` on the `ofr` MCP server.
//! - `sleep: SECONDS`: the agent waits.
//! - `fail`: the turn ends with an error result.
//! - `exit: CODE`: the process exits at once, with no result.
//! - `once: INSTRUCTION`: the agent follows INSTRUCTION the first time this
//!   sandbox sees it, and skips it after, as when a turn is tried again.
//! - `cost: USD`: the agent spends that much. The total goes with every result,
//!   and with the session when it is resumed, as claude's does. Once this
//!   process has spent its `--max-budget-usd`, the turn ends with claude's
//!   error for that, and so does every later turn.
//! - `budget`: the agent writes `budget USD`, from `--max-budget-usd`.
//! - `finish: TO | OUTPUTS | INPUTS`: the agent calls `finish_stage`; empty parts are left out.
//! - `gate: NAME | NOTE`: the agent calls `open_gate`.
//! - `end: SUMMARY`: the agent calls `end_task`.
//! - `deliver: PATH-OR-URL | TITLE`: the agent calls `deliver`.
//! - `shell: COMMAND`: the agent runs COMMAND, writing nothing.
//! - `score: LABEL | REASONING`: the agent, as a scorer's judge, calls `submit_score`.
//! - `visit`: the agent writes `visit N`, counting the messages that asked so in
//!   this process, which shows a session was continued.
//! - `history`: the agent writes `history N`, counting every message of this
//!   session, across processes, as `claude --resume` keeps a conversation.
//! - `background: SECONDS | DESCRIPTION | REPORT | SCRIPT`: the agent starts a
//!   background subagent, which writes `working on DESCRIPTION` and finishes
//!   SECONDS later; the agent then takes a turn by itself, as claude does
//!   when a background task ends, writing REPORT and then following SCRIPT,
//!   when there is one.
//!
//! - `mutter: SECONDS`: the agent starts a background subagent that writes
//!   `still going N` twice a second for SECONDS.
//!
//! With `--replay-user-messages`, it prints each message back as it takes it.
//!
//! Like claude, it keeps each session's messages in its home directory, and
//! `--resume ID` continues session ID; resuming a session it never saw fails.
//!
//! In `say`, `spawn` and `finish` text, `;` stands for a line break and `~` for
//! a `;`, so one instruction can carry a script for the next stage, and that
//! script one for the stage after.

use std::io::{BufRead, Write};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::Request;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};

fn out(v: Value) {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{v}").unwrap();
    stdout.flush().unwrap();
}

fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .cloned()
}

/// What this process and its session have spent.
static SPENT: std::sync::Mutex<(f64, f64)> = std::sync::Mutex::new((0.0, 0.0));

fn budget() -> Option<f64> {
    let args: Vec<String> = std::env::args().collect();
    arg(&args, "--max-budget-usd").and_then(|b| b.parse().ok())
}

fn over_budget() -> bool {
    budget().is_some_and(|b| SPENT.lock().unwrap().0 >= b)
}

fn say(session: &str, text: &str) {
    out(json!({"type": "assistant", "session_id": session,
               "message": {"role": "assistant", "content": [{"type": "text", "text": text}]}}));
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let resume = arg(&args, "--resume");
    let session = resume
        .clone()
        .or_else(|| arg(&args, "--session-id"))
        .unwrap_or_default();
    let history = std::path::PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| "/tmp".into()))
        .join(".stub-claude")
        .join(&session);
    if resume.is_some() && !history.exists() {
        eprintln!("No conversation found with session ID: {session}");
        std::process::exit(1);
    }
    let _ = std::fs::create_dir_all(history.parent().unwrap());
    let costs = history.with_extension("cost");
    let before = std::fs::read_to_string(&costs).ok().and_then(|c| c.parse().ok());
    SPENT.lock().unwrap().1 = before.unwrap_or(0.0);
    let model = arg(&args, "--model").unwrap_or_else(|| "default".into());
    let mcp: Value = arg(&args, "--mcp-config")
        .and_then(|p| std::fs::read_to_string(p).ok())
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or(Value::Null);

    let servers: Vec<Value> = mcp
        .get("mcpServers")
        .and_then(Value::as_object)
        .map(|m| m.keys().map(|k| json!({"name": k, "status": "connected"})).collect())
        .unwrap_or_default();
    out(
        json!({"type": "system", "subtype": "init", "session_id": session, "model": model,
               "mcp_servers": servers, "cwd": std::env::current_dir().unwrap_or_default()}),
    );

    let replay = args.iter().any(|a| a == "--replay-user-messages");
    let stdin = std::io::stdin();
    let mut n = 0;
    let mut turns = 0;
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        let prompt = message
            .pointer("/message/content")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        if replay {
            let mut echo = message.clone();
            echo["session_id"] = json!(session);
            echo["parent_tool_use_id"] = Value::Null;
            echo["isReplay"] = json!(true);
            out(echo);
        }
        turns += 1;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&history)
            .unwrap();
        writeln!(file, "{}", prompt.lines().next().unwrap_or_default()).unwrap();
        drop(file);
        let (last, is_error) = match over_budget() {
            true => (String::new(), true),
            false => turn(&session, &mcp, &prompt, &mut n).await,
        };
        let total = SPENT.lock().unwrap().1;
        std::fs::write(&costs, total.to_string()).unwrap();
        if over_budget() {
            out(
                json!({"type": "result", "subtype": "error_max_budget_usd", "is_error": true,
                       "errors": ["Reached maximum budget"], "session_id": session, "num_turns": turns,
                       "duration_ms": 1, "total_cost_usd": total}),
            );
            continue;
        }
        out(
            json!({"type": "result", "subtype": "success", "is_error": is_error, "result": last,
                   "session_id": session, "num_turns": turns, "duration_ms": 1, "total_cost_usd": total,
                   "usage": {"input_tokens": 1, "output_tokens": 1}}),
        );
    }
}

/// Follow one message's script; returns the last text and whether the turn failed.
fn unescape(s: &str) -> String {
    s.replace(';', "\n").replace('~', ";")
}

async fn turn(session: &str, mcp: &Value, prompt: &str, n: &mut u32) -> (String, bool) {
    static VISITS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let mut last = String::new();
    let mut is_error = false;
    for line in prompt.lines() {
        let line = line.trim();
        let (verb, rest) = line
            .split_once(':')
            .map(|(a, b)| (a.trim(), b.trim()))
            .unwrap_or((line, ""));
        match verb {
            "say" => {
                last = unescape(rest);
                say(session, &last);
            }
            "env-shape" => {
                last = match std::env::var(rest) {
                    Ok(v) => {
                        let tail: String = v.chars().rev().take(3).collect::<Vec<_>>().into_iter().rev().collect();
                        format!("{rest} has {} chars, ends {tail}", v.chars().count())
                    }
                    Err(_) => format!("{rest} is unset"),
                };
                say(session, &last);
            }
            "env" => {
                last = match std::env::var(rest) {
                    Ok(v) => format!("{rest}={v}"),
                    Err(_) => format!("{rest} is unset"),
                };
                say(session, &last);
            }
            "file" => {
                last = std::fs::read_to_string(rest).unwrap_or_else(|e| format!("cannot read {rest}: {e}"));
                say(session, &last);
            }
            "pwd" => {
                last = std::env::current_dir()
                    .map(|d| d.display().to_string())
                    .unwrap_or_default();
                say(session, &last);
            }
            "whoami" => {
                let out = std::process::Command::new("id").arg("-un").output();
                last = out
                    .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
                    .unwrap_or_default();
                say(session, &last);
            }
            "fetch" => {
                last = fetch(rest);
                say(session, &last);
            }
            "connect" => {
                let ok = std::net::ToSocketAddrs::to_socket_addrs(rest)
                    .ok()
                    .and_then(|mut a| a.next())
                    .is_some_and(|a| {
                        std::net::TcpStream::connect_timeout(&a, std::time::Duration::from_secs(3)).is_ok()
                    });
                last = format!("connect {rest}: {}", if ok { "ok" } else { "failed" });
                say(session, &last);
            }
            "sleep" => tokio::time::sleep(std::time::Duration::from_secs(rest.parse().unwrap_or(1))).await,
            "cost" => {
                let usd: f64 = rest.parse().unwrap();
                {
                    let mut spent = SPENT.lock().unwrap();
                    spent.0 += usd;
                    spent.1 += usd;
                }
                if over_budget() {
                    return (last, true);
                }
            }
            "budget" => {
                last = budget().map_or("no budget".into(), |b| format!("budget {b:.2}"));
                say(session, &last);
            }
            "fail" => is_error = true,
            "once" => {
                let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
                let name: String = rest
                    .chars()
                    .map(|c| if c.is_alphanumeric() { c } else { '-' })
                    .collect();
                let mark = std::path::Path::new(&home).join(format!(".stub-once-{name}"));
                if !mark.exists() {
                    std::fs::write(&mark, "").unwrap();
                    let failed;
                    (last, failed) = Box::pin(turn(session, mcp, rest, n)).await;
                    is_error |= failed;
                    if over_budget() {
                        return (last, true);
                    }
                }
            }
            "background" => {
                let mut parts = rest.splitn(4, '|').map(str::trim);
                let secs: u64 = parts.next().and_then(|p| p.parse().ok()).unwrap_or(1);
                let what = parts.next().unwrap_or("a job").to_string();
                let report = unescape(parts.next().unwrap_or("done"));
                let script = unescape(parts.next().unwrap_or_default());
                *n += 1;
                let (task, tool) = (format!("agent{n}"), format!("toolu_bg{n}"));
                out(
                    json!({"type": "assistant", "session_id": session, "message": {"role": "assistant",
                           "content": [{"type": "tool_use", "id": tool, "name": "Agent",
                                        "input": {"description": what, "run_in_background": true}}]}}),
                );
                out(
                    json!({"type": "system", "subtype": "task_started", "task_id": task, "tool_use_id": tool,
                           "description": what, "task_type": "local_agent", "session_id": session}),
                );
                out(
                    json!({"type": "user", "session_id": session, "message": {"role": "user",
                           "content": [{"type": "tool_result", "tool_use_id": tool, "content": "Async agent launched"}]}}),
                );
                let session = session.to_string();
                let (mcp, mut calls) = (mcp.clone(), *n * 1000);
                std::thread::spawn(move || {
                    out(
                        json!({"type": "assistant", "parent_tool_use_id": tool, "session_id": session,
                               "message": {"role": "assistant", "content": [{"type": "text", "text": format!("working on {what}")}]}}),
                    );
                    std::thread::sleep(std::time::Duration::from_secs(secs));
                    out(
                        json!({"type": "system", "subtype": "task_notification", "task_id": task, "tool_use_id": tool,
                               "status": "completed", "summary": report, "session_id": session}),
                    );
                    say(&session, &report);
                    if !script.is_empty() {
                        // The main thread's runtime is blocked reading stdin.
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap();
                        let own: std::pin::Pin<Box<dyn Future<Output = (String, bool)>>> =
                            Box::pin(turn(&session, &mcp, &script, &mut calls));
                        rt.block_on(own);
                    }
                    out(
                        json!({"type": "result", "subtype": "success", "is_error": false, "result": report,
                               "session_id": session, "num_turns": 1, "duration_ms": 1,
                               "total_cost_usd": SPENT.lock().unwrap().1,
                               "origin": {"kind": "task-notification"}}),
                    );
                });
            }
            "mutter" => {
                let secs: u64 = rest.parse().unwrap_or(1);
                let session = session.to_string();
                std::thread::spawn(move || {
                    for i in 1..=secs * 2 {
                        std::thread::sleep(std::time::Duration::from_millis(500));
                        out(
                            json!({"type": "assistant", "parent_tool_use_id": "toolu_mutter", "session_id": session,
                                   "message": {"role": "assistant", "content": [{"type": "text", "text": format!("still going {i}")}]}}),
                        );
                    }
                });
            }
            "exit" => std::process::exit(rest.parse().unwrap_or(1)),
            "spawn" => {
                let (worker, child_prompt) = rest
                    .split_once(':')
                    .map(|(a, b)| (a.trim(), b.trim()))
                    .unwrap_or((rest, ""));
                // A child's script is written with `;` for its line breaks.
                let child_prompt = unescape(child_prompt);
                last = tool(
                    session,
                    mcp,
                    n,
                    "spawn_worker",
                    json!({"worker": worker, "prompt": child_prompt}),
                )
                .await;
            }
            "finish" => {
                // The inputs, last, may hold `|` of their own.
                let parts: Vec<&str> = rest.splitn(3, '|').map(str::trim).collect();
                let mut input = serde_json::Map::new();
                for (key, value) in ["to", "outputs", "inputs"].iter().zip(&parts) {
                    if !value.is_empty() {
                        input.insert(key.to_string(), unescape(value).into());
                    }
                }
                last = tool(session, mcp, n, "finish_stage", Value::Object(input)).await;
            }
            "gate" => {
                let (gate, note) = rest
                    .split_once('|')
                    .map(|(a, b)| (a.trim(), b.trim()))
                    .unwrap_or((rest, ""));
                let mut input = json!({"gate": gate});
                if !note.is_empty() {
                    input["note"] = note.into();
                }
                last = tool(session, mcp, n, "open_gate", input).await;
            }
            "end" => {
                last = tool(session, mcp, n, "end_task", json!({"summary": unescape(rest)})).await;
            }
            "deliver" => {
                let (what, title) = rest
                    .split_once('|')
                    .map(|(a, b)| (a.trim(), b.trim()))
                    .unwrap_or((rest, rest));
                let key = if what.contains("://") { "url" } else { "path" };
                last = tool(session, mcp, n, "deliver", json!({key: what, "title": title})).await;
            }
            "shell" => {
                let out = std::process::Command::new("sh").args(["-c", rest]).output().unwrap();
                last = String::from_utf8_lossy(&out.stdout).trim().to_string();
            }
            "score" => {
                let (label, reasoning) = rest
                    .split_once('|')
                    .map(|(a, b)| (a.trim(), b.trim()))
                    .unwrap_or((rest, ""));
                let input = json!({"label": label, "reasoning": unescape(reasoning)});
                last = tool(session, mcp, n, "submit_score", input).await;
            }
            "history" => {
                let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
                let file = std::path::Path::new(&home).join(".stub-claude").join(session);
                let count = std::fs::read_to_string(file).map(|s| s.lines().count()).unwrap_or(0);
                last = format!("history {count}");
                say(session, &last);
            }
            "visit" => {
                let v = VISITS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                last = format!("visit {v}");
                say(session, &last);
            }
            _ => {}
        }
    }
    (last, is_error)
}

/// Call a tool as claude does: a tool_use line, the call, a tool_result line.
async fn tool(session: &str, mcp: &Value, n: &mut u32, name: &str, input: Value) -> String {
    *n += 1;
    let id = format!("toolu_{n}");
    out(
        json!({"type": "assistant", "session_id": session, "message": {"role": "assistant",
        "content": [{"type": "tool_use", "id": id, "name": format!("mcp__ofr__{name}"), "input": input}]}}),
    );
    let (text, err) = match call_tool(mcp, name, input).await {
        Ok(r) => r,
        Err(e) => (format!("MCP call failed: {e}"), true),
    };
    out(
        json!({"type": "user", "session_id": session, "message": {"role": "user",
        "content": [{"type": "tool_result", "tool_use_id": id, "content": text, "is_error": err}]}}),
    );
    text
}

/// Call a tool on the `ofr` server over MCP's streamable HTTP transport.
async fn call_tool(mcp: &Value, tool: &str, arguments: Value) -> Result<(String, bool), String> {
    let server = mcp
        .pointer("/mcpServers/ofr")
        .ok_or("no `ofr` MCP server in the config")?;
    let url = server
        .get("url")
        .and_then(Value::as_str)
        .ok_or("the `ofr` server has no url")?;
    let auth = server
        .pointer("/headers/Authorization")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let rest = url.strip_prefix("http://").ok_or("only http URLs")?;
    let (authority, path) = rest
        .split_once('/')
        .map(|(a, p)| (a, format!("/{p}")))
        .unwrap_or((rest, "/".into()));

    let mut session_id: Option<String> = None;
    let init = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-06-18", "capabilities": {},
        "clientInfo": {"name": "stub-claude", "version": "0"}}});
    let (_, sid) = post(authority, &path, auth, None, &init).await?;
    session_id = sid.or(session_id);
    let note = json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
    post(authority, &path, auth, session_id.as_deref(), &note).await?;
    let list = json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"});
    let (tools, _) = post(authority, &path, auth, session_id.as_deref(), &list).await?;
    let names: Vec<&str> = tools
        .pointer("/result/tools")
        .and_then(Value::as_array)
        .map(|t| t.iter().filter_map(|t| t.get("name").and_then(Value::as_str)).collect())
        .unwrap_or_default();
    if !names.contains(&tool) {
        return Ok((format!("tool {tool} is not listed; tools: {names:?}"), true));
    }
    let call = json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call",
                      "params": {"name": tool, "arguments": arguments}});
    let (resp, _) = post(authority, &path, auth, session_id.as_deref(), &call).await?;
    if let Some(e) = resp.get("error") {
        return Ok((e.to_string(), true));
    }
    let text = resp
        .pointer("/result/content")
        .and_then(Value::as_array)
        .map(|c| {
            c.iter()
                .filter_map(|b| b.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    let is_error = resp
        .pointer("/result/isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Ok((text, is_error))
}

/// POST one JSON-RPC message; returns the response for its id (or Null) and any session id.
async fn post(
    authority: &str,
    path: &str,
    auth: &str,
    session: Option<&str>,
    body: &Value,
) -> Result<(Value, Option<String>), String> {
    let stream = tokio::net::TcpStream::connect(authority)
        .await
        .map_err(|e| format!("connect {authority}: {e}"))?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| e.to_string())?;
    tokio::spawn(conn);
    let host = authority.split(':').next().unwrap_or(authority);
    let mut req = Request::post(path)
        .header("host", host)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("authorization", auth);
    if let Some(s) = session {
        req = req
            .header("mcp-session-id", s)
            .header("mcp-protocol-version", "2025-06-18");
    }
    let req = req
        .body(Full::new(Bytes::from(body.to_string())))
        .map_err(|e| e.to_string())?;
    let resp = sender.send_request(req).await.map_err(|e| e.to_string())?;
    let status = resp.status();
    let sid = resp
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    let sse = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("text/event-stream"));
    let want = body.get("id").cloned();
    let mut resp_body = resp.into_body();
    let mut buf = String::new();
    while let Some(frame) = resp_body.frame().await {
        let frame = frame.map_err(|e| e.to_string())?;
        if let Ok(data) = frame.into_data() {
            buf.push_str(&String::from_utf8_lossy(&data));
        }
        if sse && let Some(v) = find_response(&buf, want.as_ref()) {
            return Ok((v, sid));
        }
    }
    if !status.is_success() {
        return Err(format!("HTTP {status}: {buf}"));
    }
    if sse {
        return Ok((find_response(&buf, want.as_ref()).unwrap_or(Value::Null), sid));
    }
    Ok((serde_json::from_str(&buf).unwrap_or(Value::Null), sid))
}

fn find_response(buf: &str, id: Option<&Value>) -> Option<Value> {
    let id = id?;
    buf.lines()
        .filter_map(|l| l.strip_prefix("data:"))
        .filter_map(|d| serde_json::from_str::<Value>(d.trim()).ok())
        .find(|v| v.get("id") == Some(id))
}

/// GET an `http://` URL, through `HTTP_PROXY` when set, like most HTTP clients.
fn fetch(url: &str) -> String {
    use std::io::Read;
    let result = (|| -> std::io::Result<String> {
        let rest = url
            .strip_prefix("http://")
            .ok_or_else(|| std::io::Error::other("only http:// URLs"))?;
        let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        let path = if path.is_empty() { "/" } else { path };
        let (target, line) = match std::env::var("HTTP_PROXY") {
            Ok(proxy) => {
                let p = proxy.trim_start_matches("http://").trim_end_matches('/').to_string();
                (p, format!("GET {url} HTTP/1.1"))
            }
            Err(_) => {
                let a = if authority.contains(':') {
                    authority.to_string()
                } else {
                    format!("{authority}:80")
                };
                (a, format!("GET {path} HTTP/1.1"))
            }
        };
        let mut s = std::net::TcpStream::connect(&target)?;
        s.set_read_timeout(Some(std::time::Duration::from_secs(10)))?;
        write!(s, "{line}\r\nHost: {authority}\r\nConnection: close\r\n\r\n")?;
        let mut response = String::new();
        let _ = s.read_to_string(&mut response);
        let status = response.split(' ').nth(1).unwrap_or("none").to_string();
        let mut out = format!("fetch {url}: {status}");
        if status == "403" {
            let body = response.split("\r\n\r\n").nth(1).unwrap_or_default();
            out.push_str(&format!(" {}", body.lines().next().unwrap_or_default()));
        }
        Ok(out)
    })();
    result.unwrap_or_else(|e| format!("fetch {url}: error {e}"))
}
