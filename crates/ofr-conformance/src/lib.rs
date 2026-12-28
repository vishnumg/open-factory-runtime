//! What the stand-in agents share: each follows the messages it gets as a
//! script, one instruction per line. Lines that are not instructions, such as
//! the text ofr wraps around a stage's prompt, are skipped:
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
//! - `follow: URL`: the agent calls `follow_pull_request`.
//! - `propose: PLAN | TITLE | TEXT | WAITS | TITLE | ...`: the agent calls
//!   `propose_tasks`; WAITS is numbers with commas, or empty,
//!   and `¦` in TEXT stands for `|`.
//! - `suggest: TITLE | TEXT`: the agent calls `suggest_task`.
//! - `tasks`: the agent calls `read_task_list` and writes what it says.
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
//! - `mutter: SECONDS`: the agent starts a background subagent that writes
//!   `still going N` twice a second for SECONDS.
//!
//! In `say`, `spawn` and `finish` text, `;` stands for a line break and `~` for
//! a `;`, so one instruction can carry a script for the next stage, and that
//! script one for the stage after.

use std::io::Write;
use std::path::PathBuf;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::Request;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};

/// How an agent shows what it does, in its own protocol.
pub trait Agent {
    /// The session's id.
    fn session(&self) -> String;
    fn say(&self, text: &str);
    /// The agent calls a tool of the `ofr` MCP server.
    fn call(&self, id: &str, name: &str, input: &Value);
    fn result(&self, id: &str, name: &str, text: &str, is_error: bool);
    /// Start a background subagent, for an agent that has them.
    fn background(&self, _script: &str, _mcp: &Value, _calls: &mut u32) {}
    /// Start a background subagent that only writes, for an agent that has them.
    fn mutter(&self, _secs: u64) {}
}

/// Print one JSON value on a line.
pub fn out(v: Value) {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{v}").unwrap();
    stdout.flush().unwrap();
}

/// The value after `name` on the command line.
pub fn arg(args: &[String], name: &str) -> Option<String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1))
        .cloned()
}

/// What this process and its session have spent.
pub static SPENT: std::sync::Mutex<(f64, f64)> = std::sync::Mutex::new((0.0, 0.0));

fn budget() -> Option<f64> {
    let args: Vec<String> = std::env::args().collect();
    arg(&args, "--max-budget-usd").and_then(|b| b.parse().ok())
}

/// Whether this process has spent its `--max-budget-usd`.
pub fn over_budget() -> bool {
    budget().is_some_and(|b| SPENT.lock().unwrap().0 >= b)
}

/// Where a session's messages are kept, in the agent's home directory.
pub fn history_file(session: &str) -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_else(|_| "/tmp".into());
    PathBuf::from(home).join(".stub-agent").join(session)
}

/// The first lines of a session's messages so far.
pub fn history(session: &str) -> Vec<String> {
    let text = std::fs::read_to_string(history_file(session)).unwrap_or_default();
    text.lines().map(String::from).collect()
}

/// Add a message to a session.
pub fn remember(session: &str, prompt: &str) {
    let path = history_file(session);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(file, "{}", prompt.lines().next().unwrap_or_default()).unwrap();
}

/// `;` for a line break, `~` for a `;`.
pub fn unescape(s: &str) -> String {
    s.replace(';', "\n").replace('~', ";")
}

/// Follow one message's script; returns the last text and whether the turn failed.
pub async fn turn(agent: &dyn Agent, mcp: &Value, prompt: &str, n: &mut u32) -> (String, bool) {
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
                agent.say(&last);
            }
            "env-shape" => {
                last = match std::env::var(rest) {
                    Ok(v) => {
                        let tail: String = v.chars().rev().take(3).collect::<Vec<_>>().into_iter().rev().collect();
                        format!("{rest} has {} chars, ends {tail}", v.chars().count())
                    }
                    Err(_) => format!("{rest} is unset"),
                };
                agent.say(&last);
            }
            "env" => {
                last = match std::env::var(rest) {
                    Ok(v) => format!("{rest}={v}"),
                    Err(_) => format!("{rest} is unset"),
                };
                agent.say(&last);
            }
            "file" => {
                last = std::fs::read_to_string(rest).unwrap_or_else(|e| format!("cannot read {rest}: {e}"));
                agent.say(&last);
            }
            "pwd" => {
                last = std::env::current_dir()
                    .map(|d| d.display().to_string())
                    .unwrap_or_default();
                agent.say(&last);
            }
            "whoami" => {
                let out = std::process::Command::new("id").arg("-un").output();
                last = out
                    .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
                    .unwrap_or_default();
                agent.say(&last);
            }
            "fetch" => {
                last = fetch(rest);
                agent.say(&last);
            }
            "connect" => {
                let ok = std::net::ToSocketAddrs::to_socket_addrs(rest)
                    .ok()
                    .and_then(|mut a| a.next())
                    .is_some_and(|a| {
                        std::net::TcpStream::connect_timeout(&a, std::time::Duration::from_secs(3)).is_ok()
                    });
                last = format!("connect {rest}: {}", if ok { "ok" } else { "failed" });
                agent.say(&last);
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
                agent.say(&last);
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
                    (last, failed) = Box::pin(turn(agent, mcp, rest, n)).await;
                    is_error |= failed;
                    if over_budget() {
                        return (last, true);
                    }
                }
            }
            "background" => agent.background(rest, mcp, n),
            "mutter" => agent.mutter(rest.parse().unwrap_or(1)),
            "exit" => std::process::exit(rest.parse().unwrap_or(1)),
            "spawn" => {
                let (worker, child_prompt) = rest
                    .split_once(':')
                    .map(|(a, b)| (a.trim(), b.trim()))
                    .unwrap_or((rest, ""));
                // A child's script is written with `;` for its line breaks.
                let child_prompt = unescape(child_prompt);
                last = tool(
                    agent,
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
                last = tool(agent, mcp, n, "finish_stage", Value::Object(input)).await;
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
                last = tool(agent, mcp, n, "open_gate", input).await;
            }
            "end" => {
                last = tool(agent, mcp, n, "end_task", json!({"summary": unescape(rest)})).await;
            }
            "deliver" => {
                let (what, title) = rest
                    .split_once('|')
                    .map(|(a, b)| (a.trim(), b.trim()))
                    .unwrap_or((rest, rest));
                let key = if what.contains("://") { "url" } else { "path" };
                last = tool(agent, mcp, n, "deliver", json!({key: what, "title": title})).await;
            }
            "shell" => {
                let out = std::process::Command::new("sh").args(["-c", rest]).output().unwrap();
                last = String::from_utf8_lossy(&out.stdout).trim().to_string();
            }
            "follow" => {
                last = tool(agent, mcp, n, "follow_pull_request", json!({"url": rest})).await;
            }
            "propose" => {
                let parts: Vec<&str> = rest.split('|').map(str::trim).collect();
                let tasks: Vec<Value> = parts[1..]
                    .chunks(3)
                    .map(|t| {
                        let waits = t.get(2).unwrap_or(&"").split(',');
                        let waits: Vec<u32> = waits.filter_map(|n| n.trim().parse().ok()).collect();
                        json!({"title": t[0], "text": unescape(t.get(1).unwrap_or(&"")).replace('¦', "|"), "waits_for": waits})
                    })
                    .collect();
                let input = json!({"plan": unescape(parts[0]), "tasks": tasks});
                last = tool(agent, mcp, n, "propose_tasks", input).await;
            }
            "suggest" => {
                let (title, text) = rest.split_once('|').unwrap_or((rest, ""));
                let input = json!({"title": title.trim(), "text": unescape(text.trim())});
                last = tool(agent, mcp, n, "suggest_task", input).await;
            }
            "tasks" => {
                last = tool(agent, mcp, n, "read_task_list", json!({})).await;
                agent.say(&last);
            }
            "score" => {
                let (label, reasoning) = rest
                    .split_once('|')
                    .map(|(a, b)| (a.trim(), b.trim()))
                    .unwrap_or((rest, ""));
                let input = json!({"label": label, "reasoning": unescape(reasoning)});
                last = tool(agent, mcp, n, "submit_score", input).await;
            }
            "history" => {
                let count = history(&agent.session()).len();
                last = format!("history {count}");
                agent.say(&last);
            }
            "visit" => {
                let v = VISITS.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                last = format!("visit {v}");
                agent.say(&last);
            }
            _ => {}
        }
    }
    (last, is_error)
}

/// Call a tool of the `ofr` MCP server, showing the call and its result.
async fn tool(agent: &dyn Agent, mcp: &Value, n: &mut u32, name: &str, input: Value) -> String {
    *n += 1;
    let id = format!("toolu_{n}");
    agent.call(&id, name, &input);
    let (text, err) = match call_tool(mcp, name, input).await {
        Ok(r) => r,
        Err(e) => (format!("MCP call failed: {e}"), true),
    };
    agent.result(&id, name, &text, err);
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
        "clientInfo": {"name": "stub-agent", "version": "0"}}});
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
