//! A stand-in for `claude -p` in streaming JSON mode, for conformance cases.
//!
//! It is mounted into sandboxes exactly where the real binary goes. Like claude
//! in streaming input mode, it reads user messages one per line until stdin
//! closes, and answers each with a turn that ends in a result. It follows each
//! message as a script, described in the crate's documentation.
//!
//! With `--replay-user-messages`, it prints each message back as it takes it.
//!
//! Like claude, it keeps each session's messages in its home directory, and
//! `--resume ID` continues session ID; resuming a session it never saw fails.

use std::io::BufRead;

use ofr_conformance::{Agent, SPENT, arg, history_file, out, over_budget, remember, turn, unescape};
use serde_json::{Value, json};

/// The session's id.
struct Claude(String);

impl Agent for Claude {
    fn session(&self) -> String {
        self.0.clone()
    }

    fn say(&self, text: &str) {
        out(json!({"type": "assistant", "session_id": self.0,
                   "message": {"role": "assistant", "content": [{"type": "text", "text": text}]}}));
    }

    fn call(&self, id: &str, name: &str, input: &Value) {
        out(
            json!({"type": "assistant", "session_id": self.0, "message": {"role": "assistant",
                   "content": [{"type": "tool_use", "id": id, "name": format!("mcp__ofr__{name}"), "input": input}]}}),
        );
    }

    fn result(&self, id: &str, _: &str, text: &str, is_error: bool) {
        out(json!({"type": "user", "session_id": self.0, "message": {"role": "user",
                   "content": [{"type": "tool_result", "tool_use_id": id, "content": text, "is_error": is_error}]}}));
    }

    fn background(&self, rest: &str, mcp: &Value, n: &mut u32) {
        let session = &self.0;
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
        let session = session.clone();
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
            Claude(session.clone()).say(&report);
            if !script.is_empty() {
                // The main thread's runtime is blocked reading stdin.
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let claude = Claude(session.clone());
                let own: std::pin::Pin<Box<dyn Future<Output = (String, bool)>>> =
                    Box::pin(turn(&claude, &mcp, &script, &mut calls));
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

    fn mutter(&self, secs: u64) {
        let session = self.0.clone();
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
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let resume = arg(&args, "--resume");
    let session = resume
        .clone()
        .or_else(|| arg(&args, "--session-id"))
        .unwrap_or_default();
    if resume.is_some() && !history_file(&session).exists() {
        eprintln!("No conversation found with session ID: {session}");
        std::process::exit(1);
    }
    let costs = history_file(&session).with_extension("cost");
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
    let claude = Claude(session.clone());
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
        remember(&session, &prompt);
        let (last, is_error) = match over_budget() {
            true => (String::new(), true),
            false => turn(&claude, &mcp, &prompt, &mut n).await,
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
