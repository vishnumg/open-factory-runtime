//! What ofr's harness adapters share.
//!
//! - [`configured`]: agents named in ofrd.toml rather than known to ofr.
//! - [`host`]: finding an agent on ofrd's machine and mounting it into sandboxes.
//! - [`process`]: an agent that prints one JSON value per line.
//! - [`rpc`]: JSON-RPC 2.0 over such a process.
//! - [`files`]: a session's files: the worker's prompt, its skills, and the id
//!   the agent gave the session.
//!
//! What an agent's messages mean stays in its adapter.

pub mod configured;
pub mod files;
pub mod host;
pub mod process;
pub mod rpc;

use ofr_core::HarnessAuthValue;
use serde_json::{Map, Value};

/// Where ofr puts a session's files in the sandbox.
pub const OFR_DIR: &str = "/ofr";

/// The skills directory agents other than claude share (<https://agentskills.io>),
/// under the agent user's home.
pub const AGENTS_SKILLS: &str = ".agents/skills";

/// At most `max` bytes of `s`, cut at a character.
pub fn clip(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &s[..end])
}

/// How much of a tool's output activity keeps.
pub const TOOL_OUTPUT: usize = 4000;

/// The value of `name` in a login from ofrd's secrets.
pub fn login<'a>(auth: &'a HarnessAuthValue, name: &str) -> Option<&'a str> {
    match auth {
        HarnessAuthValue::Environment(vars) => vars.iter().find(|(k, _)| k == name).map(|(_, v)| v.as_str()),
        HarnessAuthValue::Secret(_) => None,
    }
}

/// How an MCP server of the run spec is reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Stdio,
    Http,
    Sse,
}

impl Transport {
    /// The word agents' settings use for it.
    pub fn name(self) -> &'static str {
        match self {
            Self::Stdio => "stdio",
            Self::Http => "http",
            Self::Sse => "sse",
        }
    }
}

/// The transport of a server in the spec's shape. A URL ending in `/sse` is an
/// SSE server; any other URL is streamable HTTP (ofr's choice: the spec says
/// only "HTTP/SSE").
pub fn transport(server: &Value) -> Transport {
    match server.get("url").and_then(Value::as_str) {
        Some(url) if url.trim_end_matches('/').ends_with("/sse") => Transport::Sse,
        Some(_) => Transport::Http,
        None => Transport::Stdio,
    }
}

/// An object's entries as `{key, value}` pairs of strings.
pub fn pairs(object: Option<&Value>) -> Vec<(String, String)> {
    let empty = Map::new();
    object
        .and_then(Value::as_object)
        .unwrap_or(&empty)
        .iter()
        .map(|(k, v)| (k.clone(), v.as_str().map_or_else(|| v.to_string(), String::from)))
        .collect()
}

/// The text of a tool result: a string, or the text blocks of a list.
pub fn text_of(content: &Value) -> String {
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn clips_at_a_character() {
        assert_eq!(clip("abc", 3), "abc");
        assert_eq!(clip("aéb", 2), "a…");
    }

    #[test]
    fn tells_transports_apart() {
        assert_eq!(transport(&json!({"command": "x"})), Transport::Stdio);
        assert_eq!(transport(&json!({"url": "https://x/mcp"})), Transport::Http);
        assert_eq!(transport(&json!({"url": "https://x/sse/"})), Transport::Sse);
    }
}
