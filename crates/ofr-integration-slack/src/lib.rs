//! ofr-integration-slack: the `slack` integration, over Slack's Web API.
//!
//! Slack's events reach ofrd through its ingress (`/hooks/slack`, one app for every factory),
//! where core verifies and maps them. This adapter is the other direction: it
//! posts in the thread a task started in, reacts to messages, reads a
//! thread's messages for the event payload, and looks up the channel and user
//! names that filters may use. Every call takes the factory's bot token.

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use ofr_core::{Integration, Lookup};
use serde_json::Value;

/// The integration's `type` in factory.yaml.
pub const INTEGRATION_TYPE: &str = "slack";

/// Slack's Web API.
pub struct Slack {
    api: String,
    http: reqwest::Client,
}

impl Default for Slack {
    fn default() -> Self {
        Self::new("https://slack.com/api")
    }
}

impl Slack {
    /// A client for the Web API at `api`, such as `https://slack.com/api`.
    pub fn new(api: &str) -> Self {
        Self {
            api: api.trim_end_matches('/').to_string(),
            http: reqwest::Client::builder()
                .user_agent(concat!("ofr/", env!("CARGO_PKG_VERSION")))
                .timeout(std::time::Duration::from_secs(20))
                .build()
                .expect("an HTTP client"),
        }
    }

    /// Call a Web API method with form fields; `Err` carries Slack's `error`.
    async fn call(&self, token: &str, method: &str, form: &[(&str, &str)]) -> anyhow::Result<Value> {
        let resp = self
            .http
            .post(format!("{}/{method}", self.api))
            .bearer_auth(token)
            .form(form)
            .send()
            .await
            .with_context(|| format!("calling Slack's {method}"))?;
        let status = resp.status();
        let body: Value = resp
            .json()
            .await
            .with_context(|| format!("reading Slack's answer to {method} (HTTP {status})"))?;
        if body["ok"].as_bool() != Some(true) {
            let error = body["error"].as_str().unwrap_or("no error given");
            return Err(anyhow!("Slack's {method} failed: {error}"));
        }
        Ok(body)
    }

    /// Every item of a paged list method, such as `conversations.list`.
    async fn all(&self, token: &str, method: &str, key: &str, form: &[(&str, &str)]) -> anyhow::Result<Vec<Value>> {
        let mut items = vec![];
        let mut cursor = String::new();
        loop {
            let mut f = form.to_vec();
            f.push(("limit", "1000"));
            if !cursor.is_empty() {
                f.push(("cursor", &cursor));
            }
            let page = self.call(token, method, &f).await?;
            items.extend(page[key].as_array().cloned().unwrap_or_default());
            match page["response_metadata"]["next_cursor"].as_str() {
                Some(c) if !c.is_empty() => cursor = c.to_string(),
                _ => return Ok(items),
            }
        }
    }
}

/// The one item named `name`, by id.
fn one(items: &[Value], name: &str, what: &str) -> Result<String, String> {
    let ids: Vec<&str> = items
        .iter()
        .filter(|i| i["name"].as_str() == Some(name))
        .filter_map(|i| i["id"].as_str())
        .collect();
    match ids.as_slice() {
        [id] => Ok(id.to_string()),
        [] => Err(format!("no {what} named `{name}` that the app can see")),
        _ => Err(format!("{} {what}s are named `{name}`", ids.len())),
    }
}

#[async_trait]
impl Integration for Slack {
    async fn post(&self, token: &str, channel: &str, thread: &str, text: &str) -> anyhow::Result<()> {
        self.call(
            token,
            "chat.postMessage",
            &[("channel", channel), ("thread_ts", thread), ("markdown_text", text)],
        )
        .await
        .map(drop)
    }

    async fn react(&self, token: &str, channel: &str, message: &str, emoji: &str) -> anyhow::Result<()> {
        match self
            .call(
                token,
                "reactions.add",
                &[("channel", channel), ("timestamp", message), ("name", emoji)],
            )
            .await
        {
            Err(e) if e.to_string().ends_with("already_reacted") => Ok(()),
            r => r.map(drop),
        }
    }

    async fn thread(&self, token: &str, channel: &str, thread: &str) -> anyhow::Result<Vec<Value>> {
        let page = self
            .call(
                token,
                "conversations.replies",
                &[("channel", channel), ("ts", thread), ("limit", "200")],
            )
            .await?;
        Ok(page["messages"].as_array().cloned().unwrap_or_default())
    }

    async fn lookup(&self, token: &str, kind: Lookup, name: &str) -> Result<String, String> {
        let err = |e: anyhow::Error| format!("{e:#}");
        match kind {
            Lookup::Channel => {
                let name = name.trim_start_matches('#');
                let list = self
                    .all(
                        token,
                        "conversations.list",
                        "channels",
                        &[
                            ("types", "public_channel,private_channel"),
                            ("exclude_archived", "true"),
                        ],
                    )
                    .await
                    .map_err(err)?;
                one(&list, name, "channel")
            }
            Lookup::User if name.contains('@') => {
                let found = self
                    .call(token, "users.lookupByEmail", &[("email", name)])
                    .await
                    .map_err(err)?;
                found["user"]["id"]
                    .as_str()
                    .map(String::from)
                    .ok_or_else(|| format!("no user with the email `{name}`"))
            }
            Lookup::User => {
                let list = self.all(token, "users.list", "members", &[]).await.map_err(err)?;
                let live: Vec<Value> = list
                    .into_iter()
                    .filter(|u| u["deleted"].as_bool() != Some(true))
                    .collect();
                one(&live, name, "user")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::{Form, Path};
    use axum::routing::post;
    use axum::{Json, Router};
    use serde_json::json;
    use std::collections::HashMap;

    async fn api(Path(method): Path<String>, Form(f): Form<HashMap<String, String>>) -> Json<Value> {
        Json(match method.as_str() {
            "conversations.list" if !f.contains_key("cursor") => json!({"ok": true,
                "channels": [{"id": "C1", "name": "eng"}, {"id": "C2", "name": "dup"}],
                "response_metadata": {"next_cursor": "p2"}}),
            "conversations.list" => json!({"ok": true, "channels": [{"id": "C3", "name": "dup"}]}),
            "users.list" => {
                json!({"ok": true, "members": [{"id": "U1", "name": "dana"}, {"id": "U2", "name": "old", "deleted": true}]})
            }
            "users.lookupByEmail" => json!({"ok": true, "user": {"id": "U9"}}),
            "reactions.add" => json!({"ok": false, "error": "already_reacted"}),
            "chat.postMessage" if f.contains_key("markdown_text") => json!({"ok": true}),
            _ => json!({"ok": false, "error": "unknown_method"}),
        })
    }

    async fn stub() -> Slack {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(axum::serve(l, Router::new().route("/api/{method}", post(api))).into_future());
        Slack::new(&format!("http://{addr}/api"))
    }

    #[tokio::test]
    async fn looks_up_exactly_one() {
        let s = stub().await;
        assert_eq!(s.lookup("t", Lookup::Channel, "#eng").await.unwrap(), "C1");
        assert!(
            s.lookup("t", Lookup::Channel, "dup")
                .await
                .unwrap_err()
                .contains("2 channels")
        );
        assert!(s.lookup("t", Lookup::Channel, "nope").await.is_err());
        assert_eq!(s.lookup("t", Lookup::User, "dana").await.unwrap(), "U1");
        assert!(
            s.lookup("t", Lookup::User, "old").await.is_err(),
            "deleted users do not count"
        );
        assert_eq!(s.lookup("t", Lookup::User, "d@x.io").await.unwrap(), "U9");
        s.react("t", "C1", "1.2", "eyes").await.unwrap();
        s.post("t", "C1", "1.2", "hi").await.unwrap();
        assert!(
            s.thread("t", "C1", "1.2")
                .await
                .unwrap_err()
                .to_string()
                .contains("unknown_method")
        );
    }
}
