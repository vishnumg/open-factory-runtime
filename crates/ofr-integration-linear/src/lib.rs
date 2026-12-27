//! ofr-integration-linear: the `linear` integration, over Linear's GraphQL API.
//!
//! Linear's events reach ofrd through its ingress (`/hooks/linear`, one app for every factory),
//! where core verifies and maps them. This adapter is the other direction: it
//! comments on the issue a task started from, reacts, keeps one comment with
//! the task's progress, links pull requests, moves the issue, and reads its
//! comments and its project's links for the event payload.
//!
//! ofr is an OAuth application of its own in the workspace, with client
//! credentials: what it writes is not written by a person, so a person hears of
//! it, and their comments can be told from ofr's.

use std::collections::HashMap;
use std::sync::Mutex;

use anyhow::{Context, anyhow, bail};
use async_trait::async_trait;
use ofr_core::{Integration, IssueStatus, Lookup};
use reqwest::StatusCode;
use serde_json::{Value, json};

/// The integration's `type` in factory.yaml.
pub const INTEGRATION_TYPE: &str = "linear";

/// All of an app's client credentials tokens must have the same scopes, or
/// Linear revokes the earlier ones.
const SCOPES: &str = "read,write";

/// Linear's API.
pub struct Linear {
    api: String,
    http: reqwest::Client,
    /// The app's token, which lasts about 30 days.
    session: tokio::sync::Mutex<Option<Session>>,
    /// Users, by whether they are people. That never changes.
    people: Mutex<HashMap<String, bool>>,
}

struct Session {
    client_id: String,
    client_secret: String,
    token: String,
}

impl Default for Linear {
    fn default() -> Self {
        Self::new("https://api.linear.app")
    }
}

impl Linear {
    /// A client for the API at `api`, such as `https://api.linear.app`.
    pub fn new(api: &str) -> Self {
        Self {
            api: api.trim_end_matches('/').to_string(),
            http: reqwest::Client::builder()
                .user_agent(concat!("ofr/", env!("CARGO_PKG_VERSION")))
                .timeout(std::time::Duration::from_secs(20))
                .build()
                .expect("an HTTP client"),
            session: Default::default(),
            people: Default::default(),
        }
    }

    async fn sign_in(&self, client_id: &str, client_secret: &str) -> anyhow::Result<String> {
        let resp = self
            .http
            .post(format!("{}/oauth/token", self.api))
            .form(&[
                ("grant_type", "client_credentials"),
                ("scope", SCOPES),
                ("client_id", client_id),
                ("client_secret", client_secret),
            ])
            .send()
            .await
            .context("signing in to Linear")?;
        let status = resp.status();
        let body: Value = resp.json().await.unwrap_or_default();
        match body["access_token"].as_str() {
            Some(token) if status.is_success() => Ok(token.to_string()),
            _ => {
                let why = body["error_description"].as_str().or(body["error"].as_str());
                Err(anyhow!(
                    "Linear did not sign the app in (HTTP {status}): {}",
                    why.unwrap_or("no reason given")
                ))
            }
        }
    }

    /// A new token in place of `old`, which Linear no longer takes.
    async fn renew(&self, old: &str) -> anyhow::Result<Option<String>> {
        let mut session = self.session.lock().await;
        let Some(s) = session.as_mut() else { return Ok(None) };
        if s.token == old {
            s.token = self.sign_in(&s.client_id, &s.client_secret).await?;
        }
        Ok(Some(s.token.clone()))
    }

    /// Run a GraphQL query or mutation; returns its `data`.
    async fn call(&self, token: &str, query: &str, variables: Value) -> anyhow::Result<Value> {
        match self.send(token, query, &variables).await? {
            Some(data) => Ok(data),
            None => {
                let new = self.renew(token).await?.context("Linear refused the token")?;
                let again = self.send(&new, query, &variables).await?;
                again.context("Linear refused the app's new token")
            }
        }
    }

    /// `None` when Linear does not take the token.
    async fn send(&self, token: &str, query: &str, variables: &Value) -> anyhow::Result<Option<Value>> {
        let resp = self
            .http
            .post(format!("{}/graphql", self.api))
            .bearer_auth(token)
            .json(&json!({"query": query, "variables": variables}))
            .send()
            .await
            .context("calling Linear")?;
        let status = resp.status();
        if status == StatusCode::UNAUTHORIZED {
            return Ok(None);
        }
        let mut body: Value = resp
            .json()
            .await
            .with_context(|| format!("reading Linear's answer (HTTP {status})"))?;
        if let Some(error) = body["errors"].as_array().and_then(|e| e.first()) {
            let shown = error["extensions"]["userPresentableMessage"].as_str();
            let why = shown.or(error["message"].as_str()).unwrap_or("no reason given");
            bail!("Linear refused: {why}");
        }
        if !status.is_success() {
            bail!("Linear answered HTTP {status}");
        }
        Ok(Some(body["data"].take()))
    }

    async fn comment(&self, token: &str, input: Value) -> anyhow::Result<()> {
        const NEW: &str = "mutation($input: CommentCreateInput!) { commentCreate(input: $input) { success } }";
        self.call(token, NEW, json!({"input": input})).await.map(drop)
    }
}

#[async_trait]
impl Integration for Linear {
    fn where_to_reply(&self) -> &'static str {
        "in a comment on this issue"
    }

    async fn token(&self, secrets: &[String]) -> anyhow::Result<String> {
        let [client_id, client_secret] = secrets else {
            bail!("Linear needs a client id and a client secret");
        };
        let mut session = self.session.lock().await;
        if let Some(s) = session.as_ref()
            && (&s.client_id, &s.client_secret) == (client_id, client_secret)
        {
            return Ok(s.token.clone());
        }
        let token = self.sign_in(client_id, client_secret).await?;
        *session = Some(Session {
            client_id: client_id.clone(),
            client_secret: client_secret.clone(),
            token: token.clone(),
        });
        Ok(token)
    }

    async fn post(&self, token: &str, _workspace: &str, issue: &str, text: &str) -> anyhow::Result<()> {
        self.comment(token, json!({"issueId": issue, "body": text})).await
    }

    async fn react(&self, token: &str, _workspace: &str, message: &str, emoji: &str) -> anyhow::Result<()> {
        const REACT: &str = "mutation($input: ReactionCreateInput!) { reactionCreate(input: $input) { success } }";
        let on = match message.strip_prefix(ofr_core::LINEAR_COMMENT) {
            Some(comment) => json!({"commentId": comment, "emoji": emoji}),
            None => json!({"issueId": message, "emoji": emoji}),
        };
        self.call(token, REACT, json!({"input": on})).await.map(drop)
    }

    async fn thread(&self, token: &str, _workspace: &str, issue: &str) -> anyhow::Result<Vec<Value>> {
        const COMMENTS: &str = "query($id: String!) { issue(id: $id) { comments(first: 100) \
             { nodes { id body createdAt user { id name } } } } }";
        let mut data = self.call(token, COMMENTS, json!({"id": issue})).await?;
        let Value::Array(mut comments) = data["issue"]["comments"]["nodes"].take() else {
            return Ok(vec![]);
        };
        comments.sort_by(|a, b| a["createdAt"].as_str().cmp(&b["createdAt"].as_str()));
        Ok(comments)
    }

    async fn lookup(&self, _token: &str, _kind: Lookup, name: &str) -> Result<String, String> {
        Err(format!("Linear's filters take names as they are, such as `{name}`"))
    }

    async fn is_person(&self, token: &str, user: &str) -> anyhow::Result<bool> {
        if let Some(known) = self.people.lock().unwrap().get(user) {
            return Ok(*known);
        }
        const USER: &str = "query($id: String!) { user(id: $id) { app } }";
        let data = self.call(token, USER, json!({"id": user})).await?;
        let app = data["user"]["app"]
            .as_bool()
            .context("Linear did not say who wrote it")?;
        self.people.lock().unwrap().insert(user.to_string(), !app);
        Ok(!app)
    }

    async fn links(&self, token: &str, issue: &str) -> anyhow::Result<Vec<String>> {
        const LINKS: &str =
            "query($id: String!) { issue(id: $id) { project { externalLinks(first: 50) { nodes { url } } } } }";
        let data = self.call(token, LINKS, json!({"id": issue})).await?;
        let links = data["issue"]["project"]["externalLinks"]["nodes"].as_array();
        let urls = links.into_iter().flatten().filter_map(|l| l["url"].as_str());
        Ok(urls.map(String::from).collect())
    }

    async fn progress(&self, token: &str, issue: &str, task: &str, text: &str) -> anyhow::Result<()> {
        // The comment has the task's id, so it is found again after a restart.
        const EDIT: &str = "mutation($id: String!, $input: CommentUpdateInput!) \
             { commentUpdate(id: $id, input: $input) { success } }";
        let edited = self
            .call(token, EDIT, json!({"id": task, "input": {"body": text}}))
            .await;
        if edited.is_ok() {
            return Ok(());
        }
        self.comment(token, json!({"id": task, "issueId": issue, "body": text}))
            .await
    }

    async fn attach(&self, token: &str, issue: &str, url: &str, title: &str) -> anyhow::Result<bool> {
        // The same link again replaces the one that is there.
        const ATTACH: &str = "mutation($input: AttachmentCreateInput!) { attachmentCreate(input: $input) { success } }";
        let input = json!({"issueId": issue, "url": url, "title": title});
        self.call(token, ATTACH, json!({"input": input})).await?;
        Ok(true)
    }

    async fn set_status(&self, token: &str, issue: &str, status: IssueStatus) -> anyhow::Result<()> {
        const STATES: &str = "query($id: String!) { issue(id: $id) { state { type } team \
             { states(first: 100) { nodes { id type position } } } } }";
        const MOVE: &str =
            "mutation($id: String!, $input: IssueUpdateInput!) { issueUpdate(id: $id, input: $input) { success } }";
        let wanted = match status {
            IssueStatus::Started => "started",
            IssueStatus::Done => "completed",
        };
        let data = self.call(token, STATES, json!({"id": issue})).await?;
        let issue_now = &data["issue"];
        // Another status of the same kind, such as In Review, is a person's choice.
        if issue_now["state"]["type"].as_str() == Some(wanted) {
            return Ok(());
        }
        let states = issue_now["team"]["states"]["nodes"].as_array();
        let first = states
            .into_iter()
            .flatten()
            .filter(|s| s["type"].as_str() == Some(wanted))
            .min_by(|a, b| {
                let at = |s: &Value| s["position"].as_f64().unwrap_or(f64::MAX);
                at(a).total_cmp(&at(b))
            });
        let to = first
            .and_then(|s| s["id"].as_str())
            .with_context(|| format!("the issue's team has no status of the type `{wanted}`"))?;
        self.call(token, MOVE, json!({"id": issue, "input": {"stateId": to}}))
            .await
            .map(drop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::State;
    use axum::http::HeaderMap;
    use axum::routing::post;
    use axum::{Json, Router};
    use std::sync::Arc;

    #[derive(Default)]
    struct Stub {
        tokens: Mutex<usize>,
        /// The tokens before this one have expired.
        valid_from: Mutex<usize>,
        calls: Mutex<Vec<Value>>,
        state: Mutex<&'static str>,
    }

    async fn sign_in(State(s): State<Arc<Stub>>, body: String) -> (StatusCode, Json<Value>) {
        if !body.contains("client_secret=right") {
            let no = json!({"error": "invalid_client", "error_description": "Invalid client"});
            return (StatusCode::BAD_REQUEST, Json(no));
        }
        let mut n = s.tokens.lock().unwrap();
        *n += 1;
        (StatusCode::OK, Json(json!({"access_token": format!("t{n}")})))
    }

    async fn graphql(State(s): State<Arc<Stub>>, h: HeaderMap, Json(q): Json<Value>) -> (StatusCode, Json<Value>) {
        let token = h["authorization"].to_str().unwrap().trim_start_matches("Bearer t");
        if token.parse::<usize>().unwrap() < *s.valid_from.lock().unwrap() {
            return (StatusCode::UNAUTHORIZED, Json(json!({"errors": [{"message": "no"}]})));
        }
        s.calls.lock().unwrap().push(q.clone());
        let query = q["query"].as_str().unwrap();
        let known = |id: &str| q["variables"]["id"] == id;
        let answer = if query.contains("commentUpdate") && !known("old") {
            json!({"errors": [{"message": "Entity not found"}]})
        } else if query.contains("user(") {
            json!({"data": {"user": {"app": known("bot")}}})
        } else if query.contains("states(") {
            json!({"data": {"issue": {"state": {"type": *s.state.lock().unwrap()}, "team": {"states": {"nodes": [
                {"id": "review", "type": "started", "position": 2.0},
                {"id": "doing", "type": "started", "position": 1.0},
                {"id": "done", "type": "completed", "position": 3.0}]}}}}})
        } else {
            json!({"data": {"ok": true}})
        };
        (StatusCode::OK, Json(answer))
    }

    async fn stub() -> (Linear, Arc<Stub>) {
        let s = Arc::new(Stub::default());
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let app = Router::new()
            .route("/oauth/token", post(sign_in))
            .route("/graphql", post(graphql))
            .with_state(s.clone());
        tokio::spawn(axum::serve(l, app).into_future());
        (Linear::new(&format!("http://{addr}")), s)
    }

    fn app(secret: &str) -> Vec<String> {
        vec!["id".into(), secret.into()]
    }

    fn inputs(s: &Stub, mutation: &str) -> Vec<Value> {
        let calls = s.calls.lock().unwrap();
        let of = calls.iter().filter(|c| c["query"].as_str().unwrap().contains(mutation));
        of.map(|c| c["variables"]["input"].clone()).collect()
    }

    #[tokio::test]
    async fn signs_in_once_and_again_when_the_token_expires() {
        let (linear, s) = stub().await;
        let e = linear.token(&app("wrong")).await.unwrap_err();
        assert!(format!("{e:#}").contains("Invalid client"), "{e:#}");
        let token = linear.token(&app("right")).await.unwrap();
        assert_eq!(linear.token(&app("right")).await.unwrap(), token);
        *s.valid_from.lock().unwrap() = 2;
        linear.post(&token, "w", "i", "hi").await.unwrap();
        assert_eq!(linear.token(&app("right")).await.unwrap(), "t2");
        assert_eq!(inputs(&s, "commentCreate"), [json!({"issueId": "i", "body": "hi"})]);
        // One that is refused right after signing in is an error, not a loop.
        *s.valid_from.lock().unwrap() = 9;
        assert!(linear.post("t2", "w", "i", "hi").await.is_err());
    }

    #[tokio::test]
    async fn keeps_one_progress_comment() {
        let (linear, s) = stub().await;
        linear.progress("t1", "i", "new", "one").await.unwrap();
        linear.progress("t1", "i", "old", "two").await.unwrap();
        let created = json!({"id": "new", "issueId": "i", "body": "one"});
        assert_eq!(inputs(&s, "commentCreate"), [created]);
        assert_eq!(inputs(&s, "commentUpdate")[1], json!({"body": "two"}));
    }

    #[tokio::test]
    async fn moves_an_issue_to_the_first_status_of_a_kind() {
        let (linear, s) = stub().await;
        let mv = |status| linear.set_status("t1", "i", status);
        *s.state.lock().unwrap() = "unstarted";
        mv(IssueStatus::Started).await.unwrap();
        *s.state.lock().unwrap() = "started";
        mv(IssueStatus::Started).await.unwrap();
        mv(IssueStatus::Done).await.unwrap();
        let moves = [json!({"stateId": "doing"}), json!({"stateId": "done"})];
        assert_eq!(inputs(&s, "issueUpdate"), moves);
    }

    #[tokio::test]
    async fn tells_people_from_apps_and_issues_from_comments() {
        let (linear, s) = stub().await;
        assert!(linear.is_person("t1", "dana").await.unwrap());
        assert!(!linear.is_person("t1", "bot").await.unwrap());
        linear.react("t1", "w", "i", "eyes").await.unwrap();
        let comment = format!("{}c", ofr_core::LINEAR_COMMENT);
        linear.react("t1", "w", &comment, "eyes").await.unwrap();
        let on = [
            json!({"issueId": "i", "emoji": "eyes"}),
            json!({"commentId": "c", "emoji": "eyes"}),
        ];
        assert_eq!(inputs(&s, "reactionCreate"), on);
    }
}
