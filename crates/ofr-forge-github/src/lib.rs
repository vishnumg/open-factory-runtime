//! ofr-forge-github: the `github` code forge.
//!
//! It clones over HTTPS from github.com. With a token, the clone authenticates
//! the way actions/checkout does, with an `Authorization` header passed as
//! `GIT_CONFIG_*` variables to that one `git clone`, so the token is not left
//! in the checkout's `.git/config` and the agent never sees it. Agents that
//! push use their own secrets.
//!
//! A followed pull request is read from GitHub's REST API with the same token.
//! Requests are conditional, and GitHub does not count an unchanged answer
//! against the rate limit.

use anyhow::{Context as _, anyhow};
use base64::Engine as _;
use ofr_core::{Forge, PullRequestCheck, PullRequestState};
use reqwest::{StatusCode, header};

/// The name factories use in `codeForges` and `codeForge`.
pub const FORGE_NAME: &str = "github";

/// The secret that holds the clone token unless ofrd.toml names another.
pub const DEFAULT_TOKEN_SECRET: &str = "GITHUB_TOKEN";

/// Clones from github.com, with an optional token for private repositories.
pub struct GitHub {
    token_secret: String,
    api: String,
    http: reqwest::Client,
}

impl Default for GitHub {
    fn default() -> Self {
        Self::new(DEFAULT_TOKEN_SECRET)
    }
}

impl GitHub {
    /// `token_secret` names the secret that holds the clone token. Core reads
    /// it from the run's factory.
    pub fn new(token_secret: &str) -> Self {
        Self {
            token_secret: token_secret.to_string(),
            api: "https://api.github.com".to_string(),
            http: reqwest::Client::builder()
                .user_agent(concat!("ofr/", env!("CARGO_PKG_VERSION")))
                .timeout(std::time::Duration::from_secs(20))
                .build()
                .expect("an HTTP client"),
        }
    }
}

/// The owner, repository and number in a pull request's URL.
fn parts(url: &str) -> Option<(&str, &str, u64)> {
    let path = url.strip_prefix("https://github.com/")?;
    let path = path.split(['?', '#']).next()?;
    let mut parts = path.split('/');
    let (owner, name) = (parts.next()?, parts.next()?);
    let plain = |s: &str| {
        !s.is_empty()
            && !s.starts_with('.')
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
    };
    if !plain(owner) || !plain(name) || parts.next()? != "pull" {
        return None;
    }
    Some((owner, name, parts.next()?.parse().ok()?))
}

#[async_trait::async_trait]
impl Forge for GitHub {
    fn clone_url(&self, owner: &str, name: &str) -> String {
        format!("https://github.com/{owner}/{name}.git")
    }

    fn token_secret(&self) -> Option<&str> {
        Some(&self.token_secret)
    }

    fn clone_env(&self, token: Option<&str>) -> Vec<(String, String)> {
        let mut env = vec![("GIT_TERMINAL_PROMPT".to_string(), "0".to_string())];
        if let Some(token) = token.filter(|t| !t.is_empty()) {
            let basic = base64::engine::general_purpose::STANDARD.encode(format!("x-access-token:{token}"));
            env.extend([
                ("GIT_CONFIG_COUNT".to_string(), "1".to_string()),
                (
                    "GIT_CONFIG_KEY_0".to_string(),
                    "http.https://github.com/.extraheader".to_string(),
                ),
                (
                    "GIT_CONFIG_VALUE_0".to_string(),
                    format!("AUTHORIZATION: basic {basic}"),
                ),
            ]);
        }
        env
    }

    fn pull_request(&self, url: &str) -> Option<String> {
        let (owner, name, number) = parts(url)?;
        Some(format!("https://github.com/{owner}/{name}/pull/{number}"))
    }

    async fn check_pull_request(
        &self,
        url: &str,
        token: Option<&str>,
        tag: Option<&str>,
    ) -> anyhow::Result<Option<PullRequestCheck>> {
        let (owner, name, number) = parts(url).ok_or_else(|| anyhow!("not a pull request on github.com"))?;
        let mut request = self
            .http
            .get(format!("{}/repos/{owner}/{name}/pulls/{number}", self.api))
            .header(header::ACCEPT, "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28");
        if let Some(token) = token.filter(|t| !t.is_empty()) {
            request = request.bearer_auth(token);
        }
        if let Some(tag) = tag {
            request = request.header(header::IF_NONE_MATCH, tag);
        }
        let response = request.send().await.context("calling GitHub")?;
        let status = response.status();
        if status == StatusCode::NOT_MODIFIED {
            return Ok(None);
        }
        if status == StatusCode::NOT_FOUND {
            return Err(anyhow!(
                "GitHub found no such pull request, or {} may not read it",
                self.token_secret
            ));
        }
        let tag = response
            .headers()
            .get(header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(String::from);
        let body: serde_json::Value = response
            .json()
            .await
            .with_context(|| format!("reading GitHub's answer (HTTP {status})"))?;
        if !status.is_success() {
            let message = body["message"].as_str().unwrap_or("no reason given");
            return Err(anyhow!("GitHub answered HTTP {status}: {message}"));
        }
        let state = if body["merged"].as_bool() == Some(true) {
            let text = |v: &serde_json::Value| v.as_str().map(String::from);
            PullRequestState::Merged {
                branch: text(&body["base"]["ref"]).context("GitHub's answer has no base branch")?,
                commit: text(&body["merge_commit_sha"]).context("GitHub's answer has no merge commit")?,
            }
        } else if body["state"].as_str() == Some("closed") {
            PullRequestState::Closed
        } else {
            PullRequestState::Open
        };
        Ok(Some(PullRequestCheck { state, tag }))
    }

    /// git's HTTPS remote, and the API and object hosts agents use with it.
    fn hosts(&self) -> Vec<String> {
        [
            "github.com",
            "api.github.com",
            "codeload.github.com",
            "objects.githubusercontent.com",
        ]
        .map(String::from)
        .to_vec()
    }

    fn secret_values(&self, token: Option<&str>) -> Vec<String> {
        match token.filter(|t| !t.is_empty()) {
            Some(token) => {
                let basic = base64::engine::general_purpose::STANDARD.encode(format!("x-access-token:{token}"));
                vec![token.to_string(), basic]
            }
            None => vec![],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clones_public_repositories_without_credentials() {
        let f = GitHub::default();
        assert_eq!(f.token_secret(), Some(DEFAULT_TOKEN_SECRET));
        assert_eq!(f.clone_url("acme", "app"), "https://github.com/acme/app.git");
        assert_eq!(f.clone_env(None), vec![("GIT_TERMINAL_PROMPT".into(), "0".into())]);
        assert!(f.secret_values(None).is_empty());
        assert!(f.secret_values(Some("")).is_empty());
    }

    #[test]
    fn knows_its_pull_request_urls() {
        let f = GitHub::default();
        let url = Some("https://github.com/acme/app/pull/7".to_string());
        assert_eq!(f.pull_request("https://github.com/acme/app/pull/7"), url);
        assert_eq!(f.pull_request("https://github.com/acme/app/pull/7/files?w=1#diff"), url);
        for other in [
            "https://github.com/acme/app/issues/7",
            "https://github.com/acme/app/pull/new",
            "https://github.com/acme/../pull/7",
            "https://github.com.example.com/acme/app/pull/7",
            "https://gitlab.com/acme/app/pull/7",
            "acme/app#7",
        ] {
            assert_eq!(f.pull_request(other), None, "{other}");
        }
    }

    #[tokio::test]
    async fn reads_whether_a_pull_request_merged() {
        use axum::http::HeaderMap;
        use axum::response::IntoResponse;
        use serde_json::json;

        async fn pull(
            axum::extract::Path(number): axum::extract::Path<u64>,
            headers: HeaderMap,
        ) -> axum::response::Response {
            let sent = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
            if sent("authorization") != Some("Bearer ghp_secret") {
                return (StatusCode::NOT_FOUND, axum::Json(json!({"message": "Not Found"}))).into_response();
            }
            if sent("if-none-match") == Some("\"one\"") {
                return StatusCode::NOT_MODIFIED.into_response();
            }
            let body = match number {
                1 => {
                    json!({"state": "open", "merged": false, "merge_commit_sha": "test-merge", "base": {"ref": "main"}})
                }
                2 => json!({"state": "closed", "merged": false, "merge_commit_sha": null, "base": {"ref": "main"}}),
                3 => json!({"state": "closed", "merged": true, "merge_commit_sha": "abc123", "base": {"ref": "main"}}),
                _ => {
                    return (StatusCode::FORBIDDEN, axum::Json(json!({"message": "rate limited"}))).into_response();
                }
            };
            ([("etag", "\"one\"")], axum::Json(body)).into_response()
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let f = GitHub {
            api: format!("http://{}", listener.local_addr().unwrap()),
            ..Default::default()
        };
        let app = axum::Router::new().route("/repos/acme/app/pulls/{number}", axum::routing::get(pull));
        tokio::spawn(async move { axum::serve(listener, app).await });

        let url = |n: u64| format!("https://github.com/acme/app/pull/{n}");
        let token = Some("ghp_secret");
        let open = f.check_pull_request(&url(1), token, None).await.unwrap().unwrap();
        assert_eq!(open.state, PullRequestState::Open);
        let again = f.check_pull_request(&url(1), token, open.tag.as_deref()).await.unwrap();
        assert_eq!(again, None, "unchanged");
        let closed = f.check_pull_request(&url(2), token, None).await.unwrap().unwrap();
        assert_eq!(closed.state, PullRequestState::Closed);
        let merged = f.check_pull_request(&url(3), token, None).await.unwrap().unwrap();
        assert_eq!(
            merged.state,
            PullRequestState::Merged {
                branch: "main".into(),
                commit: "abc123".into()
            }
        );
        let hidden = f.check_pull_request(&url(1), None, None).await.unwrap_err();
        assert!(hidden.to_string().contains("GITHUB_TOKEN"), "{hidden}");
        let limited = f.check_pull_request(&url(4), token, None).await.unwrap_err();
        assert!(limited.to_string().contains("rate limited"), "{limited}");
    }

    #[test]
    fn passes_a_token_as_a_header_for_github_only() {
        let f = GitHub::new("OFR_CLONE_TOKEN");
        assert_eq!(f.token_secret(), Some("OFR_CLONE_TOKEN"));
        let env = f.clone_env(Some("ghp_secret"));
        let value = &env.iter().find(|(k, _)| k == "GIT_CONFIG_VALUE_0").unwrap().1;
        // base64("x-access-token:ghp_secret")
        assert_eq!(value, "AUTHORIZATION: basic eC1hY2Nlc3MtdG9rZW46Z2hwX3NlY3JldA==");
        assert!(env.contains(&("GIT_CONFIG_KEY_0".into(), "http.https://github.com/.extraheader".into())));
        assert_eq!(
            f.secret_values(Some("ghp_secret")),
            vec![
                "ghp_secret".to_string(),
                "eC1hY2Nlc3MtdG9rZW46Z2hwX3NlY3JldA==".to_string()
            ]
        );
    }
}
