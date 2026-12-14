//! ofr-forge-github: the `github` code forge.
//!
//! It clones over HTTPS from github.com. With a token, the clone authenticates
//! the way actions/checkout does, with an `Authorization` header passed as
//! `GIT_CONFIG_*` variables to that one `git clone`, so the token is not left
//! in the checkout's `.git/config` and the agent never sees it. Agents that
//! push use their own secrets.

use base64::Engine as _;
use ofr_core::Forge;

/// The name factories use in `codeForges` and `codeForge`.
pub const FORGE_NAME: &str = "github";

/// The secret that holds the clone token unless ofrd.toml names another.
pub const DEFAULT_TOKEN_SECRET: &str = "GITHUB_TOKEN";

/// Clones from github.com, with an optional token for private repositories.
#[derive(Default)]
pub struct GitHub {
    token: Option<String>,
}

impl GitHub {
    /// `token` is the value of the configured token secret, when it has one.
    pub fn new(token: Option<String>) -> Self {
        Self {
            token: token.filter(|t| !t.is_empty()),
        }
    }
}

impl Forge for GitHub {
    fn clone_url(&self, owner: &str, name: &str) -> String {
        format!("https://github.com/{owner}/{name}.git")
    }

    fn clone_env(&self) -> Vec<(String, String)> {
        let mut env = vec![("GIT_TERMINAL_PROMPT".to_string(), "0".to_string())];
        if let Some(token) = &self.token {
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

    fn secret_values(&self) -> Vec<String> {
        match &self.token {
            Some(token) => {
                let basic = base64::engine::general_purpose::STANDARD.encode(format!("x-access-token:{token}"));
                vec![token.clone(), basic]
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
        let f = GitHub::new(None);
        assert_eq!(f.clone_url("acme", "app"), "https://github.com/acme/app.git");
        assert_eq!(f.clone_env(), vec![("GIT_TERMINAL_PROMPT".into(), "0".into())]);
        assert!(f.secret_values().is_empty());
        assert!(GitHub::new(Some(String::new())).secret_values().is_empty());
    }

    #[test]
    fn passes_a_token_as_a_header_for_github_only() {
        let f = GitHub::new(Some("ghp_secret".into()));
        let env = f.clone_env();
        let value = &env.iter().find(|(k, _)| k == "GIT_CONFIG_VALUE_0").unwrap().1;
        // base64("x-access-token:ghp_secret")
        assert_eq!(value, "AUTHORIZATION: basic eC1hY2Nlc3MtdG9rZW46Z2hwX3NlY3JldA==");
        assert!(env.contains(&("GIT_CONFIG_KEY_0".into(), "http.https://github.com/.extraheader".into())));
        assert_eq!(
            f.secret_values(),
            vec![
                "ghp_secret".to_string(),
                "eC1hY2Nlc3MtdG9rZW46Z2hwX3NlY3JldA==".to_string()
            ]
        );
    }
}
