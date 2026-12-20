//! ofr-secrets-infisical: secret values from an Infisical project.
//!
//! ofrd logs in as an Infisical machine identity (Universal Auth) and reads a
//! factory's secrets from one folder of one environment of one project. The
//! folder may name the factory, such as `/{factory}`, so factories' values stay
//! apart (ofr's choice: factories are isolated). ofr only reads: values are
//! set in Infisical, never through ofr.
//!
//! A folder's secrets are read together, with their references expanded and
//! their imports included, and kept for a few seconds, so the secrets one run
//! needs cost one request.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use async_trait::async_trait;
use ofr_core::Secrets;
use ofr_types::SecretSource;
use serde::Deserialize;
use tokio::sync::Mutex;

/// Infisical Cloud, the default instance.
pub const DEFAULT_URL: &str = "https://app.infisical.com";
/// The environment variable that holds the machine identity's client id, as
/// Infisical's own CLI names it.
pub const CLIENT_ID_VAR: &str = "INFISICAL_UNIVERSAL_AUTH_CLIENT_ID";
/// The environment variable that holds the machine identity's client secret.
pub const CLIENT_SECRET_VAR: &str = "INFISICAL_UNIVERSAL_AUTH_CLIENT_SECRET";
/// The placeholder in [`Config::path`] that stands for the factory's name.
pub const FACTORY_PLACEHOLDER: &str = "{factory}";

/// How long a folder's secrets are kept before they are read again.
const CACHE_FOR: Duration = Duration::from_secs(15);
/// An access token is renewed this long before it expires.
const RENEW_BEFORE: Duration = Duration::from_secs(60);

/// Where a factory's secrets are, and who reads them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// The Infisical instance, such as `https://app.infisical.com` or a
    /// self-hosted URL.
    pub url: String,
    /// The project's id.
    pub project_id: String,
    /// The environment's slug, such as `prod`.
    pub environment: String,
    /// The folder, such as `/` or `/{factory}`.
    pub path: String,
    /// The machine identity's Universal Auth client id.
    pub client_id: String,
    /// The machine identity's Universal Auth client secret.
    pub client_secret: String,
}

impl Config {
    /// The folder that holds `factory`'s secrets. ofrd's own secrets (the
    /// empty factory name, `ofr_core::OFRD_SECRETS`) are in the root, `/`,
    /// when the path names the factory; otherwise every factory and ofrd
    /// share the one folder.
    pub fn folder(&self, factory: &str) -> String {
        if factory.is_empty() && self.path.contains(FACTORY_PLACEHOLDER) {
            return "/".into();
        }
        self.path.replace(FACTORY_PLACEHOLDER, factory)
    }
}

struct Token {
    value: String,
    renew_at: Instant,
}

struct Folder {
    read_at: Instant,
    values: Arc<HashMap<String, String>>,
}

/// Reads secrets from Infisical.
pub struct Infisical {
    config: Config,
    http: reqwest::Client,
    token: Mutex<Option<Token>>,
    folders: Mutex<HashMap<String, Folder>>,
}

impl std::fmt::Debug for Infisical {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Infisical")
            .field("url", &self.config.url)
            .field("project_id", &self.config.project_id)
            .field("environment", &self.config.environment)
            .field("path", &self.config.path)
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Login {
    access_token: String,
    expires_in: u64,
}

#[derive(Deserialize)]
struct List {
    secrets: Vec<Secret>,
    #[serde(default)]
    imports: Vec<Import>,
}

#[derive(Deserialize)]
struct Import {
    #[serde(default)]
    secrets: Vec<Secret>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Secret {
    secret_key: String,
    #[serde(default)]
    secret_value: String,
    #[serde(default)]
    secret_value_hidden: bool,
}

#[derive(Deserialize)]
struct ApiError {
    message: Option<String>,
}

impl Infisical {
    pub fn new(config: Config) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .user_agent(concat!("ofrd/", env!("CARGO_PKG_VERSION")))
            .timeout(Duration::from_secs(20))
            .build()?;
        Ok(Self {
            config: Config {
                url: config.url.trim_end_matches('/').to_string(),
                ..config
            },
            http,
            token: Mutex::new(None),
            folders: Mutex::new(HashMap::new()),
        })
    }

    /// The access token, logging in again when it is about to expire.
    async fn token(&self, fresh: bool) -> anyhow::Result<String> {
        let mut token = self.token.lock().await;
        if let Some(t) = token.as_ref().filter(|t| !fresh && Instant::now() < t.renew_at) {
            return Ok(t.value.clone());
        }
        let url = format!("{}/api/v1/auth/universal-auth/login", self.config.url);
        let res = self
            .http
            .post(&url)
            .json(&serde_json::json!({
                "clientId": self.config.client_id,
                "clientSecret": self.config.client_secret,
            }))
            .send()
            .await
            .map_err(|e| self.unreachable(e))?;
        if !res.status().is_success() {
            bail!("Infisical refused the machine identity's login: {}", failure(res).await);
        }
        let login: Login = res
            .json()
            .await
            .context("Infisical's login answer is not what ofrd expects")?;
        let lifetime = Duration::from_secs(login.expires_in);
        *token = Some(Token {
            value: login.access_token.clone(),
            renew_at: Instant::now() + lifetime.saturating_sub(RENEW_BEFORE),
        });
        Ok(login.access_token)
    }

    /// The secrets in `factory`'s folder, read again when the copy is old.
    async fn folder(&self, factory: &str) -> anyhow::Result<Arc<HashMap<String, String>>> {
        let path = self.config.folder(factory);
        if let Some(f) = self.folders.lock().await.get(&path)
            && f.read_at.elapsed() < CACHE_FOR
        {
            return Ok(f.values.clone());
        }
        let mut res = self.list(&path, false).await?;
        if res.status() == reqwest::StatusCode::UNAUTHORIZED {
            res = self.list(&path, true).await?;
        }
        if res.status() == reqwest::StatusCode::NOT_FOUND {
            let message = failure(res).await;
            if is_missing_folder(&message) {
                // A factory without a folder of its own has no secrets in
                // Infisical, like an unset variable in the environment.
                return Ok(self.remember(path, HashMap::new()).await);
            }
            bail!(
                "Infisical could not list the secrets in {path} of environment `{}` of project {}: {message}",
                self.config.environment,
                self.config.project_id,
            );
        }
        if !res.status().is_success() {
            bail!(
                "Infisical could not list the secrets in {path} of environment `{}` of project {}: {}",
                self.config.environment,
                self.config.project_id,
                failure(res).await
            );
        }
        let list: List = res
            .json()
            .await
            .context("Infisical's list of secrets is not what ofrd expects")?;
        let values = values(list, &path)?;
        Ok(self.remember(path, values).await)
    }

    async fn remember(&self, path: String, values: HashMap<String, String>) -> Arc<HashMap<String, String>> {
        let values = Arc::new(values);
        self.folders.lock().await.insert(
            path,
            Folder {
                read_at: Instant::now(),
                values: values.clone(),
            },
        );
        values
    }

    async fn list(&self, path: &str, fresh_token: bool) -> anyhow::Result<reqwest::Response> {
        let token = self.token(fresh_token).await?;
        let mut url = reqwest::Url::parse(&format!("{}/api/v4/secrets", self.config.url))
            .with_context(|| format!("`{}` is not a URL", self.config.url))?;
        url.query_pairs_mut()
            .append_pair("projectId", &self.config.project_id)
            .append_pair("environment", &self.config.environment)
            .append_pair("secretPath", path)
            .append_pair("viewSecretValue", "true")
            .append_pair("expandSecretReferences", "true")
            .append_pair("includeImports", "true");
        self.http
            .get(url)
            .bearer_auth(token)
            .send()
            .await
            .map_err(|e| self.unreachable(e))
    }

    fn unreachable(&self, e: reqwest::Error) -> anyhow::Error {
        anyhow!("could not reach Infisical at {}: {}", self.config.url, e.without_url())
    }
}

/// A folder's values by name. The folder's own secrets win over imported
/// ones, and an earlier import over a later one.
fn values(list: List, path: &str) -> anyhow::Result<HashMap<String, String>> {
    let mut out = HashMap::new();
    let all = list
        .secrets
        .into_iter()
        .chain(list.imports.into_iter().flat_map(|i| i.secrets));
    for s in all {
        if out.contains_key(&s.secret_key) {
            continue;
        }
        if s.secret_value_hidden {
            return Err(anyhow!(
                "the machine identity may not read the value of `{}` in {path}; give it read access to secret values",
                s.secret_key
            ));
        }
        if !s.secret_value.is_empty() {
            out.insert(s.secret_key, s.secret_value);
        }
    }
    Ok(out)
}

/// What a refused request said, for the error.
/// Whether Infisical's 404 says the folder does not exist, as opposed to the
/// project or the environment ("Folder with path '/x' in environment 'prod'
/// was not found.").
fn is_missing_folder(message: &str) -> bool {
    message.contains("Folder with path")
}

async fn failure(res: reqwest::Response) -> String {
    let status = res.status();
    let message = res
        .json::<ApiError>()
        .await
        .ok()
        .and_then(|e| e.message)
        .unwrap_or_default();
    if message.is_empty() {
        format!("HTTP {status}")
    } else {
        format!("HTTP {status}: {message}")
    }
}

#[async_trait]
impl Secrets for Infisical {
    async fn get(&self, factory: &str, name: &str) -> anyhow::Result<Option<String>> {
        Ok(self.folder(factory).await?.get(name).cloned())
    }

    async fn source(&self, factory: &str, name: &str) -> anyhow::Result<Option<SecretSource>> {
        Ok(self.get(factory, name).await?.map(|_| SecretSource::Infisical))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::extract::{Query, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use serde_json::{Value, json};

    use super::*;

    #[test]
    fn ofrds_own_secrets_are_in_the_root_when_factories_have_folders() {
        let config = |path: &str| Config {
            url: DEFAULT_URL.into(),
            project_id: "p".into(),
            environment: "prod".into(),
            path: path.into(),
            client_id: "id".into(),
            client_secret: "secret".into(),
        };
        assert_eq!(config("/{factory}").folder("ofr-dev"), "/ofr-dev");
        assert_eq!(config("/{factory}").folder(""), "/");
        assert_eq!(config("/shared").folder(""), "/shared");
    }

    #[derive(Default)]
    struct Stub {
        logins: AtomicUsize,
        lists: AtomicUsize,
        /// Tokens issued before this many logins are refused, as if revoked.
        revoked_below: AtomicUsize,
    }

    async fn login(State(s): State<Arc<Stub>>, Json(body): Json<Value>) -> impl IntoResponse {
        if body["clientId"] != "id" || body["clientSecret"] != "secret" {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"message": "Invalid credentials"})),
            )
                .into_response();
        }
        let n = s.logins.fetch_add(1, Ordering::SeqCst) + 1;
        Json(json!({"accessToken": format!("t{n}"), "expiresIn": 7200, "accessTokenMaxTTL": 7200, "tokenType": "Bearer"}))
            .into_response()
    }

    async fn list(
        State(s): State<Arc<Stub>>,
        headers: HeaderMap,
        Query(q): Query<HashMap<String, String>>,
    ) -> impl IntoResponse {
        let token = headers["authorization"]
            .to_str()
            .unwrap()
            .trim_start_matches("Bearer t");
        if token.parse::<usize>().unwrap() < s.revoked_below.load(Ordering::SeqCst) {
            return (StatusCode::UNAUTHORIZED, Json(json!({"message": "Token expired"}))).into_response();
        }
        s.lists.fetch_add(1, Ordering::SeqCst);
        assert_eq!(q["projectId"], "p1");
        assert_eq!(q["environment"], "prod");
        let secret = |k: &str, v: &str| json!({"secretKey": k, "secretValue": v, "secretValueHidden": false});
        match q["secretPath"].as_str() {
            "/alpha" => Json(json!({
                "secrets": [secret("TOKEN", "alpha-token"), secret("EMPTY", "")],
                "imports": [{"secretPath": "/shared", "secrets": [secret("TOKEN", "shared-token"), secret("SHARED", "s")]}],
            }))
            .into_response(),
            "/beta" => Json(json!({"secrets": [secret("TOKEN", "beta-token")]})).into_response(),
            "/hidden" => Json(json!({"secrets": [{"secretKey": "TOKEN", "secretValue": "<hidden-by-infisical>", "secretValueHidden": true}]}))
                .into_response(),
            "/gone-env" => (
                StatusCode::NOT_FOUND,
                Json(json!({"message": "Environment with slug 'prod' in project with ID p1 not found"})),
            )
                .into_response(),
            path => (
                StatusCode::NOT_FOUND,
                Json(json!({"message": format!("Folder with path '{path}' in environment 'prod' was not found.")})),
            )
                .into_response(),
        }
    }

    async fn serve(stub: Arc<Stub>) -> String {
        let app = Router::new()
            .route("/api/v1/auth/universal-auth/login", post(login))
            .route("/api/v4/secrets", get(list))
            .with_state(stub);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{addr}/")
    }

    fn config(url: String, secret: &str) -> Config {
        Config {
            url,
            project_id: "p1".into(),
            environment: "prod".into(),
            path: "/{factory}".into(),
            client_id: "id".into(),
            client_secret: secret.into(),
        }
    }

    #[tokio::test]
    async fn reads_each_factorys_own_folder_once() {
        let stub = Arc::new(Stub::default());
        let i = Infisical::new(config(serve(stub.clone()).await, "secret")).unwrap();
        assert_eq!(i.get("alpha", "TOKEN").await.unwrap().as_deref(), Some("alpha-token"));
        assert_eq!(i.get("alpha", "SHARED").await.unwrap().as_deref(), Some("s"));
        assert_eq!(i.get("alpha", "EMPTY").await.unwrap(), None);
        assert_eq!(i.get("alpha", "NOPE").await.unwrap(), None);
        assert_eq!(i.get("beta", "TOKEN").await.unwrap().as_deref(), Some("beta-token"));
        assert_eq!(i.get("beta", "SHARED").await.unwrap(), None);
        assert_eq!(i.source("beta", "TOKEN").await.unwrap(), Some(SecretSource::Infisical));
        assert_eq!(stub.logins.load(Ordering::SeqCst), 1);
        assert_eq!(
            stub.lists.load(Ordering::SeqCst),
            2,
            "one list per folder while the copy is fresh"
        );
    }

    #[tokio::test]
    async fn a_factory_without_a_folder_has_no_secrets() {
        let stub = Arc::new(Stub::default());
        let i = Infisical::new(config(serve(stub.clone()).await, "secret")).unwrap();
        assert_eq!(i.get("gamma", "TOKEN").await.unwrap(), None);
        assert_eq!(i.source("gamma", "TOKEN").await.unwrap(), None);
    }

    #[tokio::test]
    async fn logs_in_again_when_the_token_is_refused() {
        let stub = Arc::new(Stub::default());
        let i = Infisical::new(config(serve(stub.clone()).await, "secret")).unwrap();
        i.token(false).await.unwrap();
        stub.revoked_below.store(2, Ordering::SeqCst);
        assert_eq!(i.get("beta", "TOKEN").await.unwrap().as_deref(), Some("beta-token"));
        assert_eq!(stub.logins.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn explains_what_went_wrong() {
        let stub = Arc::new(Stub::default());
        let url = serve(stub.clone()).await;
        let bad = Infisical::new(config(url.clone(), "wrong")).unwrap();
        let e = format!("{:#}", bad.get("alpha", "TOKEN").await.unwrap_err());
        assert!(
            e.contains("refused the machine identity's login") && e.contains("Invalid credentials"),
            "{e}"
        );

        let i = Infisical::new(config(url, "secret")).unwrap();
        let e = format!("{:#}", i.get("gone-env", "TOKEN").await.unwrap_err());
        assert!(e.contains("/gone-env") && e.contains("Environment with slug"), "{e}");
        let e = format!("{:#}", i.get("hidden", "TOKEN").await.unwrap_err());
        assert!(e.contains("may not read the value"), "{e}");

        let gone = Infisical::new(config("http://127.0.0.1:1".into(), "secret")).unwrap();
        let e = format!("{:#}", gone.get("alpha", "TOKEN").await.unwrap_err());
        assert!(e.contains("could not reach Infisical"), "{e}");
    }
}
