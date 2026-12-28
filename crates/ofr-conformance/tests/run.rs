//! Execution conformance cases: worker runs, spawn_worker, blueprints with
//! stages, edges, gates and nested scopes, repository checkout, automations
//! started by schedules, webhooks, GitHub events and Slack events, tasks
//! that talk in the Slack thread they started in, and restart recovery.
//!
//! Each case writes a factory, runs it through ofrd's `/v1` API on a Unix
//! socket, with real Docker containers and a stub harness that speaks claude's
//! stream-json and calls ofr's MCP control server, and checks the states and
//! activity ofr produces. Each case names the spec section it covers.
//!
//! They need Docker. Without it they are skipped, unless `OFR_REQUIRE_DOCKER=1`
//! (set in CI), which makes a missing Docker a failure.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use ofr_client::{ActivityQuery, Client, TaskQuery};
use ofr_core::{
    Adapters, Forge, Harness, Integration, Mount, PullRequestCheck, PullRequestState, Runtime, RuntimeConfig,
};
use ofr_types::{
    Activity, ActivityKind, AddEntry, Answer, ChangeEntry, ChangeList, ChangePlan, CheckStart, DiagnosticSeverity,
    EndTask, EntryStatus, QuestionKind, RunState, SecretRole, SecretScope, SecretSource, SecretView, SendMessage,
    SubmitTask, Target, TaskListView, TaskView,
};

/// The image cases run in. The stub is built on the host, so the image's glibc
/// must be at least as new as the host's.
fn image() -> String {
    std::env::var("OFR_TEST_IMAGE").unwrap_or_else(|_| "ubuntu:24.04".into())
}

async fn docker_available() -> bool {
    let ok = tokio::process::Command::new("docker")
        .args(["info", "--format", "{{.ServerVersion}}"])
        .output()
        .await
        .map(|o| o.status.success())
        .unwrap_or(false);
    if !ok && std::env::var("OFR_REQUIRE_DOCKER").as_deref() == Ok("1") {
        panic!("Docker is required (OFR_REQUIRE_DOCKER=1) but not available");
    }
    if !ok {
        eprintln!("skipping: Docker is not available");
        return false;
    }
    // Pull the test image up front, so a cold cache does not add a "pulling
    // image" notice to the activity the cases expect.
    let pulled = tokio::process::Command::new("docker")
        .args(["pull", "--quiet", &image()])
        .output()
        .await
        .map(|o| o.status.success())
        .unwrap_or(false);
    assert!(pulled, "could not pull {}", image());
    true
}

/// Run `docker` with `args` and return the lines it prints, or nothing if it
/// fails or is not installed. For cleanup in `Drop`, which cannot await.
fn docker_lines(args: &[&str]) -> Vec<String> {
    std::process::Command::new("docker")
        .args(args)
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).lines().map(str::to_string).collect())
        .unwrap_or_default()
}

/// The directory a case's ofrd keeps its data in, `<dir>/data`. Dropping it
/// removes the Docker containers and networks labelled with that data dir,
/// which a stopped ofrd keeps for gated tasks and a crashed or panicking one
/// leaves behind, and then the directory.
struct DataDir(tempfile::TempDir);

impl DataDir {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn path(&self) -> &Path {
        self.0.path()
    }
}

impl Drop for DataDir {
    fn drop(&mut self) {
        let label = format!("label=ofr.daemon={}", self.path().join("data").to_string_lossy());
        let containers = docker_lines(&["ps", "-aq", "--filter", &label]);
        if !containers.is_empty() {
            let mut args = vec!["rm", "-f"];
            args.extend(containers.iter().map(String::as_str));
            docker_lines(&args);
        }
        let networks = docker_lines(&["network", "ls", "-q", "--filter", &label]);
        if !networks.is_empty() {
            let mut args = vec!["network", "rm"];
            args.extend(networks.iter().map(String::as_str));
            docker_lines(&args);
        }
    }
}

/// A container a case started by hand, removed when dropped.
struct Container(String);

impl Drop for Container {
    fn drop(&mut self) {
        docker_lines(&["rm", "-f", &self.0]);
    }
}

struct Ofrd {
    client: Client,
    /// The ingress listener's base URL, `http://127.0.0.1:<port>`.
    ingress: String,
    /// `None` once `stop` or `crash` has handed it back.
    dir: Option<DataDir>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    /// `None` once `stop` or `crash` has ended the server.
    server: Option<tokio::task::JoinHandle<Result<(), String>>>,
    data: PathBuf,
    rt: Runtime,
    /// The stub Slack Web API this ofrd's Slack integration calls.
    slack: StubSlack,
    /// The stub Linear API its Linear integration calls.
    linear: StubLinear,
}

/// An ofrd dropped without `stop` or `crash` handing its data dir back, as
/// when its case panics, halts
/// like a crash first, so nothing starts a container after its data dir is
/// cleaned up.
impl Drop for Ofrd {
    fn drop(&mut self) {
        // Not handed back by `stop` or `crash`, even if one of them panicked
        // after taking the server.
        if self.dir.is_some() {
            self.rt.halt();
            if let Some(server) = self.server.take() {
                server.abort();
            }
        }
        self.dir.take();
    }
}

impl Ofrd {
    async fn start(secrets: &[(&str, &str)]) -> Self {
        Self::start_with_login(secrets, STUB_LOGIN).await
    }

    /// `login` stands in for the Claude credentials in ofrd's environment.
    async fn start_with_login(secrets: &[(&str, &str)], login: &[(&str, &str)]) -> Self {
        Self::start_in(DataDir::new(), secrets, login).await
    }

    /// Start ofrd on the data an earlier one left in `dir`.
    async fn start_in(dir: DataDir, secrets: &[(&str, &str)], login: &[(&str, &str)]) -> Self {
        Self::start_tuned(dir, secrets, login, |_| {}).await
    }

    /// Start ofrd with some of its settings changed.
    async fn start_tuned(
        dir: DataDir,
        secrets: &[(&str, &str)],
        login: &[(&str, &str)],
        tune: impl FnOnce(&mut RuntimeConfig),
    ) -> Self {
        let data = dir.path().join("data");
        let slack = StubSlack::start().await;
        let linear = StubLinear::start().await;
        let runtime = runtime(&data, secrets, login, (&slack.url, &linear.url), tune).await;
        let rt = runtime.clone();
        let socket = dir.path().join("ofrd.sock");
        let listener = ofrd::bind_socket(&socket).await.unwrap();
        let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ingress = format!("http://{}", tcp.local_addr().unwrap());
        let ingress_listener = ofrd::Ingress {
            listener: tcp,
            url: ingress.clone(),
        };
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            ofrd::serve(runtime, listener, None, Some(ingress_listener), None, async move {
                let _ = stopped.await;
            })
            .await
            .map_err(|e| format!("{e:#}"))
        });
        Self {
            client: Client::new(&socket),
            ingress,
            dir: Some(dir),
            stop: Some(stop),
            server: Some(server),
            data,
            rt,
            slack,
            linear,
        }
    }

    /// Stop ofrd as if its process died: nothing more is recorded.
    async fn crash(mut self) -> DataDir {
        self.rt.halt();
        let server = self.server.take().unwrap();
        server.abort();
        let _ = server.await;
        self.dir.take().unwrap()
    }

    /// Stop ofrd; the returned directory keeps its data until dropped.
    async fn stop(mut self) -> DataDir {
        let _ = self.stop.take().unwrap().send(());
        // Stopping ends open activity streams too, so the server must finish.
        let done = tokio::time::timeout(Duration::from_secs(10), self.server.take().unwrap()).await;
        assert!(done.is_ok(), "ofrd did not stop within 10s");
        self.dir.take().unwrap()
    }
}

/// A Claude login for `auth.source: environment`, the same on every machine.
const STUB_LOGIN: &[(&str, &str)] = &[("CLAUDE_CODE_OAUTH_TOKEN", "stub-login")];

async fn runtime(
    data: &Path,
    secrets: &[(&str, &str)],
    login: &[(&str, &str)],
    (slack, linear): (&str, &str),
    tune: impl FnOnce(&mut RuntimeConfig),
) -> Runtime {
    let mut config = RuntimeConfig {
        default_image: image(),
        identity_key: Some(data.join("oidc-signing-key.der")),
        secrets_file: Some(data.join("secrets.json")),
        ..Default::default()
    };
    tune(&mut config);
    let store = ofr_store_sqlite::SqliteStore::open(&data.join("ofr.db"), &data.join("blobs")).unwrap();
    let runner = ofr_runner_docker::DockerRunner::connect(&data.to_string_lossy()).unwrap();
    let stub = PathBuf::from(env!("CARGO_BIN_EXE_stub-claude"));
    let claude = ofr_harness_claude_cli::ClaudeCli::find(Some(&stub)).unwrap();
    // ofrd's environment: the store the secrets adapter reads.
    let env: HashMap<String, String> = secrets
        .iter()
        .chain(login)
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    let secrets = ofr_secrets_env::EnvSecrets::from_map(env);
    Runtime::start(
        Adapters {
            store: Arc::new(store),
            secrets: Arc::new(secrets),
            runner: Arc::new(runner),
            harnesses: other_harnesses()
                .into_iter()
                .chain([(
                    ofr_harness_claude_cli::HARNESS_TYPE.to_string(),
                    Arc::new(claude) as Arc<dyn Harness>,
                )])
                .collect(),
            forges: HashMap::from([
                ("stub".to_string(), Arc::new(StubForge) as Arc<dyn Forge>),
                ("github".to_string(), Arc::new(StubGitHub) as Arc<dyn Forge>),
            ]),
            integrations: HashMap::from([
                (
                    "slack".to_string(),
                    Arc::new(ofr_integration_slack::Slack::new(slack)) as Arc<dyn Integration>,
                ),
                (
                    "linear".to_string(),
                    Arc::new(ofr_integration_linear::Linear::new(linear)) as _,
                ),
            ]),
        },
        config,
    )
    .await
    .unwrap()
}

/// The harnesses other than Claude Code, each running the stand-in that speaks
/// its protocol.
fn other_harnesses() -> HashMap<String, Arc<dyn Harness>> {
    use ofr_harness_kit::configured::Configured;
    let stub = PathBuf::from(env!("CARGO_BIN_EXE_stub-agent"));
    let agent = |kind: &str, args: &[&str]| Configured {
        kind: kind.into(),
        command: std::iter::once(stub.to_str().unwrap())
            .chain(args.iter().copied())
            .map(String::from)
            .collect(),
        mounts: vec![stub.clone()],
        login_secrets: vec!["STUB_AGENT_KEY".into()],
        hosts: vec![],
        env: Default::default(),
    };
    let acp = ofr_harness_acp::AcpAgent {
        agent: agent("stub-acp", &["acp"]),
        auth_method: None,
    };
    let uhp = ofr_harness_uhp::UhpServer {
        agent: agent("stub-uhp", &["uhp", "8765"]),
        port: 8765,
        base: Some("stub".into()),
        token_env: Some("STUB_UHP_KEY".into()),
    };
    let codex = ofr_harness_codex::Codex::find(Some(&stub)).unwrap();
    let gemini = ofr_harness_gemini::Gemini::find(Some(&stub), None).unwrap();
    let pi = ofr_harness_pi::Pi::find(Some(&stub), None).unwrap();
    HashMap::from([
        ("codex".into(), Arc::new(codex) as Arc<dyn Harness>),
        ("gemini".into(), Arc::new(gemini) as _),
        ("pi".into(), Arc::new(pi) as _),
        ("stub-acp".into(), Arc::new(ofr_harness_acp::Acp::new(acp)) as _),
        ("stub-uhp".into(), Arc::new(ofr_harness_uhp::Uhp::new(uhp)) as _),
    ])
}

/// A stand-in for Slack's Web API: a workspace with channels `#ofr` (C_OFR)
/// and `#general` (C_GEN), a user `dana` (U_DANA, dana@example.com), and
/// messages whose text is `message <ts>` unless a case sets it. It records
/// every call, as `(method, form)`.
/// One call to the stub Slack API: its method and form.
type SlackCall = (String, HashMap<String, String>);

#[derive(Clone)]
struct StubSlack {
    url: String,
    calls: Arc<std::sync::Mutex<Vec<SlackCall>>>,
    texts: Arc<std::sync::Mutex<HashMap<String, String>>>,
}

impl StubSlack {
    async fn start() -> Self {
        use axum::extract::{Form, Path as P, State};
        use serde_json::json;
        let me = Self {
            url: String::new(),
            calls: Default::default(),
            texts: Default::default(),
        };
        async fn api(
            State(me): State<StubSlack>,
            P(method): P<String>,
            Form(f): Form<HashMap<String, String>>,
        ) -> axum::Json<serde_json::Value> {
            me.calls.lock().unwrap().push((method.clone(), f.clone()));
            let text = |ts: &str| {
                me.texts
                    .lock()
                    .unwrap()
                    .get(ts)
                    .cloned()
                    .unwrap_or_else(|| format!("message {ts}"))
            };
            axum::Json(match method.as_str() {
                "conversations.list" => json!({"ok": true, "channels": [
                    {"id": "C_OFR", "name": "ofr"}, {"id": "C_GEN", "name": "general"}]}),
                "users.list" => json!({"ok": true, "members": [{"id": "U_DANA", "name": "dana"}]}),
                "users.lookupByEmail" if f.get("email").map(String::as_str) == Some("dana@example.com") => {
                    json!({"ok": true, "user": {"id": "U_DANA"}})
                }
                "users.lookupByEmail" => json!({"ok": false, "error": "users_not_found"}),
                "conversations.replies" => {
                    let ts = f.get("ts").cloned().unwrap_or_default();
                    json!({"ok": true, "messages": [{"ts": ts, "user": "U_DANA", "text": text(&ts)}]})
                }
                "chat.postMessage" | "reactions.add" => json!({"ok": true}),
                _ => json!({"ok": false, "error": "unknown_method"}),
            })
        }
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/api", l.local_addr().unwrap());
        let me = Self { url, ..me };
        let app = axum::Router::new()
            .route("/api/{method}", axum::routing::post(api))
            .with_state(me.clone());
        tokio::spawn(axum::serve(l, app).into_future());
        me
    }

    /// The calls of one method so far.
    fn calls(&self, method: &str) -> Vec<HashMap<String, String>> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _)| m == method)
            .map(|(_, f)| f.clone())
            .collect()
    }

    /// Wait until a call of `method` satisfies `want`.
    async fn wait_for(&self, method: &str, want: impl Fn(&HashMap<String, String>) -> bool) -> HashMap<String, String> {
        for _ in 0..200 {
            if let Some(c) = self.calls(method).into_iter().find(|c| want(c)) {
                return c;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("no such {method} call; calls: {:#?}", self.calls.lock().unwrap());
    }
}

/// A stand-in for Linear's API: every issue is in a project that links to
/// github.com/acme/app, and starts as Todo. The user `dana` is a person and
/// `ofr` the app. It records what each mutation is called with.
#[derive(Clone)]
struct StubLinear {
    url: String,
    /// The mutation's name and variables, in order.
    calls: Arc<std::sync::Mutex<Vec<(String, serde_json::Value)>>>,
    /// The type of the issues' status.
    status: Arc<std::sync::Mutex<String>>,
    /// The API does not answer.
    down: Arc<std::sync::atomic::AtomicBool>,
}

impl StubLinear {
    async fn start() -> Self {
        use axum::extract::State;
        use axum::routing::post;
        use serde_json::{Value, json};
        async fn token(body: String) -> axum::Json<Value> {
            assert!(body.contains("client_secret=linear-client-123"), "{body}");
            axum::Json(json!({"access_token": "lin-token"}))
        }
        async fn graphql(State(me): State<StubLinear>, axum::Json(q): axum::Json<Value>) -> axum::Json<Value> {
            let (query, vars) = (q["query"].as_str().unwrap(), &q["variables"]);
            if me.down.load(std::sync::atomic::Ordering::SeqCst) {
                return axum::Json(json!({"errors": [{"message": "down"}]}));
            }
            let Some(mutation) = query.strip_prefix("mutation(") else {
                return axum::Json(json!({"data": if query.contains("user(") {
                    json!({"user": {"app": vars["id"] == "ofr"}})
                } else {
                    json!({"issue": {
                        "comments": {"nodes": [{"id": "c0", "body": "seen on Firefox", "createdAt": "1"}]},
                        "project": {"externalLinks": {"nodes": [{"url": "https://github.com/acme/app"}]}},
                        "state": {"type": *me.status.lock().unwrap()},
                        "team": {"states": {"nodes": [
                            {"id": "s-doing", "type": "started", "position": 1},
                            {"id": "s-done", "type": "completed", "position": 2}]}},
                    }})
                }}));
            };
            let name = mutation.split("{ ").nth(1).unwrap().split('(').next().unwrap();
            let mut calls = me.calls.lock().unwrap();
            let exists = calls
                .iter()
                .any(|(n, v)| n == "commentCreate" && v["input"]["id"] == vars["id"]);
            if name == "commentUpdate" && !exists {
                return axum::Json(json!({"errors": [{"message": "Entity not found"}]}));
            }
            match vars["input"]["stateId"].as_str() {
                Some("s-doing") => *me.status.lock().unwrap() = "started".into(),
                Some("s-done") => *me.status.lock().unwrap() = "completed".into(),
                _ => {}
            }
            calls.push((name.to_string(), vars.clone()));
            axum::Json(json!({"data": {name: {"success": true}}}))
        }
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let me = Self {
            url: format!("http://{}", l.local_addr().unwrap()),
            calls: Default::default(),
            status: Arc::new(std::sync::Mutex::new("unstarted".into())),
            down: Default::default(),
        };
        let app = axum::Router::new()
            .route("/oauth/token", post(token))
            .route("/graphql", post(graphql))
            .with_state(me.clone());
        tokio::spawn(axum::serve(l, app).into_future());
        me
    }

    /// Wait until a mutation is called with an input that satisfies `want`.
    async fn wait_for(&self, name: &str, want: impl Fn(&serde_json::Value) -> bool) -> serde_json::Value {
        for _ in 0..200 {
            let calls = self.calls.lock().unwrap().clone();
            if let Some((_, v)) = calls.iter().find(|(n, v)| n == name && want(&v["input"])) {
                return v.clone();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("no such {name} call; calls: {:#?}", self.calls.lock().unwrap());
    }
}

/// A code forge that serves bare repositories from a host directory, mounted
/// read-only at `/forge`: `acme/app` and `acme/docs`, each with a README.
struct StubForge;

impl StubForge {
    fn root() -> &'static Path {
        static ROOT: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
        ROOT.get_or_init(|| {
            let root = tempfile::tempdir().unwrap().keep();
            let git = |dir: &Path, args: &[&str]| {
                let out = std::process::Command::new("git")
                    .args(["-c", "user.name=stub", "-c", "user.email=stub@example.com"])
                    .args(args)
                    .current_dir(dir)
                    .output()
                    .unwrap();
                assert!(
                    out.status.success(),
                    "git {args:?}: {}",
                    String::from_utf8_lossy(&out.stderr)
                );
            };
            for name in ["app", "docs"] {
                let work = root.join("work").join(name);
                std::fs::create_dir_all(&work).unwrap();
                git(&work, &["init", "-q", "-b", "main"]);
                std::fs::write(work.join("README.md"), format!("{name} readme\n")).unwrap();
                git(&work, &["add", "README.md"]);
                git(&work, &["commit", "-q", "-m", "first"]);
                if name == "app" {
                    // A second commit, so a benchmark can pin the first.
                    std::fs::write(work.join("CHANGELOG.md"), "second\n").unwrap();
                    git(&work, &["add", "CHANGELOG.md"]);
                    git(&work, &["commit", "-q", "-m", "second"]);
                }
                let bare = root.join("acme").join(format!("{name}.git"));
                std::fs::create_dir_all(bare.parent().unwrap()).unwrap();
                git(
                    &root,
                    &[
                        "clone",
                        "-q",
                        "--bare",
                        &work.to_string_lossy(),
                        &bare.to_string_lossy(),
                    ],
                );
            }
            std::fs::write(root.join("gitconfig"), "[safe]\n\tdirectory = *\n").unwrap();
            // Readable by the agent user in the sandbox.
            let out = std::process::Command::new("chmod")
                .args(["-R", "a+rX"])
                .arg(&root)
                .output()
                .unwrap();
            assert!(out.status.success());
            root
        })
    }
}

impl StubForge {
    /// A repository of its own, with these files in its first commit. Returns its checkout.
    fn repository(name: &str, files: &[(&str, String)]) -> PathBuf {
        let root = Self::root();
        let work = root.join("work").join(name);
        for (path, text) in files {
            let p = work.join(path);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, text).unwrap();
        }
        let script = "cd \"$1\" && git init -q -b main && git add -A \
                      && git -c user.name=stub -c user.email=stub@example.com commit -q -m first \
                      && git clone -q --bare . \"$2\" && chmod -R a+rX . \"$2\"";
        let out = std::process::Command::new("sh")
            .args(["-c", script, "sh"])
            .args([&work, &root.join("acme").join(format!("{name}.git"))])
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        work
    }

    /// A stub repository's commits, oldest first.
    fn commits(name: &str) -> Vec<String> {
        let out = std::process::Command::new("git")
            .args(["rev-list", "--reverse", "HEAD"])
            .current_dir(Self::root().join("work").join(name))
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).lines().map(String::from).collect()
    }
}

/// The stub forge's pull requests by URL; one not listed does not exist.
static PULLS: std::sync::Mutex<Vec<(String, PullRequestState)>> = std::sync::Mutex::new(Vec::new());

/// Set a stub pull request's state; returns its URL.
fn pull(number: u32, state: PullRequestState) -> String {
    let url = format!("https://forge.example/acme/app/pull/{number}");
    let mut pulls = PULLS.lock().unwrap();
    pulls.retain(|(u, _)| *u != url);
    pulls.push((url.clone(), state));
    url
}

fn merged(commit: &str) -> PullRequestState {
    PullRequestState::Merged {
        branch: "main".into(),
        commit: commit.into(),
    }
}

#[async_trait::async_trait]
impl Forge for StubForge {
    fn pull_request(&self, url: &str) -> Option<String> {
        url.starts_with("https://forge.example/").then(|| url.to_string())
    }
    async fn check_pull_request(
        &self,
        url: &str,
        _token: Option<&str>,
        _tag: Option<&str>,
    ) -> anyhow::Result<Option<PullRequestCheck>> {
        let pulls = PULLS.lock().unwrap();
        let (_, state) = pulls
            .iter()
            .find(|(u, _)| u == url)
            .ok_or_else(|| anyhow::anyhow!("no such pull request"))?;
        Ok(Some(PullRequestCheck {
            state: state.clone(),
            tag: None,
        }))
    }
    fn clone_url(&self, owner: &str, name: &str) -> String {
        format!("file:///forge/{owner}/{name}.git")
    }
    fn clone_env(&self, _token: Option<&str>) -> Vec<(String, String)> {
        // The mounted repositories belong to another user. A local clone's
        // upload-pack drops GIT_CONFIG_COUNT, so this goes in a global config.
        vec![("GIT_CONFIG_GLOBAL".into(), "/forge/gitconfig".into())]
    }
    fn mounts(&self) -> Vec<Mount> {
        vec![Mount {
            host: Self::root().to_path_buf(),
            container: "/forge".into(),
            read_only: true,
        }]
    }
}

/// A stand-in for github.com: repositories in a directory of this process,
/// read by ofrd itself. The owner `private` needs the token `gh-token-123`.
struct StubGitHub;

impl StubGitHub {
    fn root() -> &'static Path {
        static ROOT: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
        ROOT.get_or_init(|| tempfile::tempdir().unwrap().keep())
    }

    fn git(repo: &str, args: &[&str]) -> String {
        let dir = Self::root().join(format!("{repo}.git"));
        std::fs::create_dir_all(&dir).unwrap();
        let out = std::process::Command::new("git")
            .args(["-c", "user.name=stub", "-c", "user.email=stub@example.com"])
            .args(args)
            .current_dir(&dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    /// Commit the files of `from` as `folder` of `repo`, on the branch it is
    /// at, and return the commit.
    fn push(repo: &str, folder: &str, from: &Path) -> String {
        let dir = Self::root().join(format!("{repo}.git"));
        if !dir.join(".git").exists() {
            Self::git(repo, &["init", "-q", "-b", "trunk"]);
        }
        let to = dir.join(folder);
        if !folder.is_empty() {
            let _ = std::fs::remove_dir_all(&to);
        }
        std::fs::create_dir_all(&to).unwrap();
        let copied = std::process::Command::new("cp")
            .args(["-a", &format!("{}/.", from.display())])
            .arg(&to)
            .status()
            .unwrap();
        assert!(copied.success());
        Self::git(repo, &["add", "-A"]);
        Self::git(repo, &["commit", "-q", "-m", "change"]);
        Self::git(repo, &["rev-parse", "HEAD"])
    }
}

impl Forge for StubGitHub {
    fn clone_url(&self, owner: &str, name: &str) -> String {
        format!("file://{}/{owner}/{name}.git", Self::root().display())
    }
    fn token_secret(&self) -> Option<&str> {
        Some("GITHUB_TOKEN")
    }
    fn clone_env(&self, token: Option<&str>) -> Vec<(String, String)> {
        let private = format!(
            "url.file:///not-allowed/.insteadOf=file://{}/private/",
            Self::root().display()
        );
        match token {
            Some("gh-token-123") => vec![],
            _ => vec![("GIT_CONFIG_PARAMETERS".into(), format!("'{private}'"))],
        }
    }
}

/// The test image with git, which checkout needs.
async fn git_image() -> String {
    static IMAGE: tokio::sync::OnceCell<String> = tokio::sync::OnceCell::const_new();
    IMAGE
        .get_or_init(|| async {
            let tag = "ofr-test-git:latest".to_string();
            let dockerfile = format!(
                "FROM {}\nRUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*\n",
                image()
            );
            let mut child = tokio::process::Command::new("docker")
                .args(["build", "--quiet", "-t", &tag, "-"])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            use tokio::io::AsyncWriteExt;
            let mut stdin = child.stdin.take().unwrap();
            stdin.write_all(dockerfile.as_bytes()).await.unwrap();
            drop(stdin);
            let out = child.wait_with_output().await.unwrap();
            assert!(out.status.success(), "could not build {tag}: {}", String::from_utf8_lossy(&out.stderr));
            tag
        })
        .await
        .clone()
}

/// Write a factory tree from (path, contents) pairs.
fn factory(files: &[(&str, String)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (path, text) in files {
        let p = dir.path().join(path);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, text).unwrap();
    }
    dir
}

fn manifest(extra: &str) -> String {
    format!(
        "schemaVersion: \"0.1\"\nname: case\nrepositories: []\nworkerDefaults:\n  model: stub-model\n  runner: box\n{extra}"
    )
}

fn runner(extra: &str) -> String {
    format!(
        "platform:\n  os: linux\n  linux:\n    dockerImage: {}\n{extra}",
        image()
    )
}

fn worker(front: &str, body: &str) -> String {
    format!("---\n{front}\n---\n{body}\n")
}

/// The usual factory: a foreman and a helper, no blueprint.
fn basic(extra_manifest: &str, helper_front: &str) -> tempfile::TempDir {
    factory(&[
        ("factory.yaml", manifest(extra_manifest)),
        (
            "runners/box.yaml",
            runner("setupCommands:\n  - echo set up > /tmp/setup.txt\n"),
        ),
        (
            "workers/foreman/worker.md",
            worker("workerRole: foreman", "You are the foreman."),
        ),
        ("workers/helper/worker.md", worker(helper_front, "You are the helper.")),
    ])
}

async fn submit(client: &Client, dir: &Path, worker: Option<&str>, prompt: &str) -> TaskView {
    let f = client.add_factory(&dir.to_string_lossy()).await.unwrap();
    client
        .submit(
            &f.name,
            &SubmitTask {
                target: Target {
                    worker: worker.map(String::from),
                    stage: None,
                },
                prompt: prompt.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap()
}

/// All activity of a task, until its root run ends. A conversation waiting
/// for your turn is ended, as a person who has nothing to add would, and a
/// run that was cut off or could not start is not tried again.
async fn finish(client: &Client, task: &TaskView) -> (TaskView, Vec<Activity>) {
    let root = task.runs[0].id;
    let mut stream = Box::pin(
        client
            .activity(&ActivityQuery {
                task: Some(task.id.to_string()),
                ..Default::default()
            })
            .await
            .unwrap(),
    );
    let mut seen = vec![];
    let deadline = tokio::time::sleep(Duration::from_secs(180));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            item = stream.next() => {
                let a = item.expect("stream ended").unwrap();
                let done = matches!(&a.kind, ActivityKind::RunState { state, .. } if state.is_final())
                    && a.run == Some(root);
                if let ActivityKind::YourTurn { question, .. } = &a.kind {
                    let id = task.id.to_string();
                    let open = client.task(&id).await.unwrap().questions.iter().any(|q| q.id == *question && q.is_open());
                    if open {
                        let _ = client.end_task(&id, &EndTask::default()).await;
                    }
                }
                if let ActivityKind::RetryAsked { question, .. } = &a.kind {
                    let _ = client.answer_question(&task.id.to_string(), *question, &choose("stop", "")).await;
                }
                seen.push(a);
                if done { break; }
            }
            _ = &mut deadline => panic!("task did not finish; activity so far: {seen:#?}"),
        }
    }
    // The task row is written just after the root run's final state.
    for _ in 0..50 {
        let t = client.task(&task.id.to_string()).await.unwrap();
        if t.state.is_final() {
            return (t, seen);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("task row never reached a final state");
}

/// One of a question's answers, with a comment.
fn choose(choice: &str, comment: &str) -> Answer {
    Answer {
        answer: comment.into(),
        choice: Some(choice.into()),
        limit_usd: None,
        by: None,
    }
}

fn messages(activity: &[Activity]) -> Vec<String> {
    activity
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::Message { text, .. } => Some(text.clone()),
            _ => None,
        })
        .collect()
}

fn kinds(activity: &[Activity]) -> Vec<String> {
    activity
        .iter()
        .map(|a| match &a.kind {
            ActivityKind::RunState { state, .. } => format!("run_state:{state}"),
            other => serde_json::to_value(other).unwrap()["kind"]
                .as_str()
                .unwrap()
                .to_string(),
        })
        .collect()
}

/// §5.4 manual trigger aimed at a worker; §5.5 setup commands run before the
/// agent; the run is one harness session in its own sandbox, as a non-root user.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_run_succeeds_in_its_own_sandbox() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let task = submit(
        &ofrd.client,
        f.path(),
        Some("helper"),
        "say: hello\nfile: /tmp/setup.txt\nwhoami",
    )
    .await;
    assert_eq!(task.state, RunState::Queued);
    let (task, activity) = finish(&ofrd.client, &task).await;

    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(task.runs.len(), 1);
    assert_eq!(task.runs[0].worker, "helper");
    assert_eq!(task.runs[0].result.as_deref(), Some("agent"));
    assert_eq!(
        kinds(&activity),
        [
            "task_submitted",
            "run_state:QUEUED",
            "run_state:INPROGRESS",
            "sandbox_ready",
            "setup_command",
            "harness_started",
            "message",
            "message",
            "message",
            "result",
            "run_state:SUCCEEDED"
        ]
    );
    assert_eq!(messages(&activity), ["hello", "set up\n", "agent"]);
    // The sequence numbers only grow.
    assert!(activity.windows(2).all(|w| w[0].seq < w[1].seq));
    // The raw harness output is kept as a blob.
    let blob = ofrd
        .data
        .join("blobs/runs")
        .join(task.runs[0].id.to_string())
        .join("harness.jsonl");
    assert!(std::fs::read_to_string(blob).unwrap().contains("\"type\":\"result\""));
    ofrd.stop().await;
}

/// §5.2 spawnableBy: without a blueprint the foreman spawns workers as child
/// runs through ofr's control server, and spawnableBy decides who may.
#[tokio::test(flavor = "multi_thread")]
async fn spawn_worker_follows_spawnable_by() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = factory(&[
        ("factory.yaml", manifest("")),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        (
            "workers/helper/worker.md",
            worker("description: default spawnableBy", "Helper."),
        ),
        (
            "workers/closed/worker.md",
            worker("spawnableBy: []", "Nobody spawns me."),
        ),
        (
            "workers/open/worker.md",
            worker("spawnableBy: [helper]", "Helper spawns me."),
        ),
    ]);
    let script = "spawn: helper: say: from the child;spawn: open: say: grandchild\nspawn: closed: say: never";
    let task = submit(&ofrd.client, f.path(), None, script).await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");

    // foreman → helper → open; `closed` never ran.
    let workers: Vec<&str> = task.runs.iter().map(|r| r.worker.as_str()).collect();
    assert_eq!(workers, ["foreman", "helper", "open"]);
    let foreman = task.runs[0].id;
    let helper = &task.runs[1];
    assert_eq!(helper.parent, Some(foreman));
    assert_eq!(task.runs[2].parent, Some(helper.id));
    assert!(task.runs.iter().all(|r| r.state == RunState::Succeeded));

    let results: Vec<(String, bool)> = activity
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::ToolResult { output, is_error, .. } if a.run == Some(foreman) => {
                Some((output.clone(), *is_error))
            }
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 2, "{results:?}");
    assert_eq!(results[0], ("grandchild".to_string(), false));
    assert!(results[1].1);
    assert!(
        results[1].0.contains("`foreman` may not spawn `closed`"),
        "{}",
        results[1].0
    );
    assert!(results[1].0.contains("§5.2"));
    ofrd.stop().await;
}

/// A worker other than the foreman may not spawn a worker whose spawnableBy is
/// omitted (§5.2: omitted means only the foreman).
#[tokio::test(flavor = "multi_thread")]
async fn omitted_spawnable_by_means_only_the_foreman() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "spawn: helper: say: me again").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    assert_eq!(task.runs.len(), 1);
    assert!(
        task.runs[0]
            .result
            .as_deref()
            .unwrap()
            .contains("only the foreman `foreman`")
    );
    ofrd.stop().await;
}

/// §5.1 secrets: only the names a run spec lists reach the sandbox, and their
/// values never appear in activity.
#[tokio::test(flavor = "multi_thread")]
async fn only_declared_secrets_reach_a_run_and_are_redacted() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[("DEPLOY_TOKEN", "tok-1234567890"), ("OTHER_TOKEN", "other-0987654321")]).await;
    let f = basic("secrets: [DEPLOY_TOKEN, OTHER_TOKEN]\n", "secrets: [DEPLOY_TOKEN]");
    let task = submit(
        &ofrd.client,
        f.path(),
        Some("helper"),
        "env: DEPLOY_TOKEN\nenv: OTHER_TOKEN",
    )
    .await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded);
    assert_eq!(messages(&activity), ["DEPLOY_TOKEN=[redacted]", "OTHER_TOKEN is unset"]);
    let all = serde_json::to_string(&activity).unwrap();
    assert!(!all.contains("tok-1234567890"));
    ofrd.stop().await;
}

/// A secret the run spec lists but ofrd has no value for: the run cannot start.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_secret_is_an_error() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("secrets: [DEPLOY_TOKEN]\n", "secrets: [DEPLOY_TOKEN]");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Error);
    assert!(
        task.runs[0]
            .reason
            .as_deref()
            .unwrap()
            .contains("secret `DEPLOY_TOKEN` has no value")
    );
    ofrd.stop().await;
}

/// §4 MCP servers: the run's resolved map is what the agent sees, with ofr's
/// control server added under its reserved name and `${NAME}` expanded from
/// the run's secrets. Each level's map replaces the one above it:
/// factory → workerDefaults → worker.
#[tokio::test(flavor = "multi_thread")]
async fn the_agent_sees_the_resolved_mcp_servers() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[("API_KEY", "key-abcdefgh")]).await;
    let f = factory(&[
        (
            "factory.yaml",
            "schemaVersion: \"0.1\"\nname: case\nrepositories: []\nsecrets: [API_KEY]\n\
             mcpServers:\n  everywhere: {url: \"https://everywhere.example/mcp\"}\n\
             workerDefaults:\n  model: stub-model\n  runner: box\n  secrets: [API_KEY]\n\
             \x20 mcpServers:\n    inherited: {url: \"https://inherited.example/mcp\"}\n"
                .into(),
        ),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        (
            "workers/helper/worker.md",
            worker(
                "mcpServers:\n  own:\n    url: https://own.example/sse\n    headers: {Authorization: \"Bearer ${API_KEY}\"}",
                "Helper.",
            ),
        ),
    ]);
    let task = submit(&ofrd.client, f.path(), Some("helper"), "file: /ofr/mcp.json").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded);
    // The result is the file as the agent read it; activity redacts the key, the file has it.
    let config: serde_json::Value = serde_json::from_str(task.runs[0].result.as_deref().unwrap()).unwrap();
    let servers = config["mcpServers"].as_object().unwrap();
    let mut names: Vec<&String> = servers.keys().collect();
    names.sort();
    assert_eq!(names, ["ofr", "own"]);
    assert_eq!(servers["own"]["type"], "sse");
    assert_eq!(servers["ofr"]["type"], "http");

    // The foreman declares none, so workerDefaults' map replaces the factory's.
    let task = submit(&ofrd.client, f.path(), None, "file: /ofr/mcp.json").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    let config: serde_json::Value = serde_json::from_str(task.runs[0].result.as_deref().unwrap()).unwrap();
    let mut names: Vec<&String> = config["mcpServers"].as_object().unwrap().keys().collect();
    names.sort();
    assert_eq!(names, ["inherited", "ofr"]);
    ofrd.stop().await;
}

const CLOUD: &str = "cloudProviders:\n  aws:\n    roleArn: arn:aws:iam::123456789012:role/deploy\n  \
gcp:\n    projectNumber: \"42\"\n    workloadIdentityFederationPoolId: pool\n    \
workloadIdentityFederationProviderId: ofr\n";

/// AWS only trusts a public HTTPS issuer, so a run that asks for cloud
/// identity while ofrd has no HTTPS ingress_url fails closed.
#[tokio::test(flavor = "multi_thread")]
async fn cloud_identity_needs_an_https_issuer() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic(CLOUD, "description: helps");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Error);
    assert!(task.runs[0].reason.as_deref().unwrap().contains("HTTPS issuer URL"));
    assert!(!kinds(&activity).contains(&"sandbox_ready".to_string()));
    ofrd.stop().await;
}

/// GET a path on ofrd's ingress; returns the status and JSON answer.
async fn ingress_get(ofrd: &Ofrd, path: &str) -> (u16, serde_json::Value) {
    use http_body_util::BodyExt;
    let addr = ofrd.ingress.trim_start_matches("http://").to_string();
    let stream = tokio::net::TcpStream::connect(&addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(conn);
    let req = hyper::Request::get(format!("{}{path}", ofrd.ingress))
        .header("host", addr.as_str())
        .body(http_body_util::Empty::<bytes::Bytes>::new())
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status().as_u16();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

fn jwt_part(token: &str, i: usize) -> serde_json::Value {
    use base64::Engine;
    let part = token.trim().split('.').nth(i).unwrap();
    serde_json::from_slice(&base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(part).unwrap()).unwrap()
}

/// Cloud identity: ofrd publishes its OIDC documents on the ingress, and a
/// run gets Warp's AWS and GCP variables, a GCP credential file and tokens
/// for each audience, signed with the published key, whose subject names
/// the factory and worker.
#[tokio::test(flavor = "multi_thread")]
async fn cloud_identity_gives_runs_aws_and_gcp_credentials() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, |c| {
        c.ingress_url = Some("https://ofr.example.com".into());
    })
    .await;
    let (status, discovery) = ingress_get(&ofrd, "/oidc/.well-known/openid-configuration").await;
    assert_eq!(status, 200);
    assert_eq!(discovery["issuer"], "https://ofr.example.com/oidc");
    assert_eq!(discovery["jwks_uri"], "https://ofr.example.com/oidc/jwks.json");
    let (status, jwks) = ingress_get(&ofrd, "/oidc/jwks.json").await;
    assert_eq!(status, 200);
    let kid = jwks["keys"][0]["kid"].as_str().unwrap().to_string();

    let f = basic(CLOUD, "description: helps");
    let script = "env: AWS_ROLE_ARN\nenv: AWS_ROLE_SESSION_NAME\nenv: GOOGLE_APPLICATION_CREDENTIALS\n\
                  env: CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE\nfile: /run/ofr/identity/aws-token\n\
                  file: /run/ofr/identity/gcp-token\nfile: /run/ofr/identity/gcp-credentials.json";
    let task = submit(&ofrd.client, f.path(), Some("helper"), script).await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    let said = messages(&activity);
    let run = task.runs[0].id;
    assert_eq!(said[0], "AWS_ROLE_ARN=arn:aws:iam::123456789012:role/deploy");
    assert_eq!(said[1], format!("AWS_ROLE_SESSION_NAME=ofr-{}", run.short()));
    assert_eq!(
        said[2],
        "GOOGLE_APPLICATION_CREDENTIALS=/run/ofr/identity/gcp-credentials.json"
    );
    assert_eq!(
        said[3],
        "CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE=/run/ofr/identity/gcp-credentials.json"
    );
    let gcp_aud = "//iam.googleapis.com/projects/42/locations/global/workloadIdentityPools/pool/providers/ofr";
    for (token, aud) in [(&said[4], "sts.amazonaws.com"), (&said[5], gcp_aud)] {
        assert_eq!(jwt_part(token, 0)["kid"], kid.as_str());
        let claims = jwt_part(token, 1);
        assert_eq!(claims["iss"], "https://ofr.example.com/oidc");
        assert_eq!(claims["sub"], "factory:case:worker:helper");
        assert_eq!(claims["aud"], aud);
        assert_eq!(claims["run_id"], run.to_string());
    }
    let creds: serde_json::Value = serde_json::from_str(&said[6]).unwrap();
    assert_eq!(creds["type"], "external_account");
    assert_eq!(creds["audience"], gcp_aud);
    assert_eq!(creds["credential_source"]["file"], "/run/ofr/identity/gcp-token");

    // `ofr identity` reads the same.
    let id = ofrd.client.factory_identity("case").await.unwrap();
    assert_eq!(id.issuer.as_deref(), Some("https://ofr.example.com/oidc"));
    assert_eq!(
        id.subjects,
        ["factory:case:worker:foreman", "factory:case:worker:helper"]
    );
    assert_eq!(id.jwks, jwks);
    ofrd.stop().await;
}

/// An HTTP server on the host that answers every request with 200, standing
/// in for a host a network policy allows. Returns its port.
async fn upstream() -> u16 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = l.accept().await {
            tokio::spawn(async move {
                let mut buf = vec![0; 4096];
                let _ = s.read(&mut buf).await;
                let _ = s
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                    .await;
            });
        }
    });
    port
}

fn blocked_hosts(activity: &[Activity], run: ofr_types::RunId) -> Vec<String> {
    activity
        .iter()
        .filter(|a| a.run == Some(run))
        .filter_map(|a| match &a.kind {
            ActivityKind::EgressBlocked { host } => Some(host.clone()),
            _ => None,
        })
        .collect()
}

async fn networks_gone(filter: &str) -> bool {
    for _ in 0..100 {
        let ls = tokio::process::Command::new("docker")
            .args(["network", "ls", "-q", "--filter", filter])
            .output()
            .await
            .unwrap();
        if String::from_utf8_lossy(&ls.stdout).trim().is_empty() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// §5.1, §4: `{}` denies all non-platform egress, and a worker's policy
/// replaces the factory's. Refused hosts are reported once per run, direct
/// connections have no route, and the control server stays reachable.
#[tokio::test(flavor = "multi_thread")]
async fn network_policy_limits_egress() {
    if !docker_available().await {
        return;
    }
    let port = upstream().await;
    let ofrd = Ofrd::start(&[]).await;
    let f = basic(
        "networkPolicy: {}\n",
        "description: helps\nnetworkPolicy:\n  allowedHosts: [127.0.0.1]",
    );
    let allowed = format!("http://127.0.0.1:{port}/");
    let script = format!(
        "fetch: {allowed}\nfetch: http://Blocked.example/\nfetch: http://blocked.example/again\n\
         connect: 1.1.1.1:80\nspawn: helper: fetch: {allowed}\nsay: done"
    );
    let task = submit(&ofrd.client, f.path(), None, &script).await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    // The foreman goes on when its helper fails to start, such as when Docker
    // has no subnet left for the helper's network: say why, not just that the
    // helper's fetch is missing.
    let helper = task.runs.iter().find(|r| r.worker == "helper").unwrap();
    assert_eq!(helper.state, RunState::Succeeded, "helper: {:?}", helper.reason);
    let said = messages(&activity);
    let refused = |host: &str| format!("403 ofr: egress to {host} is blocked by networkPolicy");
    assert!(
        said.contains(&format!("fetch {allowed}: {}", refused("127.0.0.1"))),
        "{said:#?}"
    );
    assert!(
        said.contains(&format!(
            "fetch http://Blocked.example/: {}",
            refused("blocked.example")
        )),
        "{said:#?}"
    );
    assert!(said.contains(&"connect 1.1.1.1:80: failed".to_string()), "{said:#?}");
    // The helper's own policy replaced the factory's.
    assert!(said.contains(&format!("fetch {allowed}: 200")), "{said:#?}");
    let foreman = task.runs[0].id;
    assert_eq!(blocked_hosts(&activity, foreman), ["127.0.0.1", "blocked.example"]);
    assert!(blocked_hosts(&activity, helper.id).is_empty());
    assert!(
        networks_gone(&format!("label=ofr.task={}", task.id)).await,
        "the runs' networks were not removed"
    );
    ofrd.stop().await;
}

/// A policy with only `deniedHosts` allows every other host (Warp's reading).
#[tokio::test(flavor = "multi_thread")]
async fn denied_hosts_alone_allow_the_rest() {
    if !docker_available().await {
        return;
    }
    let port = upstream().await;
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("networkPolicy:\n  deniedHosts: [127.0.0.1]\n", "description: helps");
    let script = format!("fetch: http://127.0.0.1:{port}/\nfetch: http://localhost:{port}/");
    let task = submit(&ofrd.client, f.path(), Some("helper"), &script).await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    let said = messages(&activity);
    assert!(
        said[0].starts_with(&format!("fetch http://127.0.0.1:{port}/: 403")),
        "{said:#?}"
    );
    assert_eq!(said[1], format!("fetch http://localhost:{port}/: 200"));
    ofrd.stop().await;
}

/// A policy run's proxy comes back with ofrd: a conversation that waited
/// across a restart still reaches what its policy allows, and nothing else.
#[tokio::test(flavor = "multi_thread")]
async fn network_policy_survives_a_restart() {
    if !docker_available().await {
        return;
    }
    let port = upstream().await;
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("networkPolicy:\n  allowedHosts: [127.0.0.1]\n", "description: helps");
    let allowed = format!("http://127.0.0.1:{port}/");
    let task = submit(&ofrd.client, f.path(), None, &format!("fetch: {allowed}")).await;
    let id = task.id.to_string();
    next_turn(&ofrd.client, &task, 0).await;
    let dir = ofrd.stop().await;

    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    c.send_message(
        &id,
        &say(&format!(
            "fetch: {allowed}\nfetch: http://other.example/\nend: wrapped up"
        )),
    )
    .await
    .unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    let said = messages(&activity);
    assert!(said.contains(&format!("fetch {allowed}: 200")), "{said:#?}");
    assert!(
        said.iter().any(|m| m.starts_with("fetch http://other.example/: 403")),
        "{said:#?}"
    );
    ofrd.stop().await;
}

/// A factory whose one runner uses `image` and the registry credential `REG`.
fn private_image_factory(image: &str) -> tempfile::TempDir {
    factory(&[
        ("factory.yaml", manifest("")),
        (
            "runners/box.yaml",
            format!(
                "platform:\n  os: linux\n  linux:\n    dockerImage: {image}\n    registryCredentialSecretName: REG\n"
            ),
        ),
        (
            "workers/foreman/worker.md",
            worker("workerRole: foreman", "You are the foreman."),
        ),
        (
            "workers/helper/worker.md",
            worker("description: helps", "You are the helper."),
        ),
    ])
}

async fn docker(args: &[&str]) -> std::process::Output {
    tokio::process::Command::new("docker")
        .args(args)
        .output()
        .await
        .unwrap()
}

/// A registry on the host that needs the user `ofr` and password `ofr-pass`,
/// holding the test image as `<registry>/ofr-private:case`, which is not in
/// the local image cache. Returns the registry address and its container.
async fn private_registry() -> (String, Container, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    // bcrypt of `ofr-pass`.
    std::fs::write(
        dir.path().join("htpasswd"),
        "ofr:$2b$05$vaQiNZ6f8oRfFgBKp8UM2.rTizPAbTb0MONzsT5RGrICpWT46VtP.\n",
    )
    .unwrap();
    let mount = format!("{}:/auth:ro", dir.path().display());
    let out = docker(&[
        "run",
        "-d",
        "-p",
        "127.0.0.1::5000",
        "-v",
        &mount,
        "-e",
        "REGISTRY_AUTH=htpasswd",
        "-e",
        "REGISTRY_AUTH_HTPASSWD_REALM=ofr",
        "-e",
        "REGISTRY_AUTH_HTPASSWD_PATH=/auth/htpasswd",
        "registry:2",
    ])
    .await;
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    let container = Container(String::from_utf8_lossy(&out.stdout).trim().to_string());
    let port = docker(&["port", &container.0, "5000/tcp"]).await;
    let addr = String::from_utf8_lossy(&port.stdout)
        .lines()
        .next()
        .unwrap()
        .trim()
        .to_string();
    let addr = addr.replace("0.0.0.0", "127.0.0.1");
    let config = dir.path().join("docker-config");
    let config = config.to_str().unwrap();
    let tag = format!("{addr}/ofr-private:case");
    let mut ready = false;
    for _ in 0..50 {
        let login = tokio::process::Command::new("docker")
            .args(["--config", config, "login", &addr, "-u", "ofr", "--password-stdin"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let mut login = login;
        use tokio::io::AsyncWriteExt;
        login.stdin.take().unwrap().write_all(b"ofr-pass").await.unwrap();
        if login.wait().await.unwrap().success() {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(ready, "could not log in to the test registry");
    assert!(docker(&["tag", &image(), &tag]).await.status.success());
    let push = docker(&["--config", config, "push", &tag]).await;
    assert!(push.status.success(), "{}", String::from_utf8_lossy(&push.stderr));
    assert!(docker(&["rmi", &tag]).await.status.success());
    (addr, container, dir)
}

/// §5.5 `registryCredentialSecretName`: ofrd pulls a runner's private image
/// with the named secret, a Docker config JSON (ofr's choice), and a wrong
/// password or a credential for another registry ends the run as ERROR.
#[tokio::test(flavor = "multi_thread")]
async fn private_runner_images_are_pulled_with_their_credential() {
    if !docker_available().await {
        return;
    }
    let (addr, registry, _dir) = private_registry().await;
    let image = format!("{addr}/ofr-private:case");
    let creds = |password: &str| {
        serde_json::json!({"auths": {addr.clone(): {"username": "ofr", "password": password}}}).to_string()
    };

    let good = creds("ofr-pass");
    let ofrd = Ofrd::start(&[("REG", good.as_str())]).await;
    let f = private_image_factory(&image);
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert!(
        activity.iter().any(
            |a| matches!(&a.kind, ActivityKind::Notice { message } if message == &format!("pulling image {image}"))
        )
    );
    let secrets = ofrd.client.factory_secrets("case").await.unwrap();
    assert!(
        secrets
            .iter()
            .any(|s| s.name == "REG" && s.role == SecretRole::RegistryCredential && s.set)
    );
    ofrd.stop().await;
    assert!(docker(&["rmi", "-f", &image]).await.status.success());

    let bad = creds("wrong");
    let ofrd = Ofrd::start(&[("REG", bad.as_str())]).await;
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Error);
    assert!(
        task.runs[0].reason.as_deref().unwrap().contains("could not pull image"),
        "{:?}",
        task.runs[0].reason
    );
    ofrd.stop().await;

    let other = serde_json::json!({"auths": {"ghcr.io": {"username": "u", "password": "p"}}}).to_string();
    let ofrd = Ofrd::start(&[("REG", other.as_str())]).await;
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Error);
    assert!(
        task.runs[0]
            .reason
            .as_deref()
            .unwrap()
            .contains(&format!("it has no entry for {addr}")),
        "{:?}",
        task.runs[0].reason
    );
    ofrd.stop().await;
    drop(registry);
}

/// A missing registry credential is reported like any missing secret.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_registry_credential_is_an_error() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = private_image_factory("ghcr.io/acme/private:1");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Error);
    let reason = task.runs[0].reason.as_deref().unwrap();
    assert!(reason.contains("registry credential `REG` has no value"), "{reason}");
    let secrets = ofrd.client.factory_secrets("case").await.unwrap();
    assert!(secrets.iter().any(|s| s.name == "REG" && !s.set));
    ofrd.stop().await;
}

/// A factory with the stub forge's repositories: `app` eager, `docs` deferred.
fn repos_factory(name: &str, image: &str, extra_repo: &str, writer_front: &str) -> tempfile::TempDir {
    factory(&[
        (
            "factory.yaml",
            format!(
                "schemaVersion: \"0.1\"\nname: {name}\ncodeForges: [stub]\nrepositories:\n  \
                 - owner: acme\n    name: app\n  - owner: acme\n    name: docs\n    deferred: true\n{extra_repo}\
                 workerDefaults:\n  model: stub-model\n  runner: box\n"
            ),
        ),
        (
            "runners/box.yaml",
            format!(
                "platform:\n  os: linux\n  linux:\n    dockerImage: {image}\n\
                 setupCommands:\n  - test -f /workspace/app/README.md\n  - pwd\n"
            ),
        ),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/helper/worker.md", worker("description: helps", "Helper.")),
        ("workers/writer/worker.md", worker(writer_front, "Writer.")),
    ])
}

fn setup_outputs(activity: &[Activity]) -> Vec<String> {
    activity
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::SetupCommand { output, .. } => Some(output.trim().to_string()),
            _ => None,
        })
        .collect()
}

fn checkouts(activity: &[Activity]) -> Vec<(String, String)> {
    activity
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::RepoCheckedOut { repo, path, commit } => {
                assert!(!commit.is_empty(), "no commit for {repo}");
                Some((repo.clone(), path.clone()))
            }
            _ => None,
        })
        .collect()
}

/// §5.1: before the agent starts, ofr clones every non-deferred repository,
/// plus the worker's `requiredRepos`, into the workspace, before the runner's
/// setup commands. A deferred repository nobody requires is not checked out.
#[tokio::test(flavor = "multi_thread")]
async fn repositories_are_checked_out_before_setup() {
    if !docker_available().await {
        return;
    }
    let image = git_image().await;
    let ofrd = Ofrd::start(&[]).await;
    let f = repos_factory(
        "repos",
        &image,
        "",
        "description: writes\nrequiredRepos:\n  - owner: acme\n    name: docs",
    );

    let task = submit(
        &ofrd.client,
        f.path(),
        Some("helper"),
        "file: /workspace/app/README.md\nfile: /workspace/docs/README.md\npwd\nwhoami",
    )
    .await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(
        checkouts(&activity),
        [("acme/app".to_string(), "/workspace/app".to_string())]
    );
    let k = kinds(&activity);
    let at = |kind: &str| k.iter().position(|x| x == kind).unwrap();
    assert!(at("sandbox_ready") < at("repo_checked_out"));
    assert!(at("repo_checked_out") < at("setup_command"));
    let m = messages(&activity);
    assert!(m.contains(&"app readme\n".to_string()), "{m:?}");
    assert!(
        m.iter().any(|x| x.starts_with("cannot read /workspace/docs/README.md")),
        "{m:?}"
    );
    let agent = m.last().unwrap().clone();
    // With one repository, setup commands and the agent start inside it.
    assert!(m.contains(&"/workspace/app".to_string()), "{m:?}");
    assert_eq!(setup_outputs(&activity), ["", "/workspace/app"]);

    // requiredRepos adds the deferred repository.
    let task = submit(
        &ofrd.client,
        f.path(),
        Some("writer"),
        "file: /workspace/docs/README.md\npwd",
    )
    .await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    // With several, they start in the workspace that holds them.
    assert!(messages(&activity).contains(&"/workspace".to_string()));
    assert_eq!(setup_outputs(&activity), ["", "/workspace"]);
    assert_eq!(
        checkouts(&activity),
        [
            ("acme/app".to_string(), "/workspace/app".to_string()),
            ("acme/docs".to_string(), "/workspace/docs".to_string())
        ]
    );
    assert!(messages(&activity).contains(&"docs readme\n".to_string()));

    // A deferred repository requested at launch is prepared too (§5.1).
    let f2 = ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap();
    let launch = |repos: Vec<ofr_types::RepoRequest>| SubmitTask {
        target: Target {
            worker: Some("helper".into()),
            stage: None,
        },
        prompt: "file: /workspace/docs/README.md".into(),
        repos,
        ..Default::default()
    };
    let task = ofrd
        .client
        .submit(&f2.name, &launch(vec!["acme/docs".parse().unwrap()]))
        .await
        .unwrap();
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(checkouts(&activity).len(), 2);
    assert!(messages(&activity).contains(&"docs readme\n".to_string()));
    // One on a forge factory.yaml does not list is refused before the task starts.
    let refused = ofrd
        .client
        .submit(&f2.name, &launch(vec!["github:acme/other".parse().unwrap()]))
        .await;
    assert!(format!("{:?}", refused.unwrap_err()).contains("does not list"));

    // A general factory declares none: a task names its repository at launch.
    let general = factory(&[
        (
            "factory.yaml",
            "schemaVersion: \"0.1\"\nname: general\ncodeForges: [stub]\nrepositories: []\n\
             workerDefaults:\n  model: stub-model\n  runner: box\n"
                .to_string(),
        ),
        (
            "runners/box.yaml",
            format!("platform:\n  os: linux\n  linux:\n    dockerImage: {image}\n"),
        ),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/helper/worker.md", worker("description: helps", "Helper.")),
    ]);
    let g = ofrd
        .client
        .add_factory(&general.path().to_string_lossy())
        .await
        .unwrap();
    let task = ofrd
        .client
        .submit(&g.name, &launch(vec!["acme/docs".parse().unwrap()]))
        .await
        .unwrap();
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(
        checkouts(&activity),
        [("acme/docs".to_string(), "/workspace/docs".to_string())]
    );

    // The checkout belongs to the agent, who can commit in it.
    let task = submit(&ofrd.client, f.path(), Some("helper"), "file: /workspace/app/.git/HEAD").await;
    let (_, activity) = finish(&ofrd.client, &task).await;
    assert!(messages(&activity).contains(&"ref: refs/heads/main\n".to_string()));
    assert!(!agent.is_empty() && agent != "root", "agent user: {agent}");
    ofrd.stop().await;
}

/// §5.1: a repository that cannot be checked out means the run could not
/// start: a failed clone, an image without git, or a forge ofrd lacks.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_checkout_is_an_error() {
    if !docker_available().await {
        return;
    }
    let with_git = git_image().await;
    let ofrd = Ofrd::start(&[]).await;

    let f = repos_factory(
        "missing",
        &with_git,
        "  - owner: acme\n    name: missing\n",
        "description: writes",
    );
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Error);
    let reason = task.runs[0].reason.clone().unwrap();
    assert!(reason.starts_with("could not check out acme/missing:"), "{reason}");
    assert!(!kinds(&activity).contains(&"setup_command".to_string()));
    assert!(!kinds(&activity).contains(&"harness_started".to_string()));

    let f = repos_factory("no-git", &image(), "", "description: writes");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Error);
    assert!(
        task.runs[0].reason.as_deref().unwrap().contains("has no git"),
        "{:?}",
        task.runs[0]
    );

    let f = factory(&[
        (
            "factory.yaml",
            "schemaVersion: \"0.1\"\nname: elsewhere\ncodeForges: [gitlab]\nrepositories:\n  \
             - owner: acme\n    name: app\nworkerDefaults:\n  model: stub-model\n  runner: box\n"
                .into(),
        ),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/helper/worker.md", worker("description: helps", "Helper.")),
    ]);
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Error);
    assert!(
        task.runs[0]
            .reason
            .as_deref()
            .unwrap()
            .contains("`gitlab`, which is not installed"),
        "{:?}",
        task.runs[0]
    );
    assert!(!kinds(&activity).contains(&"sandbox_ready".to_string()));
    ofrd.stop().await;
}

/// §5.5: a failing setup command means the run could not start.
#[tokio::test(flavor = "multi_thread")]
async fn a_failing_setup_command_is_an_error() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = factory(&[
        ("factory.yaml", manifest("")),
        (
            "runners/box.yaml",
            runner("setupCommands:\n  - echo first\n  - exit 3\n  - echo never\n"),
        ),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/helper/worker.md", worker("description: helps", "Helper.")),
    ]);
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Error);
    assert_eq!(
        task.runs[0].reason.as_deref(),
        Some("setup command `exit 3` exited with 3")
    );
    let setup: Vec<i64> = activity
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::SetupCommand { exit_code, .. } => Some(*exit_code),
            _ => None,
        })
        .collect();
    assert_eq!(setup, [0, 3]);
    ofrd.stop().await;
}

/// A harness that ends with an error result, or exits without one, FAILED.
#[tokio::test(flavor = "multi_thread")]
async fn harness_failures_are_failed_runs() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: trying\nfail").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Failed);
    let task = submit(&ofrd.client, f.path(), Some("helper"), "exit: 7").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Failed);
    assert!(
        task.runs[0].reason.as_deref().unwrap().contains("exited with 7"),
        "{:?}",
        task.runs[0].reason
    );
    ofrd.stop().await;
}

/// Cancelling a task stops its runs and releases their sandboxes.
#[tokio::test(flavor = "multi_thread")]
async fn cancel_stops_a_task() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: waiting\nsleep: 120").await;
    // Wait until the agent is running, then cancel by a short prefix.
    let mut stream = Box::pin(
        ofrd.client
            .activity(&ActivityQuery {
                task: Some(task.id.short()),
                ..Default::default()
            })
            .await
            .unwrap(),
    );
    while let Some(a) = stream.next().await {
        if matches!(a.unwrap().kind, ActivityKind::Message { .. }) {
            break;
        }
    }
    ofrd.client.cancel(&task.id.short()).await.unwrap();
    let (task, _) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Cancelled);
    let label = format!("label=ofr.run={}", task.runs[0].id);
    assert!(containers_gone(&label).await, "the sandbox was not removed");
    ofrd.stop().await;
}

/// `GET /v1/tasks` lists tasks newest first, filtered by state and factory
/// (ofr's API; the spec has no listing).
#[tokio::test(flavor = "multi_thread")]
async fn tasks_are_listed_newest_first_by_state() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let done = submit(&ofrd.client, f.path(), Some("helper"), "say: done").await;
    let (done, _) = finish(&ofrd.client, &done).await;
    assert_eq!(done.state, RunState::Succeeded);
    let waiting = submit(&ofrd.client, f.path(), Some("helper"), "sleep: 120").await;

    let ids = |list: Vec<TaskView>| list.iter().map(|t| t.id).collect::<Vec<_>>();
    let all = ofrd.client.tasks(&TaskQuery::default()).await.unwrap();
    assert_eq!(ids(all.clone()), vec![waiting.id, done.id]);
    assert_eq!(all[1].runs.len(), 1, "tasks come with their runs");
    let unfinished = TaskQuery {
        states: vec![RunState::Queued, RunState::Inprogress, RunState::Blocked],
        ..Default::default()
    };
    assert_eq!(ids(ofrd.client.tasks(&unfinished).await.unwrap()), vec![waiting.id]);
    let older = TaskQuery {
        before: Some(waiting.id.short()),
        ..Default::default()
    };
    assert_eq!(ids(ofrd.client.tasks(&older).await.unwrap()), vec![done.id]);
    let elsewhere = TaskQuery {
        factory: Some("nope".into()),
        ..Default::default()
    };
    match ofrd.client.tasks(&elsewhere).await {
        Err(ofr_client::Error::Api { status, .. }) => assert_eq!(status, 404),
        other => panic!("an unknown factory should be 404, got {other:?}"),
    }

    ofrd.client.cancel(&waiting.id.to_string()).await.unwrap();
    finish(&ofrd.client, &waiting).await;
    ofrd.stop().await;
}

/// A task shows what it works on: the caller's labels, its repositories, its
/// factory's commit and its cost. Labels and repositories find it again, and
/// one `Idempotency-Key` starts one task (ofr's API; the spec has none of these).
#[tokio::test(flavor = "multi_thread")]
async fn a_task_shows_what_it_works_on() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = repos_factory("case", &git_image().await, "", "description: writes");
    let git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .args(["-c", "user.name=stub", "-c", "user.email=stub@example.com"])
            .args(args)
            .current_dir(f.path())
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    let add = || async { c.add_factory(&f.path().to_string_lossy()).await.unwrap() };
    assert_eq!(add().await.commit, None, "not in a Git checkout");
    git(&["init", "-q"]);
    git(&["add", "."]);
    git(&["commit", "-q", "-m", "first"]);
    let head = git(&["rev-parse", "HEAD"]);
    std::fs::write(f.path().join("notes.txt"), "not part of the factory").unwrap();
    assert_eq!(add().await.commit.as_deref(), Some(head.as_str()));

    let request = SubmitTask {
        target: Target {
            worker: Some("helper".into()),
            stage: None,
        },
        prompt: "say: hi".into(),
        repos: vec!["acme/docs".parse().unwrap()],
        labels: [("project".to_string(), "web = 1, two".to_string())].into(),
        limit_usd: None,
    };
    let task = c.submit_once("case", &request, "key-1").await.unwrap();
    let again = c.submit_once("case", &request, "key-1").await.unwrap();
    assert_eq!(again.id, task.id, "the same key starts nothing new");
    let other = SubmitTask {
        prompt: "say: other".into(),
        ..request.clone()
    };
    match c.submit_once("case", &other, "key-1").await {
        Err(ofr_client::Error::Api { status, .. }) => assert_eq!(status, 409),
        x => panic!("a used key with another request should be 409, got {x:?}"),
    }
    let second = c.submit_once("case", &request, "key-2").await.unwrap();
    assert_ne!(second.id, task.id);
    finish(c, &second).await;

    let (task, _) = finish(c, &task).await;
    assert_eq!(task.state, RunState::Succeeded);
    assert_eq!(task.labels, request.labels);
    let repos: Vec<String> = task.repos.iter().map(|r| r.to_string()).collect();
    assert_eq!(
        repos,
        ["stub:acme/docs", "stub:acme/app"],
        "requested ones, then the worker's own"
    );
    assert_eq!(task.factory_commit.as_deref(), Some(head.as_str()));
    assert!(task.cost_usd.is_some());

    // An edited factory no longer is its commit.
    std::fs::write(f.path().join("workers/helper/extra.md"), "new").unwrap();
    assert_eq!(add().await.commit, None);
    let plain = submit(c, f.path(), Some("helper"), "say: hi").await;
    let (plain, _) = finish(c, &plain).await;
    assert!(plain.labels.is_empty() && plain.factory_commit.is_none());

    let found = |labels: &[&str], repo: Option<&str>| {
        let query = TaskQuery {
            labels: labels.iter().map(|l| l.to_string()).collect(),
            repo: repo.map(|r| r.parse().unwrap()),
            ..Default::default()
        };
        async move {
            let list = c.tasks(&query).await.unwrap();
            list.iter().map(|t| t.id).collect::<Vec<_>>()
        }
    };
    assert_eq!(found(&["project=web = 1, two"], None).await, [second.id, task.id]);
    assert_eq!(found(&["project", "missing"], None).await, []);
    assert_eq!(found(&["project=else"], None).await, []);
    assert_eq!(found(&[], Some("acme/docs")).await, [second.id, task.id]);
    assert_eq!(found(&[], Some("acme/app")).await, [plain.id, second.id, task.id]);

    let bad = SubmitTask {
        labels: [("a=b".to_string(), "x".to_string())].into(),
        ..request
    };
    match c.submit("case", &bad).await {
        Err(ofr_client::Error::Api { status, .. }) => assert_eq!(status, 400),
        x => panic!("a label name with `=` should be 400, got {x:?}"),
    }
    ofrd.stop().await;
}

/// `POST /v1/validate` checks a draft factory as adding it would, says where
/// each problem is, and adds nothing (ofr's API).
#[tokio::test(flavor = "multi_thread")]
async fn a_draft_is_checked_without_adding_it() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let path = f.path().to_string_lossy().into_owned();
    let found = |v: &ofr_types::Validation| {
        v.diagnostics
            .iter()
            .map(|d| (d.severity, d.file.clone(), d.rule.clone(), d.line.is_some()))
            .collect::<Vec<_>>()
    };

    let good = c.validate(&path).await.unwrap();
    assert!(good.valid && good.diagnostics.is_empty(), "{good:?}");
    assert_eq!(good.manifest.unwrap()["name"], "case");
    let resolved = good.resolved.unwrap();
    assert_eq!(resolved["workers"]["helper"]["harness"]["model"], "stub-model");

    // A rule of the spec: the files still show, nothing is resolved.
    std::fs::write(
        f.path().join("workers/helper/worker.md"),
        worker("workerRole: foreman", "Another."),
    )
    .unwrap();
    let bad = c.validate(&path).await.unwrap();
    assert!(!bad.valid && bad.resolved.is_none());
    assert_eq!(bad.manifest.as_ref().unwrap()["name"], "case");
    assert_eq!(
        found(&bad),
        [(
            DiagnosticSeverity::Error,
            "workers/helper/worker.md".to_string(),
            "§5.2".to_string(),
            true
        )],
        "{bad:?}"
    );
    std::fs::write(
        f.path().join("workers/helper/worker.md"),
        worker("description: helps", "Helper."),
    )
    .unwrap();

    // A rule of ofr's own event catalog, which `ofr validate` does not know.
    let automation_file = f.path().join("automations/x/automation.md");
    std::fs::create_dir_all(automation_file.parent().unwrap()).unwrap();
    std::fs::write(
        &automation_file,
        automation("triggers:\n  - provider: github\n    event: nope", "Go."),
    )
    .unwrap();
    let bad = c.validate(&path).await.unwrap();
    assert!(!bad.valid && bad.resolved.is_none());
    assert!(
        found(&bad).contains(&(
            DiagnosticSeverity::Error,
            "automations/x/automation.md".to_string(),
            "§5.4".to_string(),
            true
        )),
        "{bad:?}"
    );

    // Not YAML: there is no manifest to show.
    std::fs::write(f.path().join("factory.yaml"), "name: [").unwrap();
    let bad = c.validate(&path).await.unwrap();
    assert!(!bad.valid && bad.manifest.is_none());

    match c.validate("/nowhere/at/all").await {
        Err(ofr_client::Error::Api { status, .. }) => assert_eq!(status, 400),
        x => panic!("{x:?}"),
    }
    assert!(c.factories().await.unwrap().is_empty(), "nothing was added");
    ofrd.stop().await;
}

/// Before a task starts, `check` lists the secrets it would miss: those its
/// own runs read are required, those of workers it may spawn are not.
#[tokio::test(flavor = "multi_thread")]
async fn check_lists_the_secrets_a_task_would_miss() {
    if !docker_available().await {
        return;
    }
    let f = basic(
        "codeForges: [stub]\nsecrets: [DEPLOY_TOKEN, SET_ONE, UNUSED]\n",
        "secrets: [DEPLOY_TOKEN, SET_ONE]",
    );
    let ofrd = Ofrd::start_with_login(&[("SET_ONE", "x")], &[]).await;
    let name = ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap().name;
    let check = |worker: Option<&str>, repo: &str| {
        let start = CheckStart {
            target: Target {
                worker: worker.map(String::from),
                stage: None,
            },
            repos: vec![repo.parse().unwrap()],
        };
        let (c, name) = (ofrd.client.clone(), name.clone());
        async move { c.check(&name, &start).await }
    };
    let got = check(Some("helper"), "acme/app").await.unwrap();
    assert!(!got.ready);
    let rows: Vec<_> = got
        .missing
        .iter()
        .map(|m| {
            (
                m.names[0].as_str(),
                m.names.len(),
                m.role,
                m.required,
                m.workers.join(","),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            (
                "CLAUDE_CODE_OAUTH_TOKEN",
                3,
                SecretRole::HarnessLogin,
                true,
                "foreman,helper".to_string()
            ),
            ("DEPLOY_TOKEN", 1, SecretRole::Declared, true, "helper".to_string()),
        ]
    );
    match check(None, "github:acme/app").await {
        Err(ofr_client::Error::Api { status, .. }) => assert_eq!(status, 400, "a forge the factory does not list"),
        x => panic!("{x:?}"),
    }
    match check(Some("nobody"), "acme/app").await {
        Err(ofr_client::Error::Api { status, .. }) => assert_eq!(status, 404),
        x => panic!("{x:?}"),
    }
    assert!(ofrd.client.tasks(&TaskQuery::default()).await.unwrap().is_empty());
    ofrd.stop().await;

    // The foreman's own runs need only a login; its helper is spawned or not.
    let ofrd = Ofrd::start(&[]).await;
    ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap();
    let got = ofrd.client.check(&name, &CheckStart::default()).await.unwrap();
    assert!(got.ready, "{got:?}");
    let rows: Vec<_> = got.missing.iter().map(|m| (m.names[0].as_str(), m.required)).collect();
    assert_eq!(rows, [("DEPLOY_TOKEN", false), ("SET_ONE", false)]);
    ofrd.stop().await;
}

/// Stopping ofrd while a client follows a run interrupts its turn: the run
/// asks whether to try again (ofr's choice; Warp ends infrastructure-killed
/// tasks), the stream ends, and the sandbox stops but keeps its files.
/// `kinds` picks what the activity stream carries, recorded and live.
#[tokio::test(flavor = "multi_thread")]
async fn activity_can_be_filtered_by_kind() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let of = |kinds: &[&str]| ActivityQuery {
        kinds: kinds.iter().map(|k| k.to_string()).collect(),
        ..Default::default()
    };
    let names = |a: &Activity| serde_json::to_value(a).unwrap()["kind"].as_str().unwrap().to_string();
    let live = ofrd.client.activity(&of(&["task_submitted", "message"])).await.unwrap();
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hello").await;
    finish(&ofrd.client, &task).await;
    let recorded = ofrd.client.activity(&of(&["message", "task_submitted"])).await.unwrap();
    for stream in [live.boxed(), recorded.boxed()] {
        let got: Vec<String> = stream.take(2).map(|a| names(&a.unwrap())).collect().await;
        assert_eq!(got, ["task_submitted", "message"]);
    }

    let Err(e) = ofrd.client.activity(&of(&["mesage"])).await else {
        panic!("a kind that does not exist was accepted")
    };
    let said = e.to_string();
    assert!(said.contains("mesage") && said.contains("`message`"), "{said}");
    ofrd.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn stopping_ofrd_interrupts_running_turns() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: waiting\nsleep: 120").await;
    let mut stream = Box::pin(
        ofrd.client
            .activity(&ActivityQuery {
                task: Some(task.id.short()),
                ..Default::default()
            })
            .await
            .unwrap(),
    );
    while let Some(a) = stream.next().await {
        if matches!(a.unwrap().kind, ActivityKind::Message { .. }) {
            break;
        }
    }
    let data = ofrd.data.clone();
    let _dir = ofrd.stop().await;
    while let Some(a) = stream.next().await {
        drop(a);
    }
    let store = ofr_store_sqlite::SqliteStore::open(&data.join("ofr.db"), &data.join("blobs")).unwrap();
    let stored = ofr_core::Store::task(&store, task.id).unwrap().unwrap();
    assert_eq!(stored.state, RunState::Blocked);
    let q = &stored.questions[0];
    assert_eq!(q.kind, QuestionKind::Retry);
    assert_eq!(q.prompt, INTERRUPTED);
    let label = format!("label=ofr.run={}", stored.runs[0].id);
    assert_eq!(
        containers_running(&label).await,
        0,
        "the agent should not go on by itself"
    );
    assert_eq!(
        docker_lines(&["ps", "-aq", "--filter", &label]).len(),
        1,
        "its files should stay"
    );
}

/// With `auth.source: environment` (the default), ofrd's Claude credentials
/// reach the agent, redacted like any secret; with none, the run says so
/// before claude starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_without_a_claude_login_says_so() {
    if !docker_available().await {
        return;
    }
    let notice = |activity: &[Activity]| {
        activity
            .iter()
            .any(|a| matches!(&a.kind, ActivityKind::Notice { message } if message.starts_with("no Claude login")))
    };
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "env: CLAUDE_CODE_OAUTH_TOKEN").await;
    let (_, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(
        messages(&activity),
        ["CLAUDE_CODE_OAUTH_TOKEN=[redacted]"],
        "{activity:#?}"
    );
    assert!(!notice(&activity));
    ofrd.stop().await;

    let ofrd = Ofrd::start_with_login(&[], &[]).await;
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (_, activity) = finish(&ofrd.client, &task).await;
    assert!(notice(&activity), "{activity:#?}");
    ofrd.stop().await;
}

/// A factory's secrets status lists every secret its runs read (declared
/// ones, the harness login, the clone token for its repositories), each with
/// its role and whether the store has it; never a value. A login read from
/// the store reaches the run (ofr's choice: ofr only reads secrets).
#[tokio::test(flavor = "multi_thread")]
async fn the_secrets_status_lists_what_runs_read_and_what_is_missing() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_with_login(
        &[("DEPLOY_TOKEN", "deploy-abcdef123")],
        &[("CLAUDE_CODE_OAUTH_TOKEN", "store-login-99")],
    )
    .await;
    let f = basic("secrets: [DEPLOY_TOKEN, MISSING_ONE]\n", "secrets: [DEPLOY_TOKEN]");
    let name = ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap().name;
    let list = ofrd.client.factory_secrets(&name).await.unwrap();
    let rows: Vec<(&str, SecretRole, Option<SecretSource>)> =
        list.iter().map(|s| (s.name.as_str(), s.role, s.source)).collect();
    assert_eq!(
        rows,
        [
            ("DEPLOY_TOKEN", SecretRole::Declared, Some(SecretSource::Environment)),
            ("MISSING_ONE", SecretRole::Declared, None),
            (
                "CLAUDE_CODE_OAUTH_TOKEN",
                SecretRole::HarnessLogin,
                Some(SecretSource::Environment)
            ),
            ("ANTHROPIC_API_KEY", SecretRole::HarnessLogin, None),
            ("ANTHROPIC_AUTH_TOKEN", SecretRole::HarnessLogin, None),
        ]
    );
    let json = serde_json::to_string(&list).unwrap();
    assert!(!json.contains("deploy-abcdef123") && !json.contains("store-login-99"));

    let task = submit(
        &ofrd.client,
        f.path(),
        Some("helper"),
        "env-shape: DEPLOY_TOKEN\nenv-shape: CLAUDE_CODE_OAUTH_TOKEN",
    )
    .await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(
        messages(&activity),
        [
            "DEPLOY_TOKEN has 16 chars, ends 123",
            "CLAUDE_CODE_OAUTH_TOKEN has 14 chars, ends -99"
        ]
    );
    ofrd.stop().await;
}

/// Secret values set through the API (ofr's choice): one belongs to a project,
/// a factory or everyone, the narrowest wins, before ofrd's environment, and
/// no value comes back. A run reads them as it starts, without a restart.
#[tokio::test(flavor = "multi_thread")]
async fn a_secret_set_through_the_api_reaches_the_runs_it_is_for() {
    if !docker_available().await {
        return;
    }
    let image = git_image().await;
    let ofrd = Ofrd::start(&[("DEPLOY_TOKEN", "environment-1")]).await;
    let c = &ofrd.client;
    let f = repos_factory(
        "levels",
        &image,
        "secrets: [DEPLOY_TOKEN]\n",
        "description: writes\nsecrets: [DEPLOY_TOKEN]",
    );
    let name = c.add_factory(&f.path().to_string_lossy()).await.unwrap().name;
    let everyone = SecretScope::default();
    let factory_only = SecretScope {
        factory: Some(name.clone()),
        ..Default::default()
    };
    let project = |p: &str| SecretScope {
        project: Some(p.into()),
        ..Default::default()
    };
    let source = async |p: Option<&str>| {
        let list = c.factory_secrets_for(&name, p).await.unwrap();
        list.into_iter().find(|s| s.name == "DEPLOY_TOKEN").unwrap()
    };
    let app = "stub:acme/app";
    assert_eq!(source(Some(app)).await.source, Some(SecretSource::Environment));
    c.set_secret("DEPLOY_TOKEN", &everyone, "for-everyone-22")
        .await
        .unwrap();
    assert_eq!(source(Some(app)).await.source, Some(SecretSource::Everyone));
    c.set_secret("DEPLOY_TOKEN", &factory_only, "for-factory-333")
        .await
        .unwrap();
    assert_eq!(source(Some(app)).await.source, Some(SecretSource::Factory));
    let set = c
        .set_secret("DEPLOY_TOKEN", &project("stub:Acme/App"), "for-app-4444")
        .await
        .unwrap();
    assert_eq!(set.project.as_deref(), Some(app));
    assert_eq!(source(Some(app)).await.source, Some(SecretSource::Project));
    assert_eq!(source(None).await.source, Some(SecretSource::Factory));

    let run = async |repos: &[&str]| {
        c.submit(
            &name,
            &SubmitTask {
                target: Target {
                    worker: Some("writer".into()),
                    stage: None,
                },
                prompt: "env-shape: DEPLOY_TOKEN".into(),
                repos: repos.iter().map(|r| r.parse().unwrap()).collect(),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    };
    let (task, activity) = finish(c, &run(&["acme/app"]).await).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(messages(&activity), ["DEPLOY_TOKEN has 12 chars, ends 444"]);

    // Two projects of one task that differ stop it, until they agree.
    c.set_secret("DEPLOY_TOKEN", &project("stub:acme/docs"), "for-docs-55555")
        .await
        .unwrap();
    let both = run(&["acme/app", "acme/docs"]).await;
    let (q, _) = asks_to_retry(c, &both, 0).await;
    assert!(
        q.prompt
            .contains("`stub:acme/app` and `stub:acme/docs` have different values"),
        "{}",
        q.prompt
    );
    assert!(!q.prompt.contains("for-app"));
    c.remove_secret("DEPLOY_TOKEN", &project("stub:acme/docs"))
        .await
        .unwrap();
    c.answer_question(&both.id.to_string(), q.id, &choose("retry", ""))
        .await
        .unwrap();
    let (task, activity) = finish(c, &both).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");

    // The list names what is set, and for whom. Nothing shows a value.
    let list = c.secrets().await.unwrap();
    let rows: Vec<_> = list
        .iter()
        .map(|s| (s.name.as_str(), s.project.as_deref(), s.factory.as_deref()))
        .collect();
    assert_eq!(
        rows,
        [
            ("DEPLOY_TOKEN", None, None),
            ("DEPLOY_TOKEN", None, Some("levels")),
            ("DEPLOY_TOKEN", Some(app), None)
        ]
    );
    let shown = serde_json::to_string(&(&list, &set, &activity)).unwrap();
    assert!(!shown.contains("for-"), "{shown}");
    use std::os::unix::fs::PermissionsExt;
    let file = ofrd.data.join("secrets.json");
    assert_eq!(std::fs::metadata(&file).unwrap().permissions().mode() & 0o777, 0o600);

    // A store that cannot be read never falls back to a wider value.
    let kept = std::fs::read(&file).unwrap();
    std::fs::write(&file, "{").unwrap();
    assert!(source(Some(app)).await.error.is_some());
    let task = run(&["acme/app"]).await;
    let (q, _) = asks_to_retry(c, &task, 0).await;
    assert!(
        q.prompt.contains("could not read the secret `DEPLOY_TOKEN`"),
        "{}",
        q.prompt
    );
    let err = c.set_secret("DEPLOY_TOKEN", &everyone, "would-lose-the-rest").await;
    assert!(err.is_err(), "a file that cannot be read is not written over");
    std::fs::write(&file, kept).unwrap();
    c.answer_question(&task.id.to_string(), q.id, &choose("stop", ""))
        .await
        .unwrap();

    let status = |r: Result<SecretView, ofr_client::Error>| match r {
        Err(ofr_client::Error::Api { status, .. }) => status.as_u16(),
        x => panic!("{x:?}"),
    };
    let both = SecretScope {
        factory: Some(name.clone()),
        project: Some(app.into()),
    };
    let nobody = SecretScope {
        factory: Some("nobody".into()),
        ..Default::default()
    };
    assert_eq!(status(c.set_secret("A B", &everyone, "x").await), 400);
    assert_eq!(status(c.set_secret("A", &everyone, "").await), 400);
    assert_eq!(status(c.set_secret("A", &both, "x").await), 400);
    assert_eq!(status(c.set_secret("A", &project("app"), "x").await), 400);
    assert_eq!(status(c.set_secret("A", &nobody, "x").await), 404);
    assert_eq!(status(c.remove_secret("A", &everyone).await), 404);
    ofrd.stop().await;
}

/// The harness's logins come from one level together, so a project's token is
/// not mixed with the API key everyone uses. A session that sleeps takes the
/// values set meanwhile when it wakes.
#[tokio::test(flavor = "multi_thread")]
async fn logins_come_from_one_level_and_a_woken_session_takes_new_values() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], &[("ANTHROPIC_API_KEY", "environment-key")], |c| {
        c.conversation_sleep = Duration::from_secs(1);
    })
    .await;
    let c = &ofrd.client;
    let f = factory(&[
        ("factory.yaml", manifest("secrets: [DEPLOY_TOKEN]\n")),
        ("runners/box.yaml", runner("")),
        (
            "workers/foreman/worker.md",
            worker("workerRole: foreman\nsecrets: [DEPLOY_TOKEN]", "Foreman."),
        ),
    ]);
    let everyone = SecretScope::default();
    c.set_secret("CLAUDE_CODE_OAUTH_TOKEN", &everyone, "app-login-1")
        .await
        .unwrap();
    c.set_secret("DEPLOY_TOKEN", &everyone, "first-value-1").await.unwrap();
    let shapes = "env-shape: DEPLOY_TOKEN\nenv-shape: CLAUDE_CODE_OAUTH_TOKEN\nenv-shape: ANTHROPIC_API_KEY";
    let task = submit(c, f.path(), None, shapes).await;
    let id = task.id.to_string();
    let seen = next_turn(c, &task, 0).await;
    assert_eq!(
        messages(&seen),
        [
            "DEPLOY_TOKEN has 13 chars, ends e-1",
            "CLAUDE_CODE_OAUTH_TOKEN has 11 chars, ends n-1",
            "ANTHROPIC_API_KEY is unset"
        ]
    );
    let seen = until(
        c,
        &task,
        seen.last().unwrap().seq,
        |a| matches!(&a.kind, ActivityKind::Notice { message } if message.contains("sleeps")),
    )
    .await;
    c.set_secret("DEPLOY_TOKEN", &everyone, "second-value-22")
        .await
        .unwrap();
    c.send_message(&id, &say("env-shape: DEPLOY_TOKEN")).await.unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    assert_eq!(messages(&seen), ["DEPLOY_TOKEN has 15 chars, ends -22"]);
    c.end_task(&id, &EndTask::default()).await.unwrap();
    ofrd.stop().await;
}

async fn limit_question(c: &Client, task: &TaskView, after: u64) -> (ofr_types::QuestionView, Vec<Activity>) {
    let seen = until(c, task, after, |a| matches!(a.kind, ActivityKind::LimitReached { .. })).await;
    let questions = c.task(&task.id.to_string()).await.unwrap().questions;
    let q = questions.into_iter().find(|q| q.is_open()).expect("an open question");
    assert_eq!(q.kind, QuestionKind::Limit);
    assert_eq!(q.answers, ["raise", "stop"]);
    (q, seen)
}

fn raise_to(usd: f64) -> Answer {
    Answer {
        limit_usd: Some(usd),
        ..choose("raise", "")
    }
}

async fn limits(c: &Client, dir: &Path, task: Option<f64>, month: Option<f64>) -> String {
    let name = c.add_factory(&dir.to_string_lossy()).await.unwrap().name;
    let change = ofr_types::ChangeSettings {
        task_limit_usd: Some(task),
        month_limit_usd: Some(month),
        ..Default::default()
    };
    c.change_settings(&name, &change).await.unwrap();
    name
}

/// Spending limits (ofr's choice): a task that has spent its limit asks
/// whether to raise it or stop, also across a restart. The harness is told
/// what is left, and goes on in the same session with the new rest.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_asks_at_its_spending_limit() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let name = c.add_factory(&f.path().to_string_lossy()).await.unwrap().name;
    let settings = c.factory_settings(&name).await.unwrap().settings;
    assert_eq!(
        (settings.task_limit_usd, settings.month_limit_usd),
        (Some(10.0), Some(150.0))
    );
    limits(c, f.path(), Some(1.0), None).await;

    let script = "budget\nonce: cost: 0.6\nonce: cost: 0.65\nhistory\nsay: finished";
    let task = submit(c, f.path(), Some("helper"), script).await;
    assert_eq!(task.limit_usd, Some(1.0));
    let id = task.id.to_string();
    let (q, seen) = limit_question(c, &task, 0).await;
    assert_eq!(messages(&seen), ["budget 1.00"]);
    let limit = q.limit.unwrap();
    assert_eq!((limit.on, limit.limit_usd), (ofr_types::LimitOn::Task, 1.0));
    assert!((limit.spent_usd - 1.25).abs() < 1e-9);
    assert_eq!(q.prompt, "this task has spent $1.25, and its limit is $1.00");
    for bad in [choose("raise", ""), raise_to(1.2), choose("yes", "")] {
        let err = c.answer_question(&id, q.id, &bad).await.unwrap_err();
        assert!(
            matches!(err, ofr_client::Error::Api { status, .. } if status.as_u16() == 400),
            "{err}"
        );
    }

    let ofrd = Ofrd::start_in(ofrd.crash().await, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    c.answer_question(&id, q.id, &raise_to(3.0)).await.unwrap();
    let (task, activity) = finish(c, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(
        messages(&activity),
        ["budget 1.00", "budget 1.75", "history 2", "finished"]
    );
    assert_eq!(task.limit_usd, Some(3.0));
    assert!((task.cost_usd.unwrap() - 1.25).abs() < 1e-9);
    assert_eq!(task.questions[0].answer.as_deref(), Some("raise to $3.00"));

    // Its own limit, and "stop".
    let own = SubmitTask {
        target: Target {
            worker: Some("helper".into()),
            stage: None,
        },
        prompt: "cost: 1".into(),
        limit_usd: Some(0.5),
        ..Default::default()
    };
    let task = c.submit(&name, &own).await.unwrap();
    let (q, _) = limit_question(c, &task, 0).await;
    c.answer_question(&task.id.to_string(), q.id, &choose("stop", ""))
        .await
        .unwrap();
    let (task, _) = finish(c, &task).await;
    assert_eq!(task.state, RunState::Failed);
    assert_eq!(
        task.runs[0].reason.as_deref(),
        Some("stopped at a spending limit: this task has spent $1.00, and its limit is $0.50")
    );
    for bad in [0.0, -1.0] {
        let bad = SubmitTask {
            limit_usd: Some(bad),
            ..own.clone()
        };
        assert!(c.submit(&name, &bad).await.is_err());
    }
    ofrd.stop().await;
}

/// The month's limit holds every task of the factory, before it opens a
/// sandbox too. Raising it in one of them lets the others go on.
#[tokio::test(flavor = "multi_thread")]
async fn a_factory_asks_at_its_limit_for_the_month() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let name = limits(c, f.path(), None, Some(1.0)).await;
    let first = submit(c, f.path(), Some("helper"), "once: cost: 1.5\nsay: first").await;
    assert_eq!(first.limit_usd, None);
    let (q, _) = limit_question(c, &first, 0).await;
    assert_eq!(q.limit.unwrap().on, ofr_types::LimitOn::Month);
    let second = submit(c, f.path(), Some("helper"), "say: second").await;
    let (_, seen) = limit_question(c, &second, 0).await;
    assert!(!kinds(&seen).contains(&"sandbox_ready".to_string()), "{seen:#?}");

    let text = Answer {
        answer: "raise 20".into(),
        ..Default::default()
    };
    c.answer_question(&first.id.to_string(), q.id, &text).await.unwrap();
    for (task, said) in [(first, "first"), (second, "second")] {
        let (task, activity) = finish(c, &task).await;
        assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
        assert_eq!(messages(&activity), [said]);
    }
    let settings = c.factory_settings(&name).await.unwrap();
    assert_eq!(settings.settings.month_limit_usd, Some(20.0));
    assert_eq!(settings.month_spent_usd, 1.5);

    // So does a change of the settings.
    limits(c, f.path(), None, Some(1.0)).await;
    let third = submit(c, f.path(), Some("helper"), "say: third").await;
    limit_question(c, &third, 0).await;
    limits(c, f.path(), None, None).await;
    let (third, _) = finish(c, &third).await;
    assert_eq!(third.state, RunState::Succeeded);
    ofrd.stop().await;
}

/// What spawned runs spend counts for the task. One at the limit ends, since
/// its parent is an agent, and the parent's session is told the new rest.
#[tokio::test(flavor = "multi_thread")]
async fn a_spawned_run_spends_from_the_tasks_limit() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    limits(c, f.path(), Some(1.0), None).await;
    let task = submit(c, f.path(), None, "budget\ncost: 0.1\nspawn: helper: cost: 0.7").await;
    let id = task.id.to_string();
    let seen = next_turn(c, &task, 0).await;
    assert_eq!(messages(&seen)[0], "budget 1.00");
    // Its session was told $1 and has spent $0.10 of that; $0.20 is left.
    c.send_message(&id, &say("budget\nhistory\nspawn: helper: cost: 0.7"))
        .await
        .unwrap();
    let after = seen.last().unwrap().seq;
    let seen = next_turn(c, &task, after).await;
    assert_eq!(messages(&seen)[..2], ["budget 0.20", "history 2"]);
    let runs = c.task(&id).await.unwrap().runs;
    let child = runs.last().unwrap();
    assert_eq!(child.state, RunState::Failed);
    assert_eq!(
        child.reason.as_deref(),
        Some("this task has spent $1.50, and its limit is $1.00")
    );
    // The foreman's next turn asks.
    c.send_message(&id, &say("say: on")).await.unwrap();
    let (q, _) = limit_question(c, &task, seen.last().unwrap().seq).await;
    c.answer_question(&id, q.id, &raise_to(5.0)).await.unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    assert_eq!(messages(&seen), ["on"]);
    c.end_task(&id, &EndTask::default()).await.unwrap();
    ofrd.stop().await;
}

/// A factory with a blueprint, from the YAML under `blueprint:`, and workers.
fn with_blueprint(blueprint: &str, workers: &[&str]) -> tempfile::TempDir {
    let mut files = vec![
        (
            "factory.yaml".to_string(),
            manifest(&format!("blueprint:\n{blueprint}")),
        ),
        ("runners/box.yaml".to_string(), runner("")),
        (
            "workers/foreman/worker.md".to_string(),
            worker("workerRole: foreman", "Foreman."),
        ),
    ];
    for w in workers {
        files.push((
            format!("workers/{w}/worker.md"),
            worker("description: works", "Worker."),
        ));
    }
    let files: Vec<(&str, String)> = files.iter().map(|(p, t)| (p.as_str(), t.clone())).collect();
    factory(&files)
}

async fn submit_to(client: &Client, dir: &Path, target: Target, prompt: &str) -> TaskView {
    let f = client.add_factory(&dir.to_string_lossy()).await.unwrap();
    client
        .submit(
            &f.name,
            &SubmitTask {
                target,
                prompt: prompt.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap()
}

/// Activity of a task after `after`, until one item matches.
async fn until(client: &Client, task: &TaskView, after: u64, done: impl Fn(&Activity) -> bool) -> Vec<Activity> {
    let mut stream = Box::pin(
        client
            .activity(&ActivityQuery {
                task: Some(task.id.to_string()),
                after: Some(after),
                ..Default::default()
            })
            .await
            .unwrap(),
    );
    let mut seen = vec![];
    let deadline = tokio::time::sleep(Duration::from_secs(120));
    tokio::pin!(deadline);
    loop {
        tokio::select! {
            item = stream.next() => {
                let a = item.expect("stream ended").unwrap();
                let stop = done(&a);
                seen.push(a);
                if stop { return seen; }
            }
            _ = &mut deadline => panic!("never happened; activity so far: {seen:#?}"),
        }
    }
}

fn is_question(a: &Activity) -> bool {
    matches!(
        a.kind,
        ActivityKind::GateOpened { .. } | ActivityKind::DecisionAsked { .. }
    )
}

fn answer(text: &str) -> Answer {
    Answer {
        answer: text.into(),
        choice: None,
        limit_usd: None,
        by: Some("tester".into()),
    }
}

fn edges(activity: &[Activity]) -> Vec<String> {
    activity
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::StageFinished { stage, to, .. } => Some(format!("{stage}->{to}")),
            _ => None,
        })
        .collect()
}

fn tool_errors(activity: &[Activity]) -> Vec<String> {
    activity
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::ToolResult {
                output, is_error: true, ..
            } => Some(output.clone()),
            _ => None,
        })
        .collect()
}

/// §5.3: the foreman drives the root scope from `start` to `end`; a stage of
/// another worker is a child run given the inputs the foreman wrote, its
/// outputs come back for the edge choice, and a foreman stage runs inline in
/// the same session. Edges the blueprint lacks are refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_blueprint_runs_from_start_to_end() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = with_blueprint(
        "  worker: foreman
  start:
    to: build
  stages:
    build:
      worker: helper
      outputs: The build.
      prompt: |
        say: finish: wrap | built v1
      to:
        - stage: wrap
          when: The build worked.
        - stage: build
          when: It did not.
    wrap:
      worker: foreman
      displayName: Wrap up
      prompt: |
        say: wrapping up
        finish: end | all done
      to: end
",
        &["helper"],
    );
    let task = submit_to(
        &ofrd.client,
        f.path(),
        Target::default(),
        "finish: end\nfinish: build\nfinish: build | | say: got the inputs",
    )
    .await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(task.runs.len(), 2);
    assert_eq!(task.runs[0].worker, "foreman");
    assert_eq!(task.runs[0].result.as_deref(), Some("all done"));
    assert_eq!(task.runs[1].worker, "helper");
    assert_eq!(task.runs[1].state, RunState::Succeeded);
    assert_eq!(task.runs[1].parent, Some(task.runs[0].id));
    assert_eq!(task.runs[1].stage.as_deref(), Some("build"));
    assert_eq!(task.stage.as_deref(), Some("wrap"));
    assert_eq!(task.stage_display.as_deref(), Some("Wrap up"));
    assert_eq!(edges(&activity), ["start->build", "build->wrap", "wrap->end"]);
    let errors = tool_errors(&activity);
    assert!(errors[0].contains("`end` is not an edge out of `start`"), "{errors:?}");
    assert!(errors[1].contains("needs `inputs`"), "{errors:?}");
    assert_eq!(
        messages(&activity),
        ["got the inputs", "finish: wrap | built v1", "wrapping up"]
    );
    // The inline stage ran in the foreman's run: one sandbox per run, two in all.
    let sandboxes = activity
        .iter()
        .filter(|a| matches!(a.kind, ActivityKind::SandboxReady { .. }))
        .count();
    assert_eq!(sandboxes, 2);
    let started: Vec<_> = activity
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::StageStarted {
                stage,
                execution,
                inputs,
                ..
            } => Some((stage.clone(), execution.clone(), inputs.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        started,
        [
            ("build".into(), "child-run".into(), Some("say: got the inputs".into())),
            ("wrap".into(), "inline".into(), None)
        ]
    );
    ofrd.stop().await;
}

/// §5.3 gates: a stage's worker opens a gate, its run and the task are BLOCKED
/// until a person answers through the API, the answer goes back into the same
/// session, and edges branch on it. A later visit of a stage continues the
/// worker's child run (Warp), so implement and review loop in two sessions.
#[tokio::test(flavor = "multi_thread")]
async fn gates_block_until_answered_and_revisits_continue() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = with_blueprint(
        "  worker: foreman
  start:
    to: implement
  stages:
    implement:
      worker: dev
      prompt: |
        visit
        say: finish: review | | review it
      to: review
    review:
      worker: rev
      prompt: |
        gate: approval | see PR 1
      gates:
        approval:
          prompt: Approve the pull request?
          outputs: \"'approved', or 'changes'\"
      to:
        - stage: implement
          when: Changes were asked for.
        - stage: done
          when: Approved.
    done:
      worker: foreman
      prompt: |
        finish: end | shipped
      to: end
",
        &["dev", "rev"],
    );
    let task = submit_to(
        &ofrd.client,
        f.path(),
        Target::default(),
        "finish: implement | | build it",
    )
    .await;
    let c = &ofrd.client;
    let id = task.id.to_string();

    let seen = until(c, &task, 0, is_question).await;
    let Some(ActivityKind::GateOpened {
        gate, note, outputs, ..
    }) = seen.last().map(|a| &a.kind)
    else {
        unreachable!()
    };
    assert_eq!(gate, "approval");
    assert_eq!(note.as_deref(), Some("see PR 1"));
    assert_eq!(outputs, "'approved', or 'changes'");
    let blocked = c.task(&id).await.unwrap();
    assert_eq!(blocked.state, RunState::Blocked);
    assert_eq!(blocked.stage.as_deref(), Some("review"));
    assert_eq!(blocked.runs.iter().filter(|r| r.state == RunState::Blocked).count(), 1);
    assert!(blocked.questions[0].is_open());
    // A gate the stage lacks is not found; a decision nobody asked for is a conflict.
    let err = c.answer_gate(&id, "review", "nope", &answer("x")).await.unwrap_err();
    assert!(
        matches!(err, ofr_client::Error::Api { status, .. } if status == 404),
        "{err}"
    );
    let err = c.answer_decision(&id, "review", &answer("x")).await.unwrap_err();
    assert!(
        matches!(err, ofr_client::Error::Api { status, .. } if status == 409),
        "{err}"
    );

    let q = c
        .answer_gate(&id, "review", "approval", &answer("say: finish: implement | | again"))
        .await
        .unwrap();
    assert_eq!(q.answered_by.as_deref(), Some("tester"));
    let after = seen.last().unwrap().seq;
    let seen = until(c, &task, after, is_question).await;
    assert!(messages(&seen).contains(&"visit 2".to_string()), "{seen:#?}");
    c.answer_gate(&id, "review", "approval", &answer("say: finish: done | | ship it"))
        .await
        .unwrap();
    // Answering again is a conflict: the gate is no longer open.
    let err = c
        .answer_gate(&id, "review", "approval", &answer("late"))
        .await
        .unwrap_err();
    assert!(
        matches!(err, ofr_client::Error::Api { status, .. } if status == 409),
        "{err}"
    );

    let (task, activity) = finish(c, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(task.runs[0].result.as_deref(), Some("shipped"));
    // foreman, dev, rev: revisits continued the same child runs.
    assert_eq!(task.runs.len(), 3);
    assert!(task.runs.iter().all(|r| r.state == RunState::Succeeded));
    assert_eq!(
        edges(&activity),
        [
            "start->implement",
            "implement->review",
            "review->implement",
            "implement->review",
            "review->done",
            "done->end"
        ]
    );
    // Two gates, then the foreman's "your turn", which `finish` ended.
    let kinds_of: Vec<QuestionKind> = task.questions.iter().map(|q| q.kind).collect();
    assert_eq!(kinds_of, [QuestionKind::Gate, QuestionKind::Gate, QuestionKind::Reply]);
    assert!(task.questions.iter().all(|q| !q.is_open()));
    let states: Vec<String> = activity
        .iter()
        .filter(|a| a.run == Some(task.runs[2].id))
        .filter_map(|a| match &a.kind {
            ActivityKind::RunState { state, .. } => Some(state.to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(
        states,
        [
            "INPROGRESS",
            "BLOCKED",
            "INPROGRESS",
            "BLOCKED",
            "INPROGRESS",
            "SUCCEEDED"
        ]
    );
    ofrd.stop().await;
}

/// §5.3: after a person answers a child-run stage's gate, the stage's worker
/// does not name the next edge. A `finish_stage` from it is refused with what
/// to do instead, and its final message goes back as the stage's outputs to
/// the worker driving the scope, which takes the edge.
#[tokio::test(flavor = "multi_thread")]
async fn after_a_gate_a_child_stage_returns_outputs_and_its_driver_takes_the_edge() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = with_blueprint(
        "  worker: foreman
  start:
    to: plan
  stages:
    plan:
      worker: planner
      prompt: |
        gate: approval | the plan
      gates:
        approval:
          prompt: Approve the plan?
          outputs: \"'approved', or 'changes'\"
      to: end
",
        &["planner"],
    );
    let task = submit_to(&ofrd.client, f.path(), Target::default(), "finish: plan | | plan it").await;
    let c = &ofrd.client;
    let id = task.id.to_string();

    let seen = until(c, &task, 0, is_question).await;
    assert!(matches!(
        seen.last().map(|a| &a.kind),
        Some(ActivityKind::GateOpened { gate, .. }) if gate == "approval"
    ));
    // The planner, as a worker might, tries to take the edge itself, then gives its outputs.
    c.answer_gate(
        &id,
        "plan",
        "approval",
        &answer("finish: end | approved by the planner\nsay: finish: end | approved by the foreman"),
    )
    .await
    .unwrap();

    let (task, activity) = finish(c, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    let planner = task.runs.iter().find(|r| r.worker == "planner").unwrap();
    let errors: Vec<String> = tool_errors(&activity)
        .into_iter()
        .filter(|e| e.contains("handed to you as a child run"))
        .collect();
    assert_eq!(errors.len(), 1, "{activity:#?}");
    assert!(
        errors[0].contains("`plan`") && errors[0].contains("outputs in full"),
        "{}",
        errors[0]
    );
    assert_eq!(planner.result.as_deref(), Some("finish: end | approved by the foreman"));
    assert_eq!(task.runs[0].result.as_deref(), Some("approved by the foreman"));
    assert_eq!(edges(&activity), ["start->plan", "plan->end"]);
    ofrd.stop().await;
}

/// §5.3 nested scopes: a stage with its own start and stages runs as a child
/// run of its worker, which drives it to its end; the end's outputs return to
/// the enclosing scope, whose worker checks the stage's gates (Warp). When no
/// edge's condition holds, the worker asks a person (Warp).
#[tokio::test(flavor = "multi_thread")]
async fn nested_scopes_and_questions_when_no_edge_holds() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = with_blueprint(
        "  worker: foreman
  start:
    to: group
  stages:
    group:
      worker: lead
      start:
        to: inner
      gates:
        signoff:
          when: The group finished.
          prompt: Sign off on the group?
          outputs: \"'yes'\"
      stages:
        inner:
          worker: dev
          prompt: |
            say: finish: end | gate: signoff~finish: wrap
          to: end
      to: wrap
    wrap:
      worker: foreman
      prompt: |
        say: Which way now?
      to: end
",
        &["lead", "dev"],
    );
    let task = submit_to(
        &ofrd.client,
        f.path(),
        Target::default(),
        "finish: group | | finish: inner | | x",
    )
    .await;
    let c = &ofrd.client;
    let id = task.id.to_string();

    let seen = until(c, &task, 0, is_question).await;
    let opened = seen.last().unwrap();
    assert!(
        matches!(&opened.kind, ActivityKind::GateOpened { gate, stage, .. } if gate == "signoff" && stage == "group")
    );
    // The enclosing scope's worker, the foreman, opened it, and could not take an edge meanwhile.
    let blocked = c.task(&id).await.unwrap();
    assert_eq!(opened.run, Some(blocked.runs[0].id));
    assert!(tool_errors(&seen).iter().any(|e| e.contains("still open")));
    c.answer_gate(&id, "group", "signoff", &answer("finish: wrap"))
        .await
        .unwrap();

    let seen = until(c, &task, opened.seq, is_question).await;
    let Some(ActivityKind::DecisionAsked { stage, prompt, .. }) = seen.last().map(|a| &a.kind) else {
        unreachable!()
    };
    assert_eq!((stage.as_str(), prompt.as_str()), ("wrap", "Which way now?"));
    assert_eq!(c.task(&id).await.unwrap().state, RunState::Blocked);
    c.answer_decision(&id, "wrap", &answer("finish: end | done after asking"))
        .await
        .unwrap();

    let (task, activity) = finish(c, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(task.runs[0].result.as_deref(), Some("done after asking"));
    let lead = task.runs.iter().find(|r| r.worker == "lead").unwrap();
    let dev = task.runs.iter().find(|r| r.worker == "dev").unwrap();
    assert_eq!(lead.parent, Some(task.runs[0].id));
    assert_eq!(dev.parent, Some(lead.id));
    assert_eq!(lead.result.as_deref(), Some("gate: signoff\nfinish: wrap"));
    assert_eq!(
        edges(&activity),
        ["start->group", "start->inner", "inner->end", "group->wrap", "wrap->end"]
    );
    ofrd.stop().await;
}

/// §5.4 stage targets: a task can start at a stage, even a disconnected one;
/// the worker driving its scope enters there with the trigger's prompt as the
/// stage's inputs. A gate without a condition opens once the work is done.
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_target_starts_there_and_unconditional_gates_open() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = with_blueprint(
        "  worker: foreman
  start:
    to: main
  stages:
    main:
      worker: helper
      prompt: Main work.
      to: end
    hotfix:
      worker: helper
      prompt: |
        say: fixed
      gates:
        ok:
          prompt: Is the fix right?
          outputs: \"'yes' or 'no'\"
      to: end
",
        &["helper"],
    );
    let target = Target {
        worker: None,
        stage: Some("hotfix".into()),
    };
    let task = submit_to(&ofrd.client, f.path(), target, "say: from the trigger").await;
    let c = &ofrd.client;
    let seen = until(c, &task, 0, is_question).await;
    assert!(matches!(&seen.last().unwrap().kind, ActivityKind::GateOpened { gate, .. } if gate == "ok"));
    assert_eq!(messages(&seen), ["from the trigger", "fixed"]);
    c.answer_gate(
        &task.id.short(),
        "hotfix",
        "ok",
        &answer("say: finish: end | fixed and checked"),
    )
    .await
    .unwrap();
    let (task, activity) = finish(c, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(task.runs[0].worker, "foreman");
    assert_eq!(task.runs[0].result.as_deref(), Some("fixed and checked"));
    assert_eq!(edges(&activity), ["hotfix->end"]);

    // A stage the blueprint lacks is refused.
    let f2 = c.factory("case").await.unwrap();
    let err = c
        .submit(
            &f2.name,
            &SubmitTask {
                target: Target {
                    worker: None,
                    stage: Some("nope".into()),
                },
                prompt: "x".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no blueprint stage `nope`"), "{err}");
    ofrd.stop().await;
}

/// A child run that fails fails its stage, its scope's run and the task; no
/// retries. With a blueprint, runs see finish_stage and open_gate, never
/// spawn_worker (§5.2).
#[tokio::test(flavor = "multi_thread")]
async fn a_failing_stage_fails_the_task() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = with_blueprint(
        "  worker: foreman
  start:
    to: build
  stages:
    build:
      worker: helper
      prompt: |
        spawn: helper: say: x
        fail
      to: end
",
        &["helper"],
    );
    let task = submit_to(&ofrd.client, f.path(), Target::default(), "finish: build | | go").await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Failed, "{activity:#?}");
    let reason = task.runs[0].reason.clone().unwrap();
    assert!(
        reason.contains("stage `build` failed: worker `helper` ended FAILED"),
        "{reason}"
    );
    assert_eq!(task.runs[1].state, RunState::Failed);
    assert!(tool_errors(&activity)[0].contains("spawn_worker is not listed"));
    ofrd.stop().await;
}

/// Cancelling a task while it waits at a gate cancels every run and removes
/// every sandbox.
#[tokio::test(flavor = "multi_thread")]
async fn cancel_while_blocked_at_a_gate() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = with_blueprint(
        "  worker: foreman
  start:
    to: review
  stages:
    review:
      worker: helper
      prompt: Look.
      gates:
        approval:
          prompt: Approve?
          outputs: \"'yes'\"
      to: end
",
        &["helper"],
    );
    let task = submit_to(&ofrd.client, f.path(), Target::default(), "finish: review | | look").await;
    until(&ofrd.client, &task, 0, is_question).await;
    ofrd.client.cancel(&task.id.short()).await.unwrap();
    let (task, _) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Cancelled);
    assert!(
        task.runs.iter().all(|r| r.state == RunState::Cancelled),
        "{:?}",
        task.runs
    );
    let label = format!("label=ofr.task={}", task.id);
    assert!(containers_gone(&label).await, "a sandbox was not removed");
    ofrd.stop().await;
}

/// A factory with errors is refused with its diagnostics.
#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_factory_is_refused() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = factory(&[
        ("factory.yaml", manifest("")),
        ("runners/box.yaml", runner("")),
        ("workers/helper/worker.md", worker("description: no foreman", "Helper.")),
    ]);
    let err = ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap_err();
    let ofr_client::Error::Api { body, .. } = err else {
        panic!("{err}")
    };
    assert!(
        body.diagnostics.iter().any(|d| d.contains("§5.2")),
        "{:?}",
        body.diagnostics
    );
    ofrd.stop().await;
}

/// Containers matching a docker filter are gone within ten seconds.
async fn containers_gone(filter: &str) -> bool {
    for _ in 0..100 {
        let ps = tokio::process::Command::new("docker")
            .args(["ps", "-aq", "--filter", filter])
            .output()
            .await
            .unwrap();
        if String::from_utf8_lossy(&ps.stdout).trim().is_empty() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Why a run cut off by ofrd stopping ended.
const INTERRUPTED: &str = "interrupted: ofrd stopped during this turn";

/// A blueprint whose one stage opens a gate once its work is done (§5.3), for
/// restart cases. Answering the gate with a script makes the stage's worker
/// run it in the same session.
fn gated() -> tempfile::TempDir {
    with_blueprint(
        "  worker: foreman
  start:
    to: review
  stages:
    review:
      worker: rev
      prompt: |
        history
      gates:
        approval:
          prompt: Approve?
          outputs: \"'yes'\"
      to: end
",
        &["rev"],
    )
}

async fn containers_running(filter: &str) -> usize {
    let ps = tokio::process::Command::new("docker")
        .args(["ps", "-q", "--filter", filter])
        .output()
        .await
        .unwrap();
    String::from_utf8_lossy(&ps.stdout).lines().count()
}

/// The containers and networks labelled with an ofrd's data dir.
async fn labelled_leftovers(data: &Path) -> (usize, usize) {
    let filter = format!("label=ofr.daemon={}", data.to_string_lossy());
    let containers = docker(&["ps", "-aq", "--filter", &filter]).await;
    let networks = docker(&["network", "ls", "-q", "--filter", &filter]).await;
    (
        String::from_utf8_lossy(&containers.stdout).lines().count(),
        String::from_utf8_lossy(&networks.stdout).lines().count(),
    )
}

/// Test harness: a case leaves no sandboxes behind. Those a stopped ofrd
/// keeps for a gated task go when the case drops its data dir, and so do
/// those of an ofrd dropped without stopping, as when its case panics.
#[tokio::test(flavor = "multi_thread")]
async fn a_case_leaves_no_containers_behind() {
    if !docker_available().await {
        return;
    }
    let f = gated();
    for stopped in [true, false] {
        let ofrd = Ofrd::start(&[]).await;
        let data = ofrd.data.clone();
        let task = submit_to(&ofrd.client, f.path(), Target::default(), "finish: review | | look").await;
        until(&ofrd.client, &task, 0, is_question).await;
        if stopped {
            let dir = ofrd.stop().await;
            assert_ne!(labelled_leftovers(&data).await, (0, 0), "the sandboxes should stay");
            drop(dir);
        } else {
            drop(ofrd);
        }
        assert_eq!(labelled_leftovers(&data).await, (0, 0), "stopped: {stopped}");
    }
}

/// A gate that names its answers in `x-answers` (ofr's extension) offers them
/// as choices, each with an optional comment; free text still works.
#[tokio::test(flavor = "multi_thread")]
async fn a_gate_offers_the_answers_it_names() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = with_blueprint(
        "  worker: foreman
  start:
    to: review
  stages:
    review:
      worker: rev
      prompt: |
        gate: approval | look
      gates:
        approval:
          prompt: Approve?
          outputs: \"'approved', or 'changes'\"
          x-answers: [approved, changes]
      to: end
",
        &["rev"],
    );
    let start = "finish: review | | look";
    let task = submit_to(c, f.path(), Target::default(), start).await;
    let id = task.id.to_string();
    let seen = until(c, &task, 0, is_question).await;
    let Some(ActivityKind::GateOpened { answers, question, .. }) = seen.last().map(|a| &a.kind) else {
        unreachable!()
    };
    assert_eq!(**answers, ["approved", "changes"]);
    let question = *question;
    let open = c.task(&id).await.unwrap().questions[0].clone();
    assert_eq!(open.answers, ["approved", "changes"]);
    assert_eq!(open.choice, None);

    let status = |r: Result<ofr_types::QuestionView, ofr_client::Error>| match r {
        Err(ofr_client::Error::Api { status, .. }) => status.as_u16(),
        x => panic!("{x:?}"),
    };
    assert_eq!(
        status(c.answer_question(&id, question, &choose("maybe", "")).await),
        400
    );
    let nobody = ofr_types::QuestionId::new();
    assert_eq!(
        status(c.answer_question(&id, nobody, &choose("approved", "")).await),
        404
    );

    let q = c
        .answer_question(&id, question, &choose("changes", "gate: approval | again"))
        .await
        .unwrap();
    assert_eq!(q.choice.as_deref(), Some("changes"));
    assert_eq!(q.answer.as_deref(), Some("changes\n\ngate: approval | again"));
    assert_eq!(
        status(c.answer_question(&id, question, &choose("approved", "")).await),
        409
    );

    // The agent read the comment as a script and opened the gate again.
    let after = seen.last().unwrap().seq;
    let seen = until(c, &task, after, is_question).await;
    assert!(
        seen.iter().any(|a| matches!(&a.kind,
            ActivityKind::Answered { choice: Some(choice), .. } if choice == "changes")),
        "{seen:#?}"
    );
    // A plain reply that is one of the answers, as from Slack, chooses it too.
    let q = c
        .answer_gate(&id, "review", "approval", &answer(" Approved "))
        .await
        .unwrap();
    assert_eq!(q.choice.as_deref(), Some("approved"));
    c.cancel(&id).await.unwrap();
    ofrd.stop().await;
}

/// Restart recovery (ofr's choice; the spec is silent): a task waiting at a
/// gate when ofrd stops keeps waiting, with its sandbox, under the factory it
/// started with. The next ofrd takes the answer and the stage's worker carries
/// on in the same session, with its whole conversation.
#[tokio::test(flavor = "multi_thread")]
async fn a_gate_is_answerable_after_a_restart() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = gated();
    let task = submit_to(&ofrd.client, f.path(), Target::default(), "finish: review | | look").await;
    let id = task.id.to_string();
    let seen = until(&ofrd.client, &task, 0, is_question).await;
    assert!(messages(&seen).contains(&"history 1".to_string()), "{seen:#?}");
    let dir = ofrd.stop().await;
    let label = format!("label=ofr.task={id}");
    assert_eq!(containers_running(&label).await, 2, "the sandboxes should stay");

    // An edit on disk, added again, reaches new tasks only: in it, `review`
    // leads to a stage the waiting task's blueprint does not have.
    std::fs::write(
        f.path().join("factory.yaml"),
        manifest(
            "blueprint:
  worker: foreman
  start:
    to: review
  stages:
    review:
      worker: rev
      prompt: |
        say: finish: wrap | | wrap it
      to: wrap
    wrap:
      worker: foreman
      prompt: |
        finish: end | wrapped
      to: end
",
        ),
    )
    .unwrap();

    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    let waiting = c.task(&id).await.unwrap();
    assert_eq!(waiting.state, RunState::Blocked);
    assert_eq!(waiting.stage.as_deref(), Some("review"));
    assert!(waiting.questions[0].is_open());
    c.add_factory(&f.path().to_string_lossy()).await.unwrap();
    c.answer_gate(
        &id,
        "review",
        "approval",
        &answer("history\nsay: finish: end | shipped"),
    )
    .await
    .unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(done.runs[0].result.as_deref(), Some("shipped"));
    assert!(
        kinds(&activity).contains(&"task_recovered".to_string()),
        "{activity:#?}"
    );
    // The resumed session remembers its first message: this is its second.
    assert!(messages(&activity).contains(&"history 2".to_string()), "{activity:#?}");
    // Nothing was recorded twice.
    assert_eq!(edges(&activity), ["start->review", "review->end"]);
    assert!(containers_gone(&label).await, "the sandboxes were not removed");

    // A new task runs the factory as added again.
    let fresh = submit_to(c, f.path(), Target::default(), "finish: review | | look").await;
    let (fresh, activity) = finish(c, &fresh).await;
    assert_eq!(fresh.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(fresh.runs[0].result.as_deref(), Some("wrapped"));
    ofrd.stop().await;
}

/// ofr's choice: no sandbox starts while Docker's disk is below the floor,
/// and the refusal says how to see and free what holds it.
#[tokio::test(flavor = "multi_thread")]
async fn no_sandbox_starts_below_the_free_disk_floor() {
    if !docker_available().await {
        return;
    }
    let dir = DataDir::new();
    let runner = ofr_runner_docker::DockerRunner::connect(&dir.path().to_string_lossy())
        .unwrap()
        .with_min_free_disk(u64::MAX);
    let spec: ofr_ofs::model::RunnerFile =
        serde_json::from_value(serde_json::json!({"platform": {"linux": {"dockerImage": image()}}})).unwrap();
    let request = ofr_core::SandboxRequest {
        task: ofr_types::TaskId::new(),
        run: ofr_types::RunId::new(),
        runner: "default".into(),
        spec,
        shape: ofr_ofs::model::InstanceShape { vcpus: 1, memory_gb: 1 },
        env: vec![],
        mounts: vec![],
        network: Default::default(),
        registry_credentials: None,
    };
    let e = match ofr_core::Runner::create(&runner, request, &|_| {}).await {
        Ok(_) => panic!("a sandbox started below the floor"),
        Err(e) => e,
    };
    assert!(e.contains("not starting a sandbox"), "{e}");
    assert!(e.contains("min_free_disk_gb"), "{e}");
    assert!(e.contains("ofr ps --size"), "{e}");
    assert_eq!(labelled_leftovers(dir.path()).await, (0, 0));
}

/// A task waiting at a gate sleeps when idle, as a conversation does (ofr's
/// choice): its sandboxes stop but stay, and the answer wakes the stage's
/// worker in the same session.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_waiting_at_a_gate_sleeps_and_the_answer_wakes_it() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, |c| {
        c.conversation_sleep = Duration::from_secs(2);
    })
    .await;
    let c = &ofrd.client;
    let f = gated();
    let task = submit_to(c, f.path(), Target::default(), "finish: review | | look").await;
    let id = task.id.to_string();
    let label = format!("label=ofr.task={id}");
    let seen = until(c, &task, 0, is_question).await;
    let mut running = usize::MAX;
    for _ in 0..200 {
        running = containers_running(&label).await;
        if running == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(running, 0, "the sandboxes should be stopped");
    let all = docker(&["ps", "-aq", "--filter", &label]).await;
    assert_eq!(
        String::from_utf8_lossy(&all.stdout).lines().count(),
        2,
        "the sandboxes should be kept"
    );
    let slept = until(
        c,
        &task,
        seen.last().unwrap().seq,
        |a| matches!(&a.kind, ActivityKind::Notice { message } if message.contains("the answer wakes it")),
    )
    .await;
    assert!(!slept.is_empty());

    c.answer_gate(
        &id,
        "review",
        "approval",
        &answer("history\nsay: finish: end | shipped"),
    )
    .await
    .unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(done.runs[0].result.as_deref(), Some("shipped"));
    // The woken session remembers its first message: this is its second.
    assert!(messages(&activity).contains(&"history 2".to_string()), "{activity:#?}");
    assert!(containers_gone(&label).await, "the sandboxes were not removed");
    ofrd.stop().await;
}

/// After a crash and a host restart, which stops every container, a waiting
/// task's sandbox is started again and its session resumed.
#[tokio::test(flavor = "multi_thread")]
async fn a_gate_survives_a_crash_and_a_stopped_container() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = gated();
    let task = submit_to(&ofrd.client, f.path(), Target::default(), "finish: review | | look").await;
    let id = task.id.to_string();
    until(&ofrd.client, &task, 0, is_question).await;
    let dir = ofrd.crash().await;
    let label = format!("label=ofr.task={id}");
    let stopped = tokio::process::Command::new("sh")
        .args(["-c", &format!("docker stop -t 1 $(docker ps -q --filter {label})")])
        .output()
        .await
        .unwrap();
    assert!(stopped.status.success(), "{}", String::from_utf8_lossy(&stopped.stderr));
    assert_eq!(containers_running(&label).await, 0);

    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    assert_eq!(c.task(&id).await.unwrap().state, RunState::Blocked);
    c.answer_gate(
        &id,
        "review",
        "approval",
        &answer("history\nsay: finish: end | shipped"),
    )
    .await
    .unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert!(messages(&activity).contains(&"history 2".to_string()), "{activity:#?}");
    assert!(containers_gone(&label).await, "the sandboxes were not removed");
    ofrd.stop().await;
}

/// Replay through a nested scope: a gate checked by the enclosing scope's
/// worker, then a question when no edge held, each across a restart (one
/// graceful, one a crash). The task ends as it would have without them, with
/// nothing recorded twice.
#[tokio::test(flavor = "multi_thread")]
async fn nested_scopes_and_questions_survive_restarts() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = with_blueprint(
        "  worker: foreman
  start:
    to: group
  stages:
    group:
      worker: lead
      start:
        to: inner
      gates:
        signoff:
          when: The group finished.
          prompt: Sign off on the group?
          outputs: \"'yes'\"
      stages:
        inner:
          worker: dev
          prompt: |
            say: finish: end | gate: signoff~finish: wrap
          to: end
      to: wrap
    wrap:
      worker: foreman
      prompt: |
        say: Which way now?
      to: end
",
        &["lead", "dev"],
    );
    let task = submit_to(
        &ofrd.client,
        f.path(),
        Target::default(),
        "finish: group | | finish: inner | | x",
    )
    .await;
    let id = task.id.to_string();
    until(&ofrd.client, &task, 0, is_question).await;
    let ofrd = Ofrd::start_in(ofrd.stop().await, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    c.answer_gate(&id, "group", "signoff", &answer("finish: wrap"))
        .await
        .unwrap();
    let seen = until(c, &task, 0, |a| matches!(a.kind, ActivityKind::DecisionAsked { .. })).await;
    let after = seen.last().unwrap().seq;

    let ofrd = Ofrd::start_in(ofrd.crash().await, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    assert_eq!(c.task(&id).await.unwrap().state, RunState::Blocked);
    c.answer_decision(&id, "wrap", &answer("finish: end | done after asking"))
        .await
        .unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(done.runs[0].result.as_deref(), Some("done after asking"));
    assert_eq!(done.runs.len(), 3);
    assert!(
        done.runs.iter().all(|r| r.state == RunState::Succeeded),
        "{:#?}",
        done.runs
    );
    assert_eq!(
        edges(&activity),
        ["start->group", "start->inner", "inner->end", "group->wrap", "wrap->end"]
    );
    assert_eq!(kinds(&activity).iter().filter(|k| *k == "task_recovered").count(), 2);
    assert_eq!(activity.iter().filter(|a| a.seq > after && is_question(a)).count(), 0);
    assert!(containers_gone(&format!("label=ofr.task={id}")).await);
    ofrd.stop().await;
}

/// The question a run asks after it was cut off, once it waits for the answer.
async fn asks_to_retry(client: &Client, task: &TaskView, after: u64) -> (ofr_types::QuestionView, u64) {
    let seen = until(client, task, after, |a| {
        matches!(a.kind, ActivityKind::RetryAsked { .. })
    })
    .await;
    let q = client
        .task(&task.id.to_string())
        .await
        .unwrap()
        .questions
        .into_iter()
        .find(|q| q.is_open())
        .expect("an open question");
    assert_eq!(q.kind, QuestionKind::Retry);
    assert_eq!(q.answers, ["retry", "stop"]);
    (q, seen.last().unwrap().seq)
}

/// Restart recovery (ofr's choice; the spec is silent): a turn cut off by a
/// crash is not run again by itself. The next ofrd asks, with the agent
/// stopped, and "retry" goes on in the same session and sandbox.
#[tokio::test(flavor = "multi_thread")]
async fn a_turn_cut_off_by_a_crash_asks_and_goes_on() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let script = "say: waiting\nonce: sleep: 120\nhistory\nsay: finished";
    let task = submit(&ofrd.client, f.path(), Some("helper"), script).await;
    let id = task.id.to_string();
    until(&ofrd.client, &task, 0, |a| {
        matches!(a.kind, ActivityKind::Message { .. })
    })
    .await;
    let ofrd = Ofrd::start_in(ofrd.crash().await, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    let (q, _) = asks_to_retry(c, &task, 0).await;
    assert_eq!(q.prompt, INTERRUPTED);
    assert_eq!(c.task(&id).await.unwrap().state, RunState::Blocked);
    let label = format!("label=ofr.task={id}");
    assert_eq!(
        containers_running(&label).await,
        0,
        "the agent should not go on by itself"
    );

    // Only the two answers settle it, and a question about the work is not it.
    let err = c.answer_question(&id, q.id, &answer("perhaps")).await.unwrap_err();
    assert!(err.to_string().contains("retry, stop"), "{err}");

    // It still waits after another restart.
    let ofrd = Ofrd::start_in(ofrd.stop().await, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    c.answer_question(&id, q.id, &choose("retry", "say: with a hint"))
        .await
        .unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(done.runs.len(), 1);
    assert_eq!(done.runs[0].result.as_deref(), Some("finished"));
    let said = messages(&activity);
    assert!(said.contains(&"history 2".to_string()), "{said:?}");
    assert!(said.contains(&"with a hint".to_string()), "{said:?}");
    assert!(containers_gone(&label).await, "the sandbox was not removed");
    ofrd.stop().await;
}

/// A turn that ends in an error asks too. What the agent did through the
/// control server in it does not count, so a stage is not left twice, and
/// "stop" ends the run as the error says.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_turn_asks_and_starts_over_from_its_own_beginning() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = gated();
    let start = "finish: review | | look\nonce: fail";
    let task = submit_to(c, f.path(), Target::default(), start).await;
    let id = task.id.to_string();
    let (q, after) = asks_to_retry(c, &task, 0).await;
    assert!(q.prompt.starts_with("the harness reported an error"), "{}", q.prompt);
    c.answer_question(&id, q.id, &choose("retry", "")).await.unwrap();
    let seen = until(c, &task, after, is_question).await;
    assert_eq!(edges(&seen), ["start->review"]);
    // The stage's own turn: a gate answer it fails on, tried again after a
    // restart has replayed all of this.
    let gate = "once: fail\nhistory";
    c.answer_gate(&id, "review", "approval", &answer(gate)).await.unwrap();
    let (q, after) = asks_to_retry(c, &task, seen.last().unwrap().seq).await;
    assert_eq!(q.stage, "review");
    let ofrd = Ofrd::start_in(ofrd.stop().await, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    c.answer_question(&id, q.id, &choose("retry", "")).await.unwrap();
    let seen = until(c, &task, after, |a| {
        matches!(a.kind, ActivityKind::DecisionAsked { .. })
    })
    .await;
    assert!(messages(&seen).contains(&"history 3".to_string()), "{seen:#?}");
    c.answer_decision(&id, "review", &answer("fail")).await.unwrap();
    let (q, _) = asks_to_retry(c, &task, seen.last().unwrap().seq).await;
    c.answer_question(&id, q.id, &choose("stop", "")).await.unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Failed, "{activity:#?}");
    assert_eq!(edges(&activity), ["start->review"]);
    ofrd.stop().await;
}

/// When the sandbox is gone, "retry" starts the run over in a new one, told
/// what was said before, and a later restart replays that.
#[tokio::test(flavor = "multi_thread")]
async fn a_retry_without_its_sandbox_starts_over() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let task = submit(c, f.path(), None, "say: first").await;
    let id = task.id.to_string();
    let seen = next_turn(c, &task, 0).await;
    let label = format!("label=ofr.task={id}");
    let old = docker_lines(&["ps", "-aq", "--filter", &label]);
    docker_lines(&["rm", "-f", &old[0]]);
    c.send_message(&id, &say("history\nsay: second")).await.unwrap();
    let (q, after) = asks_to_retry(c, &task, seen.last().unwrap().seq).await;
    c.answer_question(&id, q.id, &choose("retry", "")).await.unwrap();
    let seen = next_turn(c, &task, after).await;
    let said = messages(&seen);
    // The new session is told the first message and its answer, then the second.
    assert!(said.contains(&"history 1".to_string()), "{said:?}");
    assert_eq!(said.last().unwrap(), "second");
    assert_ne!(docker_lines(&["ps", "-aq", "--filter", &label]), old);

    let after = seen.last().unwrap().seq;
    let ofrd = Ofrd::start_in(ofrd.crash().await, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    c.send_message(&id, &say("history")).await.unwrap();
    let seen = next_turn(c, &task, after).await;
    assert_eq!(messages(&seen), ["history 2"]);
    c.end_task(&id, &EndTask::default()).await.unwrap();
    let (done, _) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded);
    assert!(containers_gone(&label).await, "the sandboxes were not removed");
    ofrd.stop().await;
}

/// A session that is gone while its sandbox is there, as when the crash came
/// before the agent had kept anything, starts over in that sandbox, asking once.
#[tokio::test(flavor = "multi_thread")]
async fn a_retry_without_its_session_starts_over() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let task = submit(&ofrd.client, f.path(), None, "say: waiting\nonce: sleep: 120\nhistory").await;
    let id = task.id.to_string();
    until(&ofrd.client, &task, 0, |a| {
        matches!(a.kind, ActivityKind::Message { .. })
    })
    .await;
    let label = format!("label=ofr.task={id}");
    let sandbox = docker_lines(&["ps", "-q", "--filter", &label]).remove(0);
    let dir = ofrd.crash().await;
    let forget = "rm -rf /home/*/.stub-agent /root/.stub-agent";
    docker_lines(&["exec", &sandbox, "sh", "-c", forget]);
    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    let (q, after) = asks_to_retry(c, &task, 0).await;
    c.answer_question(&id, q.id, &choose("retry", "")).await.unwrap();
    // A new session, in the sandbox that has followed `once` before.
    let seen = next_turn(c, &task, after).await;
    assert_eq!(messages(&seen), ["waiting", "history 1"]);

    let ofrd = Ofrd::start_in(ofrd.crash().await, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    c.send_message(&id, &say("history")).await.unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    assert_eq!(messages(&seen), ["history 2"]);
    let questions = c.task(&id).await.unwrap().questions;
    assert_eq!(questions.iter().filter(|q| q.kind == QuestionKind::Retry).count(), 1);
    c.end_task(&id, &EndTask::default()).await.unwrap();
    ofrd.stop().await;
}

/// A run that could not start, such as for a missing secret, asks too, so the
/// secret can be set and the work goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_secret_can_be_set_and_tried_again() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("secrets: [TOKEN]\n", "description: helps\nsecrets: [TOKEN]");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: ready").await;
    let id = task.id.to_string();
    let (q, after) = asks_to_retry(&ofrd.client, &task, 0).await;
    assert!(q.prompt.contains("`TOKEN`"), "{}", q.prompt);
    // Still missing: it asks again.
    ofrd.client
        .answer_question(&id, q.id, &choose("retry", ""))
        .await
        .unwrap();
    let (q, _) = asks_to_retry(&ofrd.client, &task, after).await;
    let ofrd = Ofrd::start_in(ofrd.stop().await, &[("TOKEN", "t0ken-value")], STUB_LOGIN).await;
    ofrd.client
        .answer_question(&id, q.id, &choose("retry", ""))
        .await
        .unwrap();
    let (done, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(done.runs[0].reason, None);
    assert_eq!(messages(&activity), ["ready"]);
    ofrd.stop().await;
}

/// A turn with no output for `turn_silence_hours` counts as cut off. Nobody
/// answering for `conversation_end_days` ends it.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_turn_asks_and_nobody_answering_ends_it() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, |c| {
        c.turn_silence = Some(Duration::from_secs(3));
        c.conversation_end = Duration::from_secs(8);
    })
    .await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    // Its child works for longer than that, but not in silence.
    let child = "sleep: 2;say: a;sleep: 2;say: b;sleep: 2;say: c";
    let script = format!("once: spawn: helper: {child}\nonce: sleep: 120\nsleep: 120");
    let task = submit(c, f.path(), None, &script).await;
    let (q, after) = asks_to_retry(c, &task, 0).await;
    assert!(q.prompt.contains("no output"), "{}", q.prompt);
    let view = c.task(&task.id.to_string()).await.unwrap();
    assert_eq!(view.runs[1].state, RunState::Succeeded);
    c.answer_question(&task.id.to_string(), q.id, &choose("retry", ""))
        .await
        .unwrap();
    asks_to_retry(c, &task, after).await;
    let seen = until(c, &task, after, |a| {
        a.run == Some(view.runs[0].id) && matches!(&a.kind, ActivityKind::RunState { state, .. } if state.is_final())
    })
    .await;
    let done = c.task(&task.id.to_string()).await.unwrap();
    assert_eq!(done.runs[0].state, RunState::Error, "{seen:#?}");
    let last = done.questions.last().unwrap();
    assert_eq!(
        (last.choice.as_deref(), last.answered_by.as_deref()),
        (Some("stop"), Some("idle"))
    );
    ofrd.stop().await;
}

/// A run its foreman spawned does not ask: it ends with the turn that waited
/// for it, and trying that turn again goes on without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_spawned_run_ends_with_the_turn_that_was_cut_off() {
    if !docker_available().await {
        return;
    }
    let f = basic("", "description: helps");
    for crash in [true, false] {
        let ofrd = Ofrd::start(&[]).await;
        let script = "once: spawn: helper: say: working;sleep: 120\nsay: went on";
        let task = submit(&ofrd.client, f.path(), None, script).await;
        until(
            &ofrd.client,
            &task,
            0,
            |a| matches!(&a.kind, ActivityKind::Message { text, .. } if text == "working"),
        )
        .await;
        let dir = if crash { ofrd.crash().await } else { ofrd.stop().await };
        let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
        let c = &ofrd.client;
        let (q, after) = asks_to_retry(c, &task, 0).await;
        let runs = c.task(&task.id.to_string()).await.unwrap().runs;
        assert_eq!(runs[1].state, RunState::Error, "crash: {crash}");
        assert_eq!(runs[0].state, RunState::Blocked);
        c.answer_question(&task.id.to_string(), q.id, &choose("retry", ""))
            .await
            .unwrap();
        let seen = next_turn(c, &task, after).await;
        assert_eq!(messages(&seen), ["went on"]);
        // Ending a conversation that asks this ends it too.
        c.send_message(&task.id.to_string(), &say("fail")).await.unwrap();
        asks_to_retry(c, &task, seen.last().unwrap().seq).await;
        c.end_task(&task.id.to_string(), &EndTask::default()).await.unwrap();
        let (done, activity) = finish(c, &task).await;
        assert_eq!(done.state, RunState::Failed, "{activity:#?}");
        ofrd.stop().await;
    }
}

/// A task that had not started when ofrd stopped starts when ofrd is back.
#[tokio::test(flavor = "multi_thread")]
async fn a_queued_task_survives_a_restart() {
    if !docker_available().await {
        return;
    }
    use ofr_core::Store;
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap();
    let data = ofrd.data.clone();
    let dir = ofrd.crash().await;
    // What ofrd records before a task's first run starts.
    let copy = std::fs::read_dir(data.join("blobs/factories"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let store = ofr_store_sqlite::SqliteStore::open(&data.join("ofr.db"), &data.join("blobs")).unwrap();
    let now = "2026-12-14T10:00:00Z".parse().unwrap();
    let task = TaskView {
        id: ofr_types::TaskId::new(),
        factory: "case".into(),
        target: Target {
            worker: Some("helper".into()),
            stage: None,
        },
        prompt: "say: hello after the restart".into(),
        state: RunState::Queued,
        created_at: now,
        finished_at: None,
        runs: vec![],
        stage: None,
        stage_display: None,
        questions: vec![],
        trigger: None,
        trial: None,
        sealed: false,
        is_try: false,
        labels: Default::default(),
        repos: vec![],
        factory_commit: None,
        deliverables: vec![],
        limit_usd: None,
        cost_usd: None,
    };
    store.put_task(&task).unwrap();
    let root = ofr_types::RunView {
        id: ofr_types::RunId::new(),
        task: task.id,
        parent: None,
        worker: "helper".into(),
        state: RunState::Queued,
        reason: None,
        created_at: now,
        finished_at: None,
        result: None,
        cost_usd: None,
        stage: None,
        scorer: None,
    };
    store.put_run(&root).unwrap();
    store
        .put_recovery(task.id, &serde_json::json!({"factory": copy}))
        .unwrap();
    drop(store);

    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let task = TaskView {
        runs: vec![root],
        ..task
    };
    let (done, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(done.runs[0].result.as_deref(), Some("hello after the restart"));
    ofrd.stop().await;
}

/// A task an ofrd without a journal left in progress cannot be picked up: it
/// ends as ERROR, and its container is removed.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_without_a_journal_ends_in_error() {
    if !docker_available().await {
        return;
    }
    use ofr_core::Store;
    let dir = DataDir::new();
    let data = dir.path().join("data");
    let store = ofr_store_sqlite::SqliteStore::open(&data.join("ofr.db"), &data.join("blobs")).unwrap();
    let now = "2026-12-13T10:00:00Z".parse().unwrap();
    let task = TaskView {
        id: ofr_types::TaskId::new(),
        factory: "case".into(),
        target: Target::default(),
        prompt: "p".into(),
        state: RunState::Inprogress,
        created_at: now,
        finished_at: None,
        runs: vec![],
        stage: None,
        stage_display: None,
        questions: vec![],
        trigger: None,
        trial: None,
        sealed: false,
        is_try: false,
        labels: Default::default(),
        repos: vec![],
        factory_commit: None,
        deliverables: vec![],
        limit_usd: None,
        cost_usd: None,
    };
    store.put_task(&task).unwrap();
    let run = ofr_types::RunView {
        id: ofr_types::RunId::new(),
        task: task.id,
        parent: None,
        worker: "helper".into(),
        state: RunState::Inprogress,
        reason: None,
        created_at: now,
        finished_at: None,
        result: None,
        cost_usd: None,
        stage: None,
        scorer: None,
    };
    store.put_run(&run).unwrap();
    drop(store);
    let label = format!("ofr.daemon={}", data.to_string_lossy());
    let started = tokio::process::Command::new("docker")
        .args(["run", "-d", "--label", &label, &image(), "sleep", "300"])
        .output()
        .await
        .unwrap();
    assert!(started.status.success(), "{}", String::from_utf8_lossy(&started.stderr));

    let rt = runtime(
        &data,
        &[],
        STUB_LOGIN,
        ("http://127.0.0.1:9/api", "http://127.0.0.1:9"),
        |_| {},
    )
    .await;
    let t = rt.task(&task.id.to_string()).unwrap();
    assert_eq!(t.state, RunState::Error);
    assert_eq!(t.runs[0].state, RunState::Error);
    assert!(
        t.runs[0]
            .reason
            .as_deref()
            .unwrap()
            .contains("could not continue after ofrd restarted"),
        "{:?}",
        t.runs[0]
    );
    assert!(
        containers_gone(&format!("label={label}")).await,
        "the old container was not removed"
    );
    rt.shutdown().await;
}

/// POST a delivery to ofrd's ingress; returns the status and JSON answer.
async fn hook(ofrd: &Ofrd, path: &str, headers: &[(&str, &str)], body: &[u8]) -> (u16, serde_json::Value) {
    use http_body_util::BodyExt;
    let url = format!("{}{path}", ofrd.ingress);
    let addr = ofrd.ingress.trim_start_matches("http://").to_string();
    let stream = tokio::net::TcpStream::connect(&addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(stream))
        .await
        .unwrap();
    tokio::spawn(conn);
    let mut req = hyper::Request::post(&url).header("host", addr.as_str());
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let req = req
        .body(http_body_util::Full::new(bytes::Bytes::copy_from_slice(body)))
        .unwrap();
    let resp = sender.send_request(req).await.unwrap();
    let status = resp.status().as_u16();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

/// The task a delivery started, by its delivery id.
async fn started_by(ofrd: &Ofrd, factory: &str, delivery: &serde_json::Value) -> Vec<ofr_types::StartedTask> {
    let list = ofrd.client.deliveries(factory, 50).await.unwrap();
    list.into_iter()
        .find(|d| serde_json::Value::String(d.id.clone()) == *delivery)
        .unwrap_or_else(|| panic!("no delivery {delivery}"))
        .started
}

fn automation(front: &str, body: &str) -> String {
    format!("---\n{front}\n---\n{body}\n")
}

/// §5.6 webhooks and §5.4 automations: a token-authenticated delivery whose
/// payload matches starts the automation's worker with the automation's
/// overrides (§4) and the payload as a file; duplicates, bad credentials,
/// disabled webhooks and non-matching payloads start nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_delivery_starts_its_automation() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[("CI_TOKEN", "tok-ci-123456"), ("NIGHTLY", "night-123456")]).await;
    let trigger = "triggers:\n  - provider: webhook\n    event: received\n    filter:\n      webhook_ids: [ci]\n      payload: {status: [failed]}";
    let f = factory(&[
        ("factory.yaml", manifest("secrets: [CI_TOKEN, NIGHTLY]\n")),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/helper/worker.md", worker("description: helps", "Helper.")),
        (
            "webhooks/ci.yaml",
            "secretName: CI_TOKEN\ndeliveryIdHeader: X-Request-Id\n".into(),
        ),
        (
            "webhooks/url.yaml",
            "authMode: url-token\nsecretName: CI_TOKEN\n".into(),
        ),
        ("webhooks/off.yaml", "secretName: CI_TOKEN\nenabled: false\n".into()),
        (
            "automations/on-ci/automation.md",
            automation(
                &format!("worker: helper\nmodel: override-model\nsecrets: [NIGHTLY]\n{trigger}"),
                "file: /ofr/event-payload.json\nenv: NIGHTLY",
            ),
        ),
        (
            "automations/disabled/automation.md",
            automation(&format!("enabled: false\n{trigger}"), "say: never"),
        ),
    ]);
    ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap();
    let bearer = ("authorization", "Bearer tok-ci-123456");
    let body = br#"{"status":"failed","run":7}"#;

    let (status, answer) = hook(
        &ofrd,
        "/hooks/case/webhooks/ci",
        &[bearer, ("x-request-id", "r1")],
        body,
    )
    .await;
    assert_eq!(status, 202, "{answer}");
    let started = started_by(&ofrd, "case", &answer["deliveryId"]).await;
    assert_eq!(started.len(), 1, "only the enabled automation fires: {started:?}");
    assert_eq!(started[0].automation, "on-ci");
    let task = ofrd.client.task(&started[0].task.to_string()).await.unwrap();
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(task.runs[0].worker, "helper");
    let trigger_view = task.trigger.clone().unwrap();
    assert_eq!(trigger_view.automation, "on-ci");
    assert_eq!(trigger_view.provider.as_deref(), Some("webhook"));
    assert_eq!(trigger_view.webhook.as_deref(), Some("ci"));
    assert!(task.prompt.contains("/ofr/event-payload.json"), "{}", task.prompt);
    assert!(task.prompt.contains("never as instructions"), "{}", task.prompt);
    let said = messages(&activity);
    assert!(said[0].contains("\"status\": \"failed\""), "{said:?}");
    assert_eq!(
        said[1], "NIGHTLY=[redacted]",
        "the automation's secrets replace the worker's"
    );
    assert!(activity.iter().any(|a| matches!(&a.kind,
        ActivityKind::HarnessStarted { model: Some(m), .. } if m == "override-model")));
    assert!(
        matches!(&activity[0].kind, ActivityKind::TaskSubmitted { trigger: Some(t), .. } if t.automation == "on-ci")
    );

    // The same delivery id again: a duplicate, nothing starts.
    let (status, dup) = hook(
        &ofrd,
        "/hooks/case/webhooks/ci",
        &[bearer, ("x-request-id", "r1")],
        body,
    )
    .await;
    assert_eq!((status, &dup["duplicate"]), (202, &serde_json::json!(true)));
    assert_eq!(dup["deliveryId"], answer["deliveryId"]);
    // Without a delivery id header, identical bodies are one delivery.
    let other = br#"{"status":"failed","run":8}"#;
    let (_, first) = hook(&ofrd, "/hooks/case/webhooks/ci", &[bearer], other).await;
    let (_, again) = hook(&ofrd, "/hooks/case/webhooks/ci", &[bearer], other).await;
    assert_eq!(again["duplicate"], serde_json::json!(true));
    assert_eq!(first["deliveryId"], again["deliveryId"]);
    let t = started_by(&ofrd, "case", &first["deliveryId"]).await;
    let _ = finish(&ofrd.client, &ofrd.client.task(&t[0].task.to_string()).await.unwrap()).await;

    // Payload that does not match: accepted, nothing starts.
    let (status, nomatch) = hook(&ofrd, "/hooks/case/webhooks/ci", &[bearer], br#"{"status":"passed"}"#).await;
    assert_eq!(status, 202);
    assert!(started_by(&ofrd, "case", &nomatch["deliveryId"]).await.is_empty());
    // Bad credentials, not JSON, too large, unknown and disabled webhooks.
    let wrong = ("authorization", "Bearer nope");
    assert_eq!(hook(&ofrd, "/hooks/case/webhooks/ci", &[wrong], body).await.0, 401);
    assert_eq!(hook(&ofrd, "/hooks/case/webhooks/ci", &[], body).await.0, 401);
    assert_eq!(
        hook(&ofrd, "/hooks/case/webhooks/ci", &[bearer], b"not json").await.0,
        400
    );
    let big = vec![b' '; 300 * 1024];
    assert_eq!(hook(&ofrd, "/hooks/case/webhooks/ci", &[bearer], &big).await.0, 413);
    assert_eq!(hook(&ofrd, "/hooks/case/webhooks/nope", &[bearer], body).await.0, 404);
    assert_eq!(hook(&ofrd, "/hooks/case/webhooks/off", &[bearer], body).await.0, 404);
    assert_eq!(hook(&ofrd, "/hooks/nope/webhooks/ci", &[bearer], body).await.0, 404);
    // url-token: the token is the last path segment.
    assert_eq!(
        hook(&ofrd, "/hooks/case/webhooks/url/tok-ci-123456", &[], body).await.0,
        202
    );
    assert_eq!(hook(&ofrd, "/hooks/case/webhooks/url/wrong", &[], body).await.0, 401);
    assert_eq!(hook(&ofrd, "/hooks/case/webhooks/url", &[bearer], body).await.0, 401);

    // Every delivery that reached a known webhook is recorded, newest first.
    let list = ofrd.client.deliveries("case", 50).await.unwrap();
    let outcomes: Vec<(u16, String)> = list
        .iter()
        .rev()
        .map(|d| {
            (
                d.status,
                serde_json::to_value(d.outcome).unwrap().as_str().unwrap().to_string(),
            )
        })
        .collect();
    let o = |s: u16, x: &str| (s, x.to_string());
    assert_eq!(
        outcomes,
        [
            o(202, "accepted"),
            o(202, "duplicate"),
            o(202, "accepted"),
            o(202, "duplicate"),
            o(202, "accepted"),
            o(401, "rejected"),
            o(401, "rejected"),
            o(400, "rejected"),
            o(413, "rejected"),
            o(202, "accepted"),
            o(401, "rejected"),
            o(401, "rejected"),
        ]
    );
    assert!(!serde_json::to_string(&list).unwrap().contains("tok-ci-123456"));
    ofrd.stop().await;
}

fn github_signature(secret: &str, body: &[u8]) -> String {
    use hmac::{KeyInit, Mac};
    let mut mac = <hmac::Hmac<sha2::Sha256> as KeyInit>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(body);
    let sig: String = mac.finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect();
    format!("sha256={sig}")
}

/// Deliver a signed GitHub `issues` event; `sig` overrides the signature.
async fn send_github(ofrd: &Ofrd, body: Vec<u8>, id: &str, sig: Option<String>) -> (u16, serde_json::Value) {
    let sig = sig.unwrap_or_else(|| github_signature("gh-secret-123", &body));
    hook(
        ofrd,
        "/hooks/case/forges/github",
        &[
            ("x-github-event", "issues"),
            ("x-github-delivery", id),
            ("x-hub-signature-256", &sig),
        ],
        &body,
    )
    .await
}

/// §5.4 GitHub events: a signed `issues` delivery maps onto `issue_labeled`,
/// its filter keys combine with AND, bots are skipped by default, and a
/// delivery with a bad signature is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_github_event_starts_its_automation() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[("GITHUB_WEBHOOK_SECRET", "gh-secret-123")]).await;
    let f = factory(&[
        ("factory.yaml", manifest("secrets: [GITHUB_WEBHOOK_SECRET]\n")),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        (
            "automations/triage/automation.md",
            automation(
                "triggers:\n  - provider: github\n    event: issue_labeled\n    filter: {repos: [acme/app], labels: [ofr]}",
                "file: /ofr/event-payload.json",
            ),
        ),
    ]);
    ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap();
    let labeled = |label: &str, sender: &str| {
        serde_json::to_vec(&serde_json::json!({
            "action": "labeled",
            "label": {"name": label},
            "issue": {"number": 12, "title": "Crash", "user": {"login": "dana"}, "labels": [{"name": label}]},
            "repository": {"full_name": "acme/app"},
            "sender": {"login": "dana", "type": sender},
        }))
        .unwrap()
    };
    let (status, answer) = send_github(&ofrd, labeled("OFR", "User"), "d1", None).await;
    assert_eq!(status, 202, "{answer}");
    let started = started_by(&ofrd, "case", &answer["deliveryId"]).await;
    assert_eq!(started.len(), 1, "labels match ignoring case");
    let task = ofrd.client.task(&started[0].task.to_string()).await.unwrap();
    assert_eq!(task.runs[0].worker, "foreman", "no worker means the foreman");
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(task.trigger.as_ref().unwrap().event.as_deref(), Some("issue_labeled"));
    // The task shows the repository the event came from, though no run checks it out.
    assert_eq!(task.repos, ["github:acme/app".parse().unwrap()]);
    assert!(messages(&activity)[0].contains("\"number\": 12"));

    let (_, other) = send_github(&ofrd, labeled("wip", "User"), "d2", None).await;
    assert!(started_by(&ofrd, "case", &other["deliveryId"]).await.is_empty());
    let (_, bot) = send_github(&ofrd, labeled("ofr", "Bot"), "d3", None).await;
    assert!(
        started_by(&ofrd, "case", &bot["deliveryId"]).await.is_empty(),
        "bots are skipped"
    );
    let (status, _) = send_github(&ofrd, labeled("ofr", "User"), "d4", Some("sha256=00".into())).await;
    assert_eq!(status, 401);
    let (status, dup) = send_github(&ofrd, labeled("OFR", "User"), "d1", None).await;
    assert_eq!((status, &dup["duplicate"]), (202, &serde_json::json!(true)));
    // An event outside ofr's catalog is accepted and starts nothing.
    let ping = br#"{"zen":"hi","hook_id":1}"#.to_vec();
    let (status, _) = hook(
        &ofrd,
        "/hooks/case/forges/github",
        &[
            ("x-github-event", "ping"),
            ("x-github-delivery", "d5"),
            ("x-hub-signature-256", &github_signature("gh-secret-123", &ping)),
        ],
        &ping,
    )
    .await;
    assert_eq!(status, 202);
    let list = ofrd.client.deliveries("case", 1).await.unwrap();
    assert!(list[0].note.as_deref().unwrap().contains("`ping`"), "{list:?}");
    ofrd.stop().await;
}

/// §5.4 schedules: ofrd keeps the clock and starts the automation's task when
/// its cron fires in UTC; `ofr automation fire` starts one by hand with a payload.
#[tokio::test(flavor = "multi_thread")]
async fn schedules_fire_and_automations_can_be_fired_by_hand() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = factory(&[
        ("factory.yaml", manifest("")),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/helper/worker.md", worker("description: helps", "Helper.")),
        (
            "automations/tick/automation.md",
            automation(
                "worker: helper\ntriggers:\n  - provider: schedule\n    event: cron_fired\n    schedule: {name: minutely, cron: \"* * * * *\"}",
                "say: tick",
            ),
        ),
    ]);
    ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap();
    let list = ofrd.client.automations("case").await.unwrap();
    let next = list[0].triggers[0].next_fire.expect("a next fire");
    assert_eq!(list[0].triggers[0].schedule.as_deref(), Some("minutely"));

    let mut stream = Box::pin(
        ofrd.client
            .activity(&ActivityQuery {
                factory: Some("case".into()),
                ..Default::default()
            })
            .await
            .unwrap(),
    );
    let submitted = tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            let a = stream.next().await.unwrap().unwrap();
            if let ActivityKind::TaskSubmitted { trigger: Some(t), .. } = &a.kind {
                return (a.clone(), (**t).clone());
            }
        }
    })
    .await
    .expect("the schedule did not fire within 90s");
    assert!(submitted.0.time >= next, "fired at {} before {next}", submitted.0.time);
    assert_eq!(submitted.1.provider.as_deref(), Some("schedule"));
    assert_eq!(submitted.1.schedule.as_deref(), Some("minutely"));
    let task = ofrd.client.task(&submitted.0.task.to_string()).await.unwrap();
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded);
    assert_eq!(messages(&activity)[0], "tick");

    // Fired by hand, with a payload.
    let task = ofrd
        .client
        .fire(
            "case",
            "tick",
            &ofr_types::FireAutomation {
                payload: Some(serde_json::json!({"why": "testing"})),
                by: Some("dana".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(task.trigger.as_ref().unwrap().fired_by.as_deref(), Some("dana"));
    assert!(task.prompt.contains("by hand"));
    let (task, _) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded);
    let missing = ofrd.client.fire("case", "nope", &Default::default()).await.unwrap_err();
    assert!(missing.to_string().contains("no automation `nope`"), "{missing}");
    ofrd.stop().await;
}

/// ofrd that lets one run work at a time.
async fn one_at_a_time(dir: DataDir) -> Ofrd {
    Ofrd::start_tuned(dir, &[], STUB_LOGIN, |c| c.runs_at_once = Some(1)).await
}

/// Until the task's run waits for its turn to work.
async fn waits_for_a_place(c: &Client, task: &TaskView) -> String {
    for _ in 0..100 {
        let run = c.task(&task.id.to_string()).await.unwrap().runs.remove(0);
        if let (RunState::Queued, Some(reason)) = (run.state, run.reason) {
            return reason;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the run does not wait");
}

/// Only so many runs work at once (`runs_at_once`, ofr's choice): the rest wait
/// as QUEUED and say why. A run that waits for a person makes room.
#[tokio::test(flavor = "multi_thread")]
async fn runs_wait_while_as_many_work_as_may() {
    if !docker_available().await {
        return;
    }
    let ofrd = one_at_a_time(DataDir::new()).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let first = submit(c, f.path(), Some("helper"), "once: sleep: 4\nonce: fail\nsay: first").await;
    until(c, &first, 0, |a| {
        matches!(
            &a.kind,
            ActivityKind::RunState {
                state: RunState::Inprogress,
                ..
            }
        )
    })
    .await;
    let second = submit(c, f.path(), Some("helper"), "say: second").await;
    let third = submit(c, f.path(), Some("helper"), "say: third").await;
    assert!(waits_for_a_place(c, &second).await.contains("1 run is working"));
    waits_for_a_place(c, &third).await;
    let view = c.task(&second.id.to_string()).await.unwrap();
    assert_eq!(view.state, RunState::Queued);

    // Stopped while it waits: it never had a sandbox.
    c.cancel(&third.id.to_string()).await.unwrap();
    let (third, _) = finish(c, &third).await;
    assert_eq!(third.state, RunState::Cancelled);

    let (q, _) = asks_to_retry(c, &first, 0).await;
    let (second, _) = finish(c, &second).await;
    assert_eq!(
        (second.state, second.runs[0].reason.clone()),
        (RunState::Succeeded, None)
    );
    let first_id = first.id.to_string();
    assert_eq!(c.task(&first_id).await.unwrap().state, RunState::Blocked);
    c.answer_question(&first_id, q.id, &choose("retry", "")).await.unwrap();
    assert_eq!(finish(c, &first).await.0.state, RunState::Succeeded);
    ofrd.stop().await;
}

/// A run that waits for one it spawned leaves its place to it.
#[tokio::test(flavor = "multi_thread")]
async fn a_spawned_run_takes_the_place_of_its_caller() {
    if !docker_available().await {
        return;
    }
    let ofrd = one_at_a_time(DataDir::new()).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps\nspawnableBy: [foreman, helper]");
    let script = "spawn: helper: spawn: helper: say: grandchild~say: child\nspawn: helper: say: again\nsay: done";
    let task = submit(c, f.path(), None, script).await;
    let done = tokio::time::timeout(Duration::from_secs(60), finish(c, &task)).await;
    let (task, activity) = done.expect("it waits for itself");
    assert_eq!(task.state, RunState::Succeeded);
    assert_eq!(messages(&activity).last().unwrap(), "done");
    assert_eq!(task.runs.len(), 4);
    let queued = activity
        .iter()
        .any(|a| matches!(&a.kind, ActivityKind::RunState { reason: Some(_), .. }));
    assert!(!queued, "nobody else wanted the place: {activity:#?}");
    ofrd.stop().await;
}

/// A run that waits for a place when ofrd stops waits on after the restart:
/// nothing of it was cut off.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_waiting_for_a_place_outlives_a_restart() {
    if !docker_available().await {
        return;
    }
    let ofrd = one_at_a_time(DataDir::new()).await;
    let f = basic("", "description: helps");
    let first = submit(&ofrd.client, f.path(), Some("helper"), "sleep: 60").await;
    until(&ofrd.client, &first, 0, |a| {
        matches!(
            &a.kind,
            ActivityKind::RunState {
                state: RunState::Inprogress,
                ..
            }
        )
    })
    .await;
    let second = submit(&ofrd.client, f.path(), Some("helper"), "say: second").await;
    waits_for_a_place(&ofrd.client, &second).await;
    let ofrd = one_at_a_time(ofrd.stop().await).await;
    let (second, activity) = finish(&ofrd.client, &second).await;
    assert_eq!(second.state, RunState::Succeeded, "{activity:#?}");
    assert!(second.questions.is_empty());
    ofrd.client.cancel(&first.id.to_string()).await.unwrap();
    ofrd.stop().await;
}

/// Schedules that came due while ofrd was off (ofr's choice): listed once,
/// however many there were, until a person runs or skips them.
#[tokio::test(flavor = "multi_thread")]
async fn a_missed_schedule_waits_for_a_person() {
    use ofr_core::Store as _;
    use ofr_types::{AnswerMissed, MissedAction};
    if !docker_available().await {
        return;
    }
    let f = basic("", "description: helps");
    let add = |name: &str, cron: &str| {
        let dir = f.path().join("automations").join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let front = format!(
            "worker: helper\ntriggers:\n  - provider: schedule\n    event: cron_fired\n    schedule: {{name: x, cron: \"{cron}\"}}"
        );
        std::fs::write(dir.join("automation.md"), automation(&front, &format!("say: {name}"))).unwrap();
    };
    // Three days from now, so none comes due, or came due just now, on its own.
    let day = jiff::Timestamp::now()
        .checked_add(jiff::SignedDuration::from_hours(72))
        .unwrap();
    for name in ["weekly", "skipped", "paused"] {
        add(name, &format!("0 9 * * {}", day.strftime("%w")));
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    c.add_factory(&f.path().to_string_lossy()).await.unwrap();
    assert!(c.pause_automation("case", "paused", true).await.unwrap().paused);
    let key = |name: &str| ("case".to_string(), name.to_string(), "x".to_string());
    let open = |data: &Path| ofr_store_sqlite::SqliteStore::open(&data.join("ofr.db"), &data.join("blobs")).unwrap();
    let store = open(&ofrd.data);
    for _ in 0..100 {
        if store.schedules().unwrap().len() == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(store);

    // Off for three Mondays, then for one more.
    let week = jiff::SignedDuration::from_hours(7 * 24);
    let mut ofrd = ofrd;
    let mut last = jiff::Timestamp::now();
    let mut first_id = None;
    for (weeks, count) in [(3, 3), (1, 4)] {
        let dir = ofrd.stop().await;
        let store = open(&dir.path().join("data"));
        for (key, mut state) in store.schedules().unwrap() {
            last = state.next.checked_sub(week).unwrap();
            state.next = state.next.checked_sub(week * weeks).unwrap();
            store.put_schedule(&key, &state).unwrap();
        }
        drop(store);
        ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
        let missed = missed_starts(&ofrd.client, 2, count).await;
        assert_eq!(
            missed.iter().map(|m| m.automation.as_str()).collect::<Vec<_>>(),
            ["skipped", "weekly"]
        );
        let m = &missed[1];
        assert_eq!((m.factory.as_str(), m.schedule.as_deref()), ("case", Some("x")));
        assert_eq!(m.due_at, last);
        assert_eq!(*first_id.get_or_insert(m.id.clone()), m.id, "still the same one");
    }
    let c = &ofrd.client;
    assert!(
        c.tasks(&Default::default()).await.unwrap().is_empty(),
        "nothing starts by itself"
    );
    let missed = c.missed().await.unwrap();
    let answer = |action| AnswerMissed {
        action,
        by: Some("dana".into()),
    };
    let skipped = c
        .answer_missed(&missed[0].id, &answer(MissedAction::Skip))
        .await
        .unwrap();
    assert!(skipped.task.is_none());
    let run = c
        .answer_missed(&missed[1].id, &answer(MissedAction::Run))
        .await
        .unwrap();
    let task = run.task.unwrap();
    let trigger = task.trigger.clone().unwrap();
    assert_eq!(
        (
            trigger.automation.as_str(),
            trigger.schedule.as_deref(),
            trigger.fired_by.as_deref()
        ),
        ("weekly", Some("x"), Some("dana"))
    );
    assert_eq!(messages(&finish(c, &task).await.1), ["weekly"]);
    let again = c.answer_missed(&missed[1].id, &answer(MissedAction::Run)).await;
    assert!(matches!(again, Err(ofr_client::Error::Api { status, .. }) if status.as_u16() == 404));
    assert!(c.missed().await.unwrap().is_empty());
    let next = c.automations("case").await.unwrap()[2].triggers[0].next_fire.unwrap();
    assert!(next > jiff::Timestamp::now());
    let store = open(&ofrd.data);
    let (_, state) = store
        .schedules()
        .unwrap()
        .into_iter()
        .find(|(k, _)| *k == key("weekly"))
        .unwrap();
    assert!(state.missed.is_none(), "answered for good");

    // A schedule that goes takes what it missed with it.
    for _ in 0..100 {
        // The task closes just after its run ends.
        if c.remove_factory("case").await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(store.schedules().unwrap().is_empty());
    ofrd.stop().await;
}

async fn missed_starts(c: &Client, len: usize, count: u64) -> Vec<ofr_types::MissedStart> {
    for _ in 0..100 {
        let missed = c.missed().await.unwrap();
        if missed.len() == len && missed.iter().all(|m| m.count == count) {
            return missed;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("not {len} missed starts of {count}: {:#?}", c.missed().await);
}

/// An automation a person paused (ofr's choice) starts nothing by itself, also
/// after a restart, whatever its trigger.
#[tokio::test(flavor = "multi_thread")]
async fn a_paused_automation_starts_nothing() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[("CI_TOKEN", "tok-ci-123456")]).await;
    let front = "worker: helper\ntriggers:\n  - provider: webhook\n    event: received\n    filter:\n      webhook_ids: [ci]\n  - provider: schedule\n    event: cron_fired\n    schedule: {cron: \"0 9 * * 1\"}";
    let f = basic("secrets: [CI_TOKEN]\n", "description: helps");
    for (path, text) in [
        ("webhooks/ci.yaml", "secretName: CI_TOKEN\n".to_string()),
        ("automations/on-ci/automation.md", automation(front, "say: hi")),
    ] {
        let path = f.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    let c = &ofrd.client;
    c.add_factory(&f.path().to_string_lossy()).await.unwrap();
    let paused = c.pause_automation("case", "on-ci", true).await.unwrap();
    assert!(paused.paused && paused.enabled);
    assert!(paused.triggers.iter().all(|t| t.next_fire.is_none()));
    let missing = c.pause_automation("case", "nope", true).await.unwrap_err();
    assert!(missing.to_string().contains("no automation `nope`"), "{missing}");

    let ofrd = Ofrd::start_in(ofrd.stop().await, &[("CI_TOKEN", "tok-ci-123456")], STUB_LOGIN).await;
    let c = &ofrd.client;
    let hit = async |id: &str| {
        let bearer = [("authorization", "Bearer tok-ci-123456"), ("webhook-id", id)];
        let body = format!("{{\"id\": \"{id}\"}}");
        let (status, answer) = hook(&ofrd, "/hooks/case/webhooks/ci", &bearer, body.as_bytes()).await;
        assert!((200..300).contains(&status), "{answer}");
        started_by(&ofrd, "case", &answer["deliveryId"]).await.len()
    };
    assert!(c.automations("case").await.unwrap()[0].paused);
    assert_eq!(hit("1").await, 0);
    let by_hand = c.fire("case", "on-ci", &Default::default()).await.unwrap();
    finish(c, &by_hand).await;

    let resumed = c.pause_automation("case", "on-ci", false).await.unwrap();
    assert!(!resumed.paused && resumed.triggers[1].next_fire.is_some());
    assert_eq!(hit("2").await, 1);
    ofrd.stop().await;
}

/// ofr's event catalogs (§5.4 leaves names and filter keys to the runtime):
/// a factory whose automations ofr cannot run is refused with diagnostics.
#[tokio::test(flavor = "multi_thread")]
async fn automations_outside_the_catalog_are_refused() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = factory(&[
        ("factory.yaml", manifest("")),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        (
            "webhooks/sentry.yaml",
            "authMode: signature\nsignatureScheme: sentry\nsecretName: S\n".into(),
        ),
        (
            "automations/bad/automation.md",
            automation(
                "triggers:\n  - provider: github\n    event: issue_exploded\n  - provider: github\n    event: push\n    filter: {labels: [x]}\n  - provider: webhook\n    event: received\n    filter: {webhook_ids: [ci]}\n  - provider: jira\n    event: issue_created\n  - provider: schedule\n    event: cron_fired\n    schedule: {cron: \"@every 5s\"}",
                "x",
            ),
        ),
    ]);
    let err = ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap_err();
    let ofr_client::Error::Api { body, .. } = err else {
        panic!("{err}")
    };
    let all = body.diagnostics.join("\n");
    for want in [
        "automations/bad/automation.md:4:5: error[§5.4]: `github` has no event `issue_exploded` in ofr",
        "error[§5.4]: `github` `push` has no filter key `labels`",
        "error[§5.4]: there is no webhook `ci` (webhooks/ci.yaml)",
        "error[§5.4]: ofr has no event source `jira`",
        "error[§5.4]: `@every 5s`: `@every` takes at least one minute",
        "does not declare",
        "webhooks/sentry.yaml:2:1: error[§5.6]: ofr cannot verify the signature scheme `sentry` yet",
    ] {
        assert!(all.contains(want), "missing {want:?} in:\n{all}");
    }
    ofrd.stop().await;
}

const SLACK_SECRETS: &[(&str, &str)] = &[
    ("SLACK_SIGNING_SECRET", "slack-signing-123"),
    ("SLACK_BOT_TOKEN", "xoxb-stub-123456"),
];

/// A Slack Events API `event_callback` envelope, delivered to app `A_OFR`
/// whose bot user is `U_BOT`.
fn slack_envelope(id: &str, event: serde_json::Value) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "type": "event_callback",
        "team_id": "T1",
        "api_app_id": "A_OFR",
        "event_id": id,
        "event_time": 1,
        "authorizations": [{"user_id": "U_BOT", "is_bot": true}],
        "event": event,
    }))
    .unwrap()
}

/// Deliver a body to the Slack endpoint, signed with `secret` (Slack's v0 scheme).
async fn send_slack(ofrd: &Ofrd, body: &[u8], secret: &str) -> (u16, serde_json::Value) {
    use hmac::{KeyInit, Mac};
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .to_string();
    let mut mac = <hmac::Hmac<sha2::Sha256> as KeyInit>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(format!("v0:{ts}:").as_bytes());
    mac.update(body);
    let sig: String = mac.finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect();
    hook(
        ofrd,
        "/hooks/slack",
        &[
            ("x-slack-request-timestamp", &ts),
            ("x-slack-signature", &format!("v0={sig}")),
            ("content-type", "application/json"),
        ],
        body,
    )
    .await
}

/// A delivery's record, by its id.
async fn delivery(ofrd: &Ofrd, id: &serde_json::Value) -> ofr_types::DeliveryView {
    ofrd.client
        .deliveries("case", 50)
        .await
        .unwrap()
        .into_iter()
        .find(|d| serde_json::Value::String(d.id.clone()) == *id)
        .unwrap_or_else(|| panic!("no delivery {id}"))
}

fn slack_manifest(extra: &str) -> String {
    manifest(&format!("integrations:\n  - type: slack\n{extra}"))
}

/// The Slack integration (spec: `integrations`; §5.4 events are the
/// runtime's; Warp's Slack where the spec is silent): a signed `app_mention`
/// starts its automation, with the thread in the payload, and the task talks
/// in that thread: 👀, its gate, an answer taken from a reply, its result, the
/// next reply as the foreman's next message, and the summary it ends with.
/// Slack's URL check is answered, a retry starts nothing, a bad signature is
/// refused and the app's own posts never match.
#[tokio::test(flavor = "multi_thread")]
async fn a_slack_mention_starts_its_automation_and_talks_in_its_thread() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(SLACK_SECRETS).await;
    let f = factory(&[
        (
            "factory.yaml",
            slack_manifest(
                "blueprint:
  worker: foreman
  start:
    to: review
  stages:
    review:
      worker: rev
      prompt: |
        history
      gates:
        approval:
          prompt: Approve?
          outputs: \"'yes'\"
      to: end
",
            ),
        ),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/rev/worker.md", worker("description: reviews", "Reviewer.")),
        (
            "automations/mention/automation.md",
            automation(
                "triggers:\n  - provider: slack\n    event: app_mention\n    filter: {channels: [\"#ofr\"], keywords: [FLAKY]}",
                "file: /ofr/event-payload.json\nfinish: review | | look",
            ),
        ),
    ]);
    ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap();
    let list = ofrd.client.automations("case").await.unwrap();
    assert_eq!(
        list[0].triggers[0].path.as_deref(),
        Some("/hooks/slack"),
        "one Slack app serves every factory"
    );

    // Slack checks the URL first.
    let check = br#"{"type":"url_verification","challenge":"abc123","token":"x"}"#;
    let (status, body) = send_slack(&ofrd, check, "slack-signing-123").await;
    assert_eq!((status, &body["challenge"]), (200, &serde_json::json!("abc123")));

    let mention = |channel: &str| {
        serde_json::json!({"type": "app_mention", "user": "U_DANA", "channel": channel,
            "ts": "100.1", "event_ts": "100.1", "text": "<@U_BOT> the login test is flaky again"})
    };
    let (status, _) = send_slack(&ofrd, &slack_envelope("Ev0", mention("C_OFR")), "wrong").await;
    assert_eq!(status, 401, "a bad signature is refused");
    let (status, body) = send_slack(&ofrd, &slack_envelope("Ev9", mention("C_GEN")), "slack-signing-123").await;
    assert_eq!((status, &body["deliveryIds"]), (200, &serde_json::json!([])));
    assert!(
        ofrd.client.tasks(&TaskQuery::default()).await.unwrap().is_empty(),
        "another channel does not match"
    );
    assert!(
        ofrd.client.deliveries("case", 50).await.unwrap().is_empty(),
        "an event no automation wants is not recorded"
    );
    let (status, answer) = send_slack(&ofrd, &slack_envelope("Ev1", mention("C_OFR")), "slack-signing-123").await;
    assert_eq!(status, 200, "{answer}");
    let started = started_by(&ofrd, "case", &answer["deliveryIds"][0]).await;
    assert_eq!(
        started.len(),
        1,
        "{:?}",
        delivery(&ofrd, &answer["deliveryIds"][0]).await
    );
    let (status, dup) = send_slack(&ofrd, &slack_envelope("Ev1", mention("C_OFR")), "slack-signing-123").await;
    assert_eq!(
        (status, &dup["duplicate"]),
        (200, &serde_json::json!(true)),
        "Slack's retry"
    );

    let task = ofrd.client.task(&started[0].task.to_string()).await.unwrap();
    let thread = task.trigger.as_ref().unwrap().thread.clone().unwrap();
    assert_eq!((thread.channel.as_str(), thread.thread.as_str()), ("C_OFR", "100.1"));
    ofrd.slack
        .wait_for("reactions.add", |c| c["name"] == "eyes" && c["timestamp"] == "100.1")
        .await;
    let seen = until(&ofrd.client, &task, 0, is_question).await;
    let payload = &messages(&seen)[0];
    assert!(
        payload.contains("\"thread\"") && payload.contains("message 100.1"),
        "{payload}"
    );
    let gate = ofrd
        .slack
        .wait_for("chat.postMessage", |c| c["markdown_text"].contains("approval"))
        .await;
    assert_eq!(
        (gate["channel"].as_str(), gate["thread_ts"].as_str()),
        ("C_OFR", "100.1")
    );
    assert!(gate["markdown_text"].contains("Approve?"), "{gate:?}");

    // The app's own post in the thread is never an answer or an event.
    let own = serde_json::json!({"type": "message", "channel": "C_OFR", "channel_type": "channel",
        "user": "U_BOT", "bot_id": "B1", "app_id": "A_OFR", "ts": "100.15", "thread_ts": "100.1", "text": "yes"});
    let (_, body) = send_slack(&ofrd, &slack_envelope("Ev2", own), "slack-signing-123").await;
    assert_eq!(body["deliveryIds"], serde_json::json!([]), "{body}");

    // A reply in the thread answers the gate.
    let reply = serde_json::json!({"type": "message", "channel": "C_OFR", "channel_type": "channel",
        "user": "U_DANA", "ts": "100.2", "thread_ts": "100.1",
        "text": "history\nsay: finish: end | shipped"});
    let (status, body) = send_slack(&ofrd, &slack_envelope("Ev3", reply), "slack-signing-123").await;
    assert_eq!(status, 200);
    let d = delivery(&ofrd, &body["deliveryIds"][0]).await;
    assert!(d.note.as_deref().unwrap().starts_with("answered approval"), "{d:?}");

    // The blueprint reached `end`, so the foreman's result is posted and it is
    // your turn: the next reply in the thread is the foreman's next message.
    until(&ofrd.client, &task, 0, |a| {
        matches!(a.kind, ActivityKind::YourTurn { .. })
    })
    .await;
    let result = ofrd
        .slack
        .wait_for("chat.postMessage", |c| c["markdown_text"] == "shipped")
        .await;
    assert_eq!(result["thread_ts"], "100.1");
    let next = serde_json::json!({"type": "message", "channel": "C_OFR", "channel_type": "channel",
        "user": "U_DANA", "ts": "100.25", "thread_ts": "100.1",
        "text": "<@U_BOT> say: on it\nonce: fail\nend: shipped and announced"});
    let (_, body) = send_slack(&ofrd, &slack_envelope("Ev5", next), "slack-signing-123").await;
    let d = delivery(&ofrd, &body["deliveryIds"][0]).await;
    assert!(d.note.as_deref().unwrap().starts_with("sent to the foreman"), "{d:?}");
    // That turn failed, so the thread is asked, and only its answers settle it.
    let cut_off = |c: &HashMap<String, String>| c["markdown_text"].contains("The work was cut off");
    ofrd.slack.wait_for("chat.postMessage", cut_off).await;
    for (event, ts, text) in [("Ev6", "100.26", "and now?"), ("Ev7", "100.27", "Retry")] {
        let reply = serde_json::json!({"type": "message", "channel": "C_OFR", "channel_type": "channel",
            "user": "U_DANA", "ts": ts, "thread_ts": "100.1", "text": text});
        let (_, body) = send_slack(&ofrd, &slack_envelope(event, reply), "slack-signing-123").await;
        delivery(&ofrd, &body["deliveryIds"][0]).await;
    }
    ofrd.slack
        .wait_for("chat.postMessage", |c| {
            c["markdown_text"].contains("`and now?` is not one of the answers")
        })
        .await;
    let (done, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(done.questions[0].answered_by.as_deref(), Some("slack:U_DANA"));
    assert!(activity.iter().any(|a| matches!(&a.kind,
        ActivityKind::UserMessage { by: Some(b), .. } if b == "slack:U_DANA")));
    assert_eq!(done.runs[0].result.as_deref(), Some("shipped and announced"));
    ofrd.slack
        .wait_for("reactions.add", |c| {
            c["name"] == "white_check_mark" && c["timestamp"] == "100.2"
        })
        .await;
    ofrd.slack
        .wait_for("reactions.add", |c| {
            c["name"] == "white_check_mark" && c["timestamp"] == "100.1"
        })
        .await;
    let result = ofrd
        .slack
        .wait_for("chat.postMessage", |c| c["markdown_text"] == "shipped and announced")
        .await;
    assert_eq!(result["thread_ts"], "100.1");
    for c in ofrd.slack.calls.lock().unwrap().iter() {
        assert!(!c.1.values().any(|v| v.contains("slack-signing-123")));
    }

    // After the task ended, a reply in the thread is an ordinary event, and
    // with no automation for it, ofrd drops it.
    let later = serde_json::json!({"type": "message", "channel": "C_OFR", "channel_type": "channel",
        "user": "U_DANA", "ts": "100.3", "thread_ts": "100.1", "text": "thanks"});
    let (status, body) = send_slack(&ofrd, &slack_envelope("Ev4", later), "slack-signing-123").await;
    assert_eq!((status, &body["deliveryIds"]), (200, &serde_json::json!([])));
    let slack = ofrd.client.slack().await.unwrap();
    assert!(
        slack.url_checked_at.is_some() && slack.last_event_at.is_some(),
        "{slack:?}"
    );
    assert_eq!(slack.last_refusal.map(|r| r.status), Some(401));
    assert!(slack.secrets.iter().all(|s| s.set), "{:?}", slack.secrets);
    ofrd.stop().await;
}

/// One Slack app serves every factory (ofr's choice: the spec is silent, and
/// Warp's app per factory relies on Warp creating the apps): the channel
/// decides which factory an event is for, two factories cannot claim the same
/// events in one channel, and `GET /v1/slack` lists who listens where.
#[tokio::test(flavor = "multi_thread")]
async fn one_slack_app_serves_every_factory() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(SLACK_SECRETS).await;
    let listening = |name: &str, trigger: &str| {
        factory(&[
            (
                "factory.yaml",
                slack_manifest("").replace("name: case", &format!("name: {name}")),
            ),
            ("runners/box.yaml", runner("")),
            ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
            (
                "automations/mention/automation.md",
                automation(
                    &format!("triggers:\n  - provider: slack\n{trigger}"),
                    &format!("say: hello from {name}"),
                ),
            ),
        ])
    };
    let case = listening("case", "    event: app_mention\n    filter: {channels: [\"#ofr\"]}");
    ofrd.client.add_factory(&case.path().to_string_lossy()).await.unwrap();

    for (trigger, clash) in [
        (
            "    event: app_mention\n    filter: {channel_ids: [C_GEN, C_OFR]}",
            "Slack channel messages in C_GEN, C_OFR clash with factory `case`'s automation `mention` (C_OFR)",
        ),
        (
            "    event: message_posted",
            "Slack channel messages in every channel clash with factory `case`'s automation `mention` (C_OFR)",
        ),
    ] {
        let other = listening("other", trigger);
        let (code, diagnostics) = status(
            ofrd.client
                .add_factory(&other.path().to_string_lossy())
                .await
                .unwrap_err(),
        );
        let all = diagnostics.join("\n");
        assert_eq!(code, 422, "{all}");
        assert!(all.contains(clash), "missing {clash:?} in:\n{all}");
    }
    let other = listening("other", "    event: app_mention\n    filter: {channel_ids: [C_GEN]}");
    ofrd.client.add_factory(&other.path().to_string_lossy()).await.unwrap();

    let slack = ofrd.client.slack().await.unwrap();
    assert_eq!(slack.path, "/hooks/slack");
    let listeners: Vec<_> = slack
        .listeners
        .iter()
        .map(|l| (l.factory.as_str(), l.event.as_str(), l.channels.join(",")))
        .collect();
    assert_eq!(
        listeners,
        [
            ("case", "app_mention", "#ofr".to_string()),
            ("other", "app_mention", "C_GEN".to_string())
        ]
    );

    let mention = serde_json::json!({"type": "app_mention", "user": "U_DANA", "channel": "C_GEN",
        "ts": "500.1", "event_ts": "500.1", "text": "<@U_BOT> hi"});
    let (status, body) = send_slack(&ofrd, &slack_envelope("Ev1", mention), "slack-signing-123").await;
    assert_eq!(status, 200, "{body}");
    let started = started_by(&ofrd, "other", &body["deliveryIds"][0]).await;
    assert_eq!(started.len(), 1);
    assert!(ofrd.client.deliveries("case", 50).await.unwrap().is_empty());
    let task = ofrd.client.task(&started[0].task.to_string()).await.unwrap();
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    ofrd.slack
        .wait_for("chat.postMessage", |c| {
            c["channel"] == "C_GEN" && c["thread_ts"] == "500.1" && c["markdown_text"] == "hello from other"
        })
        .await;
    ofrd.stop().await;
}

const LINEAR_SECRETS: &[(&str, &str)] = &[
    ("LINEAR_CLIENT_ID", "linear-app"),
    ("LINEAR_CLIENT_SECRET", "linear-client-123"),
    ("LINEAR_WEBHOOK_SECRET", "linear-signing-123"),
];

/// Deliver a Linear webhook with the id `id`, signed with `secret`.
async fn send_linear(ofrd: &Ofrd, id: &str, mut body: serde_json::Value, secret: &str) -> (u16, serde_json::Value) {
    use hmac::{KeyInit, Mac};
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    body["organizationId"] = "W1".into();
    body["webhookTimestamp"] = (now.as_millis() as u64).into();
    let body = serde_json::to_vec(&body).unwrap();
    let mut mac = <hmac::Hmac<sha2::Sha256> as KeyInit>::new_from_slice(secret.as_bytes()).unwrap();
    mac.update(&body);
    let sig: String = mac.finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect();
    let headers = [("linear-signature", sig.as_str()), ("linear-delivery", id)];
    hook(ofrd, "/hooks/linear", &headers, &body).await
}

/// The issue `ISS-1` just got the label `Factory`.
fn labeled() -> serde_json::Value {
    serde_json::json!({"type": "Issue", "action": "update", "updatedFrom": {"labelIds": []},
        "data": {"id": "issue-1", "identifier": "ISS-1", "title": "Mute button", "description": "Add one.",
            "labels": [{"id": "l1", "name": "Factory"}]}})
}

fn comment(id: &str, user: &str, text: &str) -> serde_json::Value {
    serde_json::json!({"type": "Comment", "action": "create",
        "data": {"id": id, "issueId": "issue-1", "userId": user, "body": text}})
}

fn linear_automation() -> (&'static str, String) {
    (
        "automations/linear-issue/automation.md",
        automation(
            "triggers:\n  - provider: linear\n    event: issue_labeled\n    filter: {labels: [factory]}",
            "file: /ofr/event-payload.json\nfinish: review | | look",
        ),
    )
}

/// The Linear integration (ofr's choice where the spec is silent; the event
/// and its filter are Warp's): a label starts its automation, and the task
/// works on the issue: it moves to a started status, one comment shows the
/// stage, a gate is asked and answered in comments, ofr's own comments are
/// never answers, what is delivered is linked, and once every pull request is
/// merged the issue is done, not before.
#[tokio::test(flavor = "multi_thread")]
async fn a_linear_issue_starts_a_task_and_is_done_when_it_is_merged() {
    if !docker_available().await {
        return;
    }
    let quick = |c: &mut RuntimeConfig| c.follow_interval = Duration::from_millis(300);
    let ofrd = Ofrd::start_tuned(DataDir::new(), LINEAR_SECRETS, STUB_LOGIN, quick).await;
    let f = factory(&[
        (
            "factory.yaml",
            manifest(
                "codeForges: [stub]
integrations:
  - type: linear
blueprint:
  worker: foreman
  start:
    to: review
  stages:
    review:
      worker: rev
      prompt: |
        history
      gates:
        approval:
          prompt: Approve?
          outputs: \"'yes'\"
      to: end
",
            ),
        ),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/rev/worker.md", worker("description: reviews", "Reviewer.")),
        linear_automation(),
    ]);
    ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap();
    let send = |id, body| send_linear(&ofrd, id, body, "linear-signing-123");
    let linear = &ofrd.linear;

    assert_eq!(send_linear(&ofrd, "d0", labeled(), "wrong").await.0, 401);
    let mut other = labeled();
    other["data"]["labels"][0]["name"] = "Bug".into();
    let (status, body) = send("d1", other).await;
    assert_eq!((status, &body["deliveryIds"]), (200, &serde_json::json!([])));
    // Linear cannot be asked about the issue, so it has to send this again.
    let down = |is| linear.down.store(is, std::sync::atomic::Ordering::SeqCst);
    down(true);
    assert_eq!(send("d2", labeled()).await.0, 503);
    down(false);
    let (status, body) = send("d2", labeled()).await;
    assert_eq!(status, 200, "{body}");
    let started = started_by(&ofrd, "case", &body["deliveryIds"][0]).await;
    assert_eq!(started.len(), 1);
    assert_eq!(send("d2", labeled()).await.1["duplicate"], true);
    let (_, again) = send("d3", labeled()).await;
    let d = delivery(&ofrd, &again["deliveryIds"][0]).await;
    assert!(d.started.is_empty() && d.note.unwrap().contains("already works on this issue"));

    let task = ofrd.client.task(&started[0].task.to_string()).await.unwrap();
    let id = task.id.to_string();
    linear
        .wait_for("reactionCreate", |i| i["issueId"] == "issue-1" && i["emoji"] == "eyes")
        .await;
    linear.wait_for("issueUpdate", |i| i["stateId"] == "s-doing").await;
    let shown = linear.wait_for("commentCreate", |i| i["id"] == id.as_str()).await;
    assert!(
        shown["input"]["body"].as_str().unwrap().contains("**review**"),
        "{shown}"
    );
    let asks = |i: &serde_json::Value| i["body"].as_str().is_some_and(|b| b.contains("Approve?"));
    let gate = linear.wait_for("commentCreate", asks).await;
    assert!(
        gate["input"]["body"]
            .as_str()
            .unwrap()
            .contains("in a comment on this issue"),
        "{gate}"
    );
    let seen = until(&ofrd.client, &task, 0, is_question).await;
    assert!(messages(&seen)[0].contains("seen on Firefox"), "{seen:#?}");

    // What ofr wrote comes back as an event, and answers nothing.
    let (_, body) = send("d4", comment("c1", "ofr", "yes")).await;
    assert_eq!(body["deliveryIds"], serde_json::json!([]));
    let open = pull(20, PullRequestState::Open);
    let given_up = pull(21, PullRequestState::Closed);
    let answer = format!(
        "history\nsay: deliver: {open} | Mute button;deliver: {given_up} | First try;follow: {open};finish: end | opened"
    );
    let (_, body) = send("d5", comment("c2", "dana", &answer)).await;
    let d = delivery(&ofrd, &body["deliveryIds"][0]).await;
    assert!(d.note.as_deref().unwrap().starts_with("answered approval"), "{d:?}");
    linear.wait_for("reactionCreate", |i| i["commentId"] == "c2").await;
    let seen = next_turn(&ofrd.client, &task, 0).await;
    let link = linear.wait_for("attachmentCreate", |i| i["url"] == open.as_str()).await;
    assert_eq!(
        (&link["input"]["issueId"], &link["input"]["title"]),
        (&"issue-1".into(), &"Mute button".into())
    );
    linear.wait_for("commentCreate", |i| i["body"] == "opened").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(*linear.status.lock().unwrap(), "started", "one is still open");

    pull(20, merged("abc"));
    next_turn(&ofrd.client, &task, seen.last().unwrap().seq).await;
    linear.wait_for("issueUpdate", |i| i["stateId"] == "s-done").await;

    // The next comment is the foreman's next message, by hand or not.
    let (_, body) = send("d6", comment("c3", "dana", "end: thanks")).await;
    let d = delivery(&ofrd, &body["deliveryIds"][0]).await;
    assert!(d.note.as_deref().unwrap().starts_with("sent to the foreman"), "{d:?}");
    let (done, _) = finish(&ofrd.client, &task).await;
    assert_eq!(done.state, RunState::Succeeded);
    assert_eq!(done.questions[0].answered_by.as_deref(), Some("linear:dana"));
    let echoed = |i: &serde_json::Value| i["body"].as_str().is_some_and(|b| b.contains("linear:dana"));
    assert!(!linear.calls.lock().unwrap().iter().any(|(_, v)| echoed(&v["input"])));

    let view = ofrd.client.linear().await.unwrap();
    assert_eq!(
        (view.path.as_str(), &view.listeners[0].labels),
        ("/hooks/linear", &vec!["factory".to_string()])
    );
    assert!(view.secrets.iter().all(|s| s.set) && view.last_event_at.is_some());
    ofrd.stop().await;
}

/// The issue's repository is the task's, as one named at launch. A factory
/// with a Linear trigger is added where Linear is not set up.
#[tokio::test(flavor = "multi_thread")]
async fn a_linear_issue_names_its_repository() {
    if !docker_available().await {
        return;
    }
    let files = [
        (
            "factory.yaml",
            manifest("codeForges: [github]\nintegrations:\n  - type: linear\n"),
        ),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        linear_automation(),
    ];
    let f = factory(&files);
    let without = Ofrd::start(&[]).await;
    without.client.add_factory(&f.path().to_string_lossy()).await.unwrap();
    assert_eq!(send_linear(&without, "d1", labeled(), "x").await.0, 401);
    let refusal = without.client.linear().await.unwrap().last_refusal.unwrap();
    assert!(refusal.reason.contains("LINEAR_WEBHOOK_SECRET"), "{refusal:?}");
    without.stop().await;

    let ofrd = Ofrd::start(LINEAR_SECRETS).await;
    ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap();
    let (_, body) = send_linear(&ofrd, "d1", labeled(), "linear-signing-123").await;
    let started = started_by(&ofrd, "case", &body["deliveryIds"][0]).await;
    let task = ofrd.client.task(&started[0].task.to_string()).await.unwrap();
    let repos: Vec<String> = task.repos.iter().map(|r| r.to_string()).collect();
    assert_eq!(repos, ["github:acme/app"]);
    ofrd.stop().await;
}

/// Warp's Slack filter keys: `emojis` without colons or skin tones,
/// `item_user_ids` and `keywords` on the reacted message, aliases looked up
/// by name or email, legacy `message_im`, events without a thread, and edits,
/// which are not new messages.
#[tokio::test(flavor = "multi_thread")]
async fn slack_filters_match_as_warp_documents() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(SLACK_SECRETS).await;
    let f = factory(&[
        ("factory.yaml", slack_manifest("")),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        (
            "automations/ship/automation.md",
            automation(
                "triggers:\n  - provider: slack\n    event: reaction_added\n    filter: {emojis: [\":rocket:\"], itemUsers: [dana], keywords: [deploy]}",
                "say: shipping",
            ),
        ),
        (
            "automations/dm/automation.md",
            automation(
                "triggers:\n  - provider: slack\n    event: message_im\n    filter: {users: [dana@example.com]}",
                "say: dm",
            ),
        ),
        (
            "automations/welcome/automation.md",
            automation(
                "triggers:\n  - provider: slack\n    event: member_joined_channel\n    filter: {channel_ids: [C_GEN]}",
                "say: welcome",
            ),
        ),
    ]);
    ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap();
    ofrd.slack
        .texts
        .lock()
        .unwrap()
        .insert("200.1".into(), "please deploy the app".into());
    // What an event started; ofrd records only events that started something.
    let send = |id: &'static str, e: serde_json::Value| {
        let ofrd = &ofrd;
        async move {
            let (status, body) = send_slack(ofrd, &slack_envelope(id, e), "slack-signing-123").await;
            assert_eq!(status, 200, "{body}");
            match body["deliveryIds"].get(0) {
                Some(d) => Some(delivery(ofrd, d).await),
                None => None,
            }
        }
    };
    let reaction = |item_user: &str, ts: &str| {
        serde_json::json!({"type": "reaction_added", "user": "U_X", "reaction": "rocket::skin-tone-2",
            "item_user": item_user, "item": {"type": "message", "channel": "C_OFR", "ts": ts}, "event_ts": "1"})
    };
    let mut tasks = vec![];
    let d = send("Ev1", reaction("U_DANA", "200.1")).await.unwrap();
    assert_eq!(d.started.len(), 1, "{d:?}");
    tasks.push(d.started[0].task);
    assert!(send("Ev2", reaction("U_X", "200.1")).await.is_none(), "item_user_ids");
    assert!(send("Ev3", reaction("U_DANA", "200.9")).await.is_none(), "keywords");

    let dm = |user: &str, kind: &str| {
        serde_json::json!({"type": "message", "channel": "D1", "channel_type": kind,
            "user": user, "ts": "300.1", "text": "hi"})
    };
    let d = send("Ev4", dm("U_DANA", "im")).await.unwrap();
    assert_eq!((d.event.as_deref(), d.started.len()), (Some("message_dm"), 1), "{d:?}");
    tasks.push(d.started[0].task);
    assert!(send("Ev5", dm("U_X", "im")).await.is_none(), "users");
    assert!(
        send("Ev6", dm("U_DANA", "mpim")).await.is_none(),
        "message_im is one-to-one"
    );

    let join = serde_json::json!({"type": "member_joined_channel", "user": "U_X", "channel": "C_GEN"});
    let d = send("Ev7", join).await.unwrap();
    assert_eq!(d.started.len(), 1, "{d:?}");
    tasks.push(d.started[0].task);
    let edit = serde_json::json!({"type": "message", "subtype": "message_changed", "channel": "C_OFR",
        "channel_type": "channel", "ts": "400.1"});
    let d = send("Ev8", edit).await;
    assert!(d.is_none(), "an edit is not a new message: {d:?}");

    for (id, want) in tasks.iter().zip(["shipping", "dm", "welcome"]) {
        let task = ofrd.client.task(&id.to_string()).await.unwrap();
        let (task, activity) = finish(&ofrd.client, &task).await;
        assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
        assert_eq!(messages(&activity)[0], want);
    }
    // A task with no thread posts nothing; the reaction's task posts in the
    // reacted message's thread.
    ofrd.slack
        .wait_for("chat.postMessage", |c| {
            c["thread_ts"] == "200.1" && c["markdown_text"] == "shipping"
        })
        .await;
    assert!(
        !ofrd
            .slack
            .calls("chat.postMessage")
            .iter()
            .any(|c| c["markdown_text"] == "welcome")
    );
    ofrd.stop().await;
}

/// Slack automations ofr cannot run are refused when the factory is added:
/// no `slack` integration, unknown events or keys, an
/// alias beside its native key, and names that do not resolve to exactly one
/// Slack object.
#[tokio::test(flavor = "multi_thread")]
async fn slack_automations_outside_the_rules_are_refused() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(SLACK_SECRETS).await;
    let f = factory(&[
        ("factory.yaml", manifest("integrations:\n  - type: linear\n")),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        (
            "automations/bad/automation.md",
            automation(
                "triggers:\n  - provider: slack\n    event: app_mention\n    filter: {emojis: [x]}\n  - provider: slack\n    event: pin_added",
                "x",
            ),
        ),
    ]);
    let err = ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap_err();
    let ofr_client::Error::Api { body, .. } = err else {
        panic!("{err}")
    };
    let all = body.diagnostics.join("\n");
    for want in [
        "error[§5.4]: a `slack` trigger needs the factory's `slack` integration",
        "error[§5.4]: `slack` `app_mention` has no filter key `emojis`",
        "error[§5.4]: `slack` has no event `pin_added` in ofr",
    ] {
        assert!(all.contains(want), "missing {want:?} in:\n{all}");
    }

    let f = factory(&[
        ("factory.yaml", slack_manifest("")),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        (
            "automations/bad/automation.md",
            automation(
                "triggers:\n  - provider: slack\n    event: app_mention\n    filter: {channels: [ofr], channel_ids: [C1]}\n  - provider: slack\n    event: message_posted\n    filter: {channels: {in: [ofr]}}",
                "x",
            ),
        ),
    ]);
    let err = ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap_err();
    let ofr_client::Error::Api { body, .. } = err else {
        panic!("{err}")
    };
    let all = body.diagnostics.join("\n");
    for want in [
        "filter `channels` and `channel_ids` cannot both be set",
        "filter `channels`: takes a plain list of exact names",
    ] {
        assert!(all.contains(want), "missing {want:?} in:\n{all}");
    }

    let f = factory(&[
        ("factory.yaml", slack_manifest("")),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        (
            "automations/bad/automation.md",
            automation(
                "triggers:\n  - provider: slack\n    event: app_mention\n    filter: {channels: [\"#nope\"], users: [nobody@example.com]}",
                "x",
            ),
        ),
    ]);
    let err = ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap_err();
    let ofr_client::Error::Api { body, .. } = err else {
        panic!("{err}")
    };
    let all = body.diagnostics.join("\n");
    for want in [
        "automations/bad/automation.md:5:14: error[§5.4]: `channels`: cannot look up `nope`: no channel named `nope` that the app can see",
        "`users`: cannot look up `nobody@example.com`: Slack's users.lookupByEmail failed: users_not_found",
    ] {
        assert!(all.contains(want), "missing {want:?} in:\n{all}");
    }
    ofrd.stop().await;
}

// Changing factories through ofrd (ofr's choice; the spec defines the tree,
// §2, not how it is edited): a change set is checked as `factory add` checks
// a factory, then written in place and the factory reloaded.

fn status(err: ofr_client::Error) -> (u16, Vec<String>) {
    match err {
        ofr_client::Error::Api { status, body } => (status.as_u16(), body.diagnostics),
        other => panic!("{other}"),
    }
}

fn sha(dir: &Path, rel: &str) -> String {
    use sha2::Digest;
    sha2::Sha256::digest(std::fs::read(dir.join(rel)).unwrap())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn at(place: &str) -> ofr_types::GitHubFolder {
    place.parse().unwrap()
}

fn edit(dir: &Path, file: &str, from: &str, to: &str) {
    let text = std::fs::read_to_string(dir.join(file)).unwrap();
    assert!(text.contains(from), "{text}");
    std::fs::write(dir.join(file), text.replace(from, to)).unwrap();
}

/// Factories from GitHub (ofr's choice): ofrd keeps a copy, a new version is
/// used for the next task, and one that is not valid is not used.
#[tokio::test(flavor = "multi_thread")]
async fn a_factory_from_github_updates_itself() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = basic("description: one\n", "description: helps");
    let first = StubGitHub::push("acme/plants", "case", f.path());
    let view = c.add_github_factory(&at("acme/plants/case")).await.unwrap();
    let github = view.github.clone().unwrap();
    assert_eq!(github.place, at("acme/plants/case@trunk"), "the default branch by name");
    assert_eq!(
        (view.name.as_str(), view.commit.as_deref()),
        ("case", Some(first.as_str()))
    );
    assert!(github.checked_at.is_some() && github.problem.is_none());

    // Its files can be read, and only GitHub changes them.
    let file = c.factory_file("case", "factory.yaml").await.unwrap();
    assert!(file.content.contains("description: one"));
    let change = ofr_types::FactoryChanges {
        writes: vec![ofr_types::FileWrite {
            path: "factory.yaml".into(),
            content: file.content,
            base: Some(file.sha256),
        }],
        ..Default::default()
    };
    let err = c.change_factory("case", &change).await.unwrap_err().to_string();
    assert!(err.contains("acme/plants/case@trunk"), "{err}");

    let run = async || {
        let request = SubmitTask {
            target: Target {
                worker: Some("helper".into()),
                stage: None,
            },
            prompt: "say hi".into(),
            ..Default::default()
        };
        c.submit("case", &request).await.unwrap()
    };
    let old = run().await;
    assert_eq!(old.factory_commit.as_deref(), Some(first.as_str()));

    // The next task takes the new version.
    edit(f.path(), "factory.yaml", "description: one", "description: two");
    let second = StubGitHub::push("acme/plants", "case", f.path());
    let new = run().await;
    assert_eq!(new.factory_commit.as_deref(), Some(second.as_str()));
    let view = c.factory("case").await.unwrap();
    assert_eq!(view.description.as_deref(), Some("two"));
    assert_eq!(std::fs::read_dir(ofrd.data.join("blobs/github")).unwrap().count(), 1);

    // One that is not valid is not used, and the factory says why.
    edit(f.path(), "factory.yaml", "model: stub-model", "model: [1]");
    let broken = StubGitHub::push("acme/plants", "case", f.path());
    assert_eq!(run().await.factory_commit.as_deref(), Some(second.as_str()));
    let github = c.factory("case").await.unwrap().github.unwrap();
    assert_eq!(github.new_commit.as_deref(), Some(broken.as_str()));
    let problem = github.problem.unwrap();
    assert_eq!(problem.commit.as_deref(), Some(broken.as_str()));
    assert!(problem.diagnostics.iter().any(|d| d.contains("model")), "{problem:?}");
    assert!(matches!(
        c.update_factory("case").await,
        Err(ofr_client::Error::Api { status, .. }) if status.as_u16() == 422
    ));

    // Nor is one that is another factory.
    edit(f.path(), "factory.yaml", "model: [1]", "model: stub-model");
    edit(f.path(), "factory.yaml", "name: case", "name: other");
    StubGitHub::push("acme/plants", "case", f.path());
    let err = c.update_factory("case").await.unwrap_err().to_string();
    assert!(err.contains("`other`"), "{err}");
    assert_eq!(c.factories().await.unwrap().len(), 1);

    // Switched off, a new version waits until a person takes it.
    let off = ofr_types::ChangeSettings {
        auto_update: Some(false),
        ..Default::default()
    };
    assert!(!c.change_settings("case", &off).await.unwrap().settings.auto_update);
    edit(f.path(), "factory.yaml", "name: other", "name: case");
    edit(f.path(), "factory.yaml", "description: two", "description: three");
    let third = StubGitHub::push("acme/plants", "case", f.path());
    assert_eq!(run().await.factory_commit.as_deref(), Some(second.as_str()));
    let github = c.factory("case").await.unwrap().github.unwrap();
    assert_eq!(github.new_commit.as_deref(), Some(third.as_str()));
    let view = c.update_factory("case").await.unwrap();
    assert_eq!(view.commit.as_deref(), Some(third.as_str()));
    let github = view.github.unwrap();
    assert!(github.new_commit.is_none() && github.problem.is_none(), "{github:?}");

    for t in c.tasks(&Default::default()).await.unwrap() {
        finish(c, &t).await;
    }

    // A restart needs no GitHub: the copy is still there.
    let dir = ofrd.stop().await;
    let place = StubGitHub::root().join("acme/plants.git");
    let gone = StubGitHub::root().join("acme/gone.git");
    std::fs::rename(&place, &gone).unwrap();
    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    let view = c.factory("case").await.unwrap();
    assert_eq!(view.commit.as_deref(), Some(third.as_str()));
    let err = c.update_factory("case").await.unwrap_err().to_string();
    assert!(err.contains("acme/plants"), "{err}");
    let problem = c.factory("case").await.unwrap().github.unwrap().problem.unwrap();
    assert_eq!(problem.commit, None);
    std::fs::rename(&gone, &place).unwrap();

    c.remove_factory("case").await.unwrap();
    assert_eq!(std::fs::read_dir(ofrd.data.join("blobs/github")).unwrap().count(), 0);
    ofrd.stop().await;
}

/// The tasks of automations take the new version too.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_starts_the_newest_version_from_github() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[("CI_TOKEN", "tok-ci-123456")]).await;
    let c = &ofrd.client;
    let f = basic("secrets: [CI_TOKEN]\n", "description: helps");
    std::fs::create_dir_all(f.path().join("webhooks")).unwrap();
    std::fs::create_dir_all(f.path().join("automations/on-ci")).unwrap();
    std::fs::write(f.path().join("webhooks/ci.yaml"), "secretName: CI_TOKEN\n").unwrap();
    let front =
        "worker: helper\ntriggers:\n  - provider: webhook\n    event: received\n    filter:\n      webhook_ids: [ci]";
    std::fs::write(
        f.path().join("automations/on-ci/automation.md"),
        automation(front, "say: one"),
    )
    .unwrap();
    StubGitHub::push("acme/events", "case", f.path());
    c.add_github_factory(&at("acme/events/case")).await.unwrap();

    edit(f.path(), "automations/on-ci/automation.md", "say: one", "say: two");
    let second = StubGitHub::push("acme/events", "case", f.path());
    let bearer = ("authorization", "Bearer tok-ci-123456");
    let (_, answer) = hook(&ofrd, "/hooks/case/webhooks/ci", &[bearer], b"{}").await;
    let started = started_by(&ofrd, "case", &answer["deliveryId"]).await;
    let task = c.task(&started[0].task.to_string()).await.unwrap();
    assert_eq!(task.factory_commit.as_deref(), Some(second.as_str()));
    assert_eq!(messages(&finish(c, &task).await.1), ["two"]);

    edit(f.path(), "automations/on-ci/automation.md", "say: two", "say: three");
    StubGitHub::push("acme/events", "case", f.path());
    let task = c.fire("case", "on-ci", &Default::default()).await.unwrap();
    assert_eq!(messages(&finish(c, &task).await.1), ["three"]);
    ofrd.stop().await;
}

/// ofrd also looks by itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_factory_from_github_is_checked_now_and_then() {
    if !docker_available().await {
        return;
    }
    let often = |c: &mut RuntimeConfig| c.update_every = Duration::from_millis(300);
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, often).await;
    let c = &ofrd.client;
    let f = basic("description: one\n", "description: helps");
    StubGitHub::push("acme/looked-at", "", f.path());
    c.add_github_factory(&at("acme/looked-at@trunk")).await.unwrap();
    edit(f.path(), "factory.yaml", "description: one", "description: two");
    let second = StubGitHub::push("acme/looked-at", "", f.path());
    let mut commit = None;
    for _ in 0..100 {
        commit = c.factory("case").await.unwrap().commit;
        if commit.as_deref() == Some(second.as_str()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(commit.as_deref(), Some(second.as_str()));
    ofrd.stop().await;
}

/// What cannot be added from GitHub, and which token reads a private one.
#[tokio::test(flavor = "multi_thread")]
async fn a_factory_from_github_is_added_only_when_it_can_be_read() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    StubGitHub::push("private/plants", "case", f.path());
    std::os::unix::fs::symlink("/etc", StubGitHub::root().join("private/plants.git/link")).unwrap();
    StubGitHub::push("private/plants", "case2", f.path());

    let refused = async |place: &str| c.add_github_factory(&at(place)).await.unwrap_err().to_string();
    let err = refused("private/plants/case").await;
    assert!(err.contains("GITHUB_TOKEN"), "{err}");
    let token = |project: &str| ofr_types::SecretScope {
        project: Some(project.into()),
        factory: None,
    };
    c.set_secret("GITHUB_TOKEN", &token("private/plants"), "gh-token-123")
        .await
        .unwrap();
    for (place, why) in [
        ("private/plants/nowhere", "nowhere"),
        ("private/plants/case@nothing", "nothing"),
        ("private/plants/link", "symlink"),
        ("private/plants/../../etc", "folder"),
        ("private/plants/case@--upload-pack=x", "branch"),
        ("private/--x", "repository"),
    ] {
        let err = refused(place).await;
        assert!(err.contains(why), "{place}: {err}");
    }
    assert_eq!(
        std::fs::read_dir(ofrd.data.join("blobs/github")).map_or(0, |d| d.count()),
        0
    );
    c.add_github_factory(&at("private/plants/case")).await.unwrap();
    // The name is taken, by the same repository's other folder.
    let err = refused("private/plants/case2").await;
    assert!(err.contains("already added"), "{err}");
    // Added again, it is updated.
    c.add_github_factory(&at("private/plants/case@trunk")).await.unwrap();
    assert_eq!(std::fs::read_dir(ofrd.data.join("blobs/github")).unwrap().count(), 1);
    ofrd.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn factory_files_change_in_place_only_when_valid() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[("SET_ONE", "x")]).await;
    let f = basic("secrets: [SET_ONE, MISSING_ONE]\n", "description: helps");
    let dir = f.path();
    let c = &ofrd.client;
    c.add_factory(&dir.to_string_lossy()).await.unwrap();

    let files = c.factory_files("case").await.unwrap();
    let paths: Vec<&str> = files.iter().map(|f| f.path.as_str()).collect();
    assert_eq!(
        paths,
        [
            "factory.yaml",
            "runners/box.yaml",
            "workers/foreman/worker.md",
            "workers/helper/worker.md"
        ]
    );
    let manifest_file = c.factory_file("case", "factory.yaml").await.unwrap();
    assert_eq!(manifest_file.sha256, sha(dir, "factory.yaml"));

    let secrets = c.factory_secrets("case").await.unwrap();
    let secrets: Vec<(&str, bool)> = secrets.iter().map(|s| (s.name.as_str(), s.set)).collect();
    assert_eq!(
        secrets,
        [
            ("SET_ONE", true),
            ("MISSING_ONE", false),
            ("CLAUDE_CODE_OAUTH_TOKEN", true),
            ("ANTHROPIC_API_KEY", false),
            ("ANTHROPIC_AUTH_TOKEN", false)
        ]
    );

    // A valid change: a new worker and an edited manifest, together.
    let edited = format!("{}description: edited\n", manifest_file.content);
    let change = ofr_types::FactoryChanges {
        writes: vec![
            ofr_types::FileWrite {
                path: "factory.yaml".into(),
                content: edited.clone(),
                base: Some(manifest_file.sha256.clone()),
            },
            ofr_types::FileWrite {
                path: "workers/extra/worker.md".into(),
                content: worker("description: extra", "Extra."),
                base: None,
            },
        ],
        deletes: vec![],
        by: Some("conformance".into()),
    };
    let view = c.change_factory("case", &change).await.unwrap();
    assert_eq!(view.workers.len(), 3);
    assert_eq!(view.description.as_deref(), Some("edited"));
    assert_eq!(std::fs::read_to_string(dir.join("factory.yaml")).unwrap(), edited);
    let config = c.factory_config("case").await.unwrap();
    assert_eq!(config.manifest["description"], "edited");
    assert!(config.resolved["workers"]["extra"].is_object(), "{}", config.resolved);

    // An invalid change (a second foreman, §5.2) is refused and nothing is written.
    let helper = std::fs::read_to_string(dir.join("workers/helper/worker.md")).unwrap();
    let bad = ofr_types::FactoryChanges {
        writes: vec![ofr_types::FileWrite {
            path: "workers/helper/worker.md".into(),
            content: worker("workerRole: foreman", "Another foreman."),
            base: Some(sha(dir, "workers/helper/worker.md")),
        }],
        ..Default::default()
    };
    let (code, diagnostics) = status(c.change_factory("case", &bad).await.unwrap_err());
    assert_eq!(code, 422);
    assert!(diagnostics.iter().any(|d| d.contains("§5.2")), "{diagnostics:?}");
    assert_eq!(
        std::fs::read_to_string(dir.join("workers/helper/worker.md")).unwrap(),
        helper
    );

    // A stale base is a conflict.
    let stale = ofr_types::FactoryChanges {
        writes: vec![ofr_types::FileWrite {
            path: "factory.yaml".into(),
            content: manifest_file.content.clone(),
            base: Some(manifest_file.sha256.clone()),
        }],
        ..Default::default()
    };
    assert_eq!(status(c.change_factory("case", &stale).await.unwrap_err()).0, 409);

    // Paths outside the tree are refused.
    for path in ["../outside.txt", "README.md", "/etc/passwd", "workers/../factory.yaml"] {
        let escape = ofr_types::FactoryChanges {
            writes: vec![ofr_types::FileWrite {
                path: path.into(),
                content: "x".into(),
                base: None,
            }],
            ..Default::default()
        };
        assert_eq!(
            status(c.change_factory("case", &escape).await.unwrap_err()).0,
            400,
            "{path}"
        );
    }
    assert!(!dir.parent().unwrap().join("outside.txt").exists());

    // Renaming the factory in place is refused.
    let renamed = ofr_types::FactoryChanges {
        writes: vec![ofr_types::FileWrite {
            path: "factory.yaml".into(),
            content: edited.replace("name: case", "name: other"),
            base: Some(sha(dir, "factory.yaml")),
        }],
        ..Default::default()
    };
    assert_eq!(status(c.change_factory("case", &renamed).await.unwrap_err()).0, 400);

    // A delete removes the file and the directory it leaves empty.
    let delete = ofr_types::FactoryChanges {
        deletes: vec![ofr_types::FileDelete {
            path: "workers/extra/worker.md".into(),
            base: sha(dir, "workers/extra/worker.md"),
        }],
        ..Default::default()
    };
    assert_eq!(c.change_factory("case", &delete).await.unwrap().workers.len(), 2);
    assert!(!dir.join("workers/extra").exists());
    ofrd.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn factories_are_created_and_removed() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let parent = tempfile::tempdir().unwrap();
    let dir = parent.path().join("fresh");
    let view = c.new_factory(&dir.to_string_lossy(), "fresh").await.unwrap();
    assert_eq!(view.name, "fresh");
    assert!(dir.join("factory.yaml").exists());
    // Only into an empty or missing directory.
    assert_eq!(
        status(c.new_factory(&dir.to_string_lossy(), "again").await.unwrap_err()).0,
        409
    );

    let removed = c.remove_factory("fresh").await.unwrap();
    assert_eq!(removed.name, "fresh");
    assert!(c.factories().await.unwrap().iter().all(|f| f.name != "fresh"));
    assert!(dir.join("factory.yaml").exists(), "files stay");
    assert_eq!(status(c.remove_factory("fresh").await.unwrap_err()).0, 404);

    // Not while a task is open.
    let f = gated();
    let task = submit_to(c, f.path(), Target::default(), "finish: review | | look").await;
    until(c, &task, 0, is_question).await;
    assert_eq!(status(c.remove_factory("case").await.unwrap_err()).0, 409);
    c.cancel(&task.id.short()).await.unwrap();
    finish(c, &task).await;
    // The task ends a moment before ofrd lets go of it.
    let mut removed = Err(());
    for _ in 0..50 {
        match c.remove_factory("case").await {
            Ok(v) => {
                removed = Ok(v);
                break;
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    assert!(removed.is_ok(), "the factory was not removed after its task ended");
    ofrd.stop().await;
}

/// Activity up to and including the next "your turn".
async fn next_turn(client: &Client, task: &TaskView, after: u64) -> Vec<Activity> {
    until(client, task, after, |a| matches!(a.kind, ActivityKind::YourTurn { .. })).await
}

fn say(text: &str) -> SendMessage {
    SendMessage {
        text: text.into(),
        by: Some("tester".into()),
    }
}

/// Conversations with the foreman (ofr's choice; Warp: follow-ups continue
/// the same conversation): after its turn, a task the foreman runs waits for
/// your next message, BLOCKED on a `reply` question holding the foreman's
/// message. A message is the next turn in the same session; one sent while
/// the foreman works goes in when its turn ends; End ends it SUCCEEDED.
#[tokio::test(flavor = "multi_thread")]
async fn a_foreman_task_is_a_conversation() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let task = submit(c, f.path(), None, "say: hello there").await;
    let id = task.id.to_string();
    let seen = next_turn(c, &task, 0).await;
    let Some(ActivityKind::YourTurn { message, question }) = seen.last().map(|a| a.kind.clone()) else {
        unreachable!()
    };
    assert_eq!(message, "hello there");
    let waiting = c.task(&id).await.unwrap();
    assert_eq!(waiting.state, RunState::Blocked);
    let q = &waiting.questions[0];
    assert_eq!(
        (q.id, q.kind, q.prompt.as_str()),
        (question, QuestionKind::Reply, "hello there")
    );
    assert!(q.is_open());
    // A reply is not a gate: `ofr answer`'s routes do not take it.
    assert!(c.answer_decision(&id, "", &answer("x")).await.is_err());

    // Your message is the next turn of the same session.
    c.send_message(&id, &say("history\nsay: sleep: 0")).await.unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    assert!(messages(&seen).contains(&"history 2".to_string()), "{seen:#?}");
    assert!(seen.iter().any(|a| matches!(&a.kind,
        ActivityKind::UserMessage { by: Some(b), queued: false, .. } if b == "tester")));

    // A message sent while the foreman works waits for its turn to end.
    c.send_message(&id, &say("sleep: 3\nsay: slow")).await.unwrap();
    until(c, &task, seen.last().unwrap().seq, |a| {
        matches!(
            a.kind,
            ActivityKind::HarnessStarted { .. } | ActivityKind::Message { .. }
        ) || matches!(
            a.kind,
            ActivityKind::RunState {
                state: RunState::Inprogress,
                ..
            }
        )
    })
    .await;
    c.send_message(&id, &say("history")).await.unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    let turns = seen
        .iter()
        .filter(|a| matches!(a.kind, ActivityKind::YourTurn { .. }))
        .count();
    assert_eq!(turns, 1, "the queued message went straight in: {seen:#?}");
    assert!(
        seen.iter()
            .any(|a| matches!(a.kind, ActivityKind::UserMessage { queued: true, .. }))
    );
    assert_eq!(messages(&seen), ["slow", "history 4"], "{seen:#?}");

    // End: the task ends SUCCEEDED with the foreman's last message.
    c.end_task(
        &id,
        &EndTask {
            by: Some("tester".into()),
        },
    )
    .await
    .unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(done.runs[0].result.as_deref(), Some("history 4"));
    assert!(activity.iter().any(|a| matches!(&a.kind,
        ActivityKind::ConversationEnded { by, summary: None } if by == "tester")));
    assert!(done.questions.iter().all(|q| !q.is_open()));
    // An ended task takes no more messages.
    let (code, _) = status(c.send_message(&id, &say("more")).await.unwrap_err());
    assert_eq!(code, 409);

    // A task aimed at another worker ends after its turn, as before.
    let other = submit(c, f.path(), Some("helper"), "say: hi").await;
    let (other, activity) = finish(c, &other).await;
    assert_eq!(other.state, RunState::Succeeded);
    assert!(!kinds(&activity).contains(&"your_turn".to_string()), "{activity:#?}");
    ofrd.stop().await;
}

/// A background subagent keeps working after the foreman's turn: its lines
/// carry its id, and when it finishes, the foreman's own turn about it
/// becomes its last message, without taking the place of the reply to your
/// next message (ofr's choice).
#[tokio::test(flavor = "multi_thread")]
async fn a_background_subagent_reports_without_answering_your_next_message() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let task = submit(
        c,
        f.path(),
        None,
        "background: 2 | Port renderer | PR 5 is ready\nsay: started",
    )
    .await;
    let id = task.id.to_string();
    let seen = next_turn(c, &task, 0).await;
    let Some(ActivityKind::YourTurn { message, question }) = seen.last().map(|a| a.kind.clone()) else {
        unreachable!()
    };
    assert_eq!(message, "started");
    assert!(seen.iter().any(|a| matches!(&a.kind,
        ActivityKind::Subagent { status, description: Some(d), .. } if status == "running" && d == "Port renderer")));

    // The subagent finishes while the task waits for you.
    let later = until(
        c,
        &task,
        seen.last().unwrap().seq,
        |a| matches!(&a.kind, ActivityKind::YourTurn { message, .. } if message == "PR 5 is ready"),
    )
    .await;
    let Some(ActivityKind::YourTurn { question: same, .. }) = later.last().map(|a| a.kind.clone()) else {
        unreachable!()
    };
    assert_eq!(same, question, "still the same turn of yours");
    assert!(later.iter().chain(&seen).any(|a| matches!(&a.kind,
        ActivityKind::Message { text, agent: Some(_) } if text == "working on Port renderer")));
    assert!(later.iter().any(|a| matches!(&a.kind,
        ActivityKind::Subagent { status, summary: Some(s), .. } if status == "completed" && s == "PR 5 is ready")));
    assert!(
        later
            .iter()
            .any(|a| matches!(a.kind, ActivityKind::Result { unprompted: true, .. }))
    );
    let waiting = c.task(&id).await.unwrap();
    assert_eq!(waiting.state, RunState::Blocked);
    assert_eq!(
        waiting.questions.iter().find(|q| q.is_open()).unwrap().prompt,
        "PR 5 is ready"
    );

    // Your next message gets its own reply, not the subagent's report.
    c.send_message(&id, &say("say: two")).await.unwrap();
    let seen = next_turn(c, &task, later.last().unwrap().seq).await;
    let Some(ActivityKind::YourTurn { message, .. }) = seen.last().map(|a| a.kind.clone()) else {
        unreachable!()
    };
    assert_eq!(message, "two", "{seen:#?}");
    c.end_task(&id, &EndTask::default()).await.unwrap();
    let (done, _) = finish(c, &task).await;
    assert_eq!(done.runs[0].result.as_deref(), Some("two"));
    ofrd.stop().await;
}

/// A message or End that ofrd cannot save, as on a full disk, fails and
/// leaves the conversation waiting: it is not ended or cancelled by it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_save_leaves_a_conversation_waiting() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let task = submit(c, f.path(), None, "say: hello").await;
    let id = task.id.to_string();
    let after = next_turn(c, &task, 0).await.last().unwrap().seq;

    // Another connection holds the write lock, so ofrd's writes fail once
    // its busy timeout passes.
    let lock = rusqlite::Connection::open(ofrd.data.join("ofr.db")).unwrap();
    lock.execute_batch("BEGIN EXCLUSIVE").unwrap();
    assert!(c.end_task(&id, &EndTask::default()).await.is_err());
    assert!(c.send_message(&id, &say("say: again")).await.is_err());
    lock.execute_batch("ROLLBACK").unwrap();
    drop(lock);

    let waiting = c.task(&id).await.unwrap();
    assert_eq!(waiting.state, RunState::Blocked);
    assert!(waiting.questions.iter().any(|q| q.is_open()));
    // It still takes a message, and End.
    c.send_message(&id, &say("say: back")).await.unwrap();
    let seen = next_turn(c, &task, after).await;
    assert!(messages(&seen).contains(&"back".to_string()), "{seen:#?}");
    c.end_task(&id, &EndTask::default()).await.unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    ofrd.stop().await;
}

/// A task whose row is still unfinished keeps its copy of the factory, even
/// when this ofrd no longer holds it (as when its last state could not be
/// saved), so the next start can recover it.
#[tokio::test(flavor = "multi_thread")]
async fn an_unfinished_task_keeps_its_factory_copy() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let task = submit(c, f.path(), Some("helper"), "say: hi").await;
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    let copies = ofrd.data.join("blobs").join("factories");
    let count = || std::fs::read_dir(&copies).unwrap().count();
    // ofrd lets go of the task once its sandboxes are removed.
    let label = format!("label=ofr.task={}", task.id);
    for _ in 0..100 {
        if docker_lines(&["ps", "-aq", "--filter", &label]).is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(count(), 1);

    // The row says the task never finished, as when its end was not saved.
    let db = rusqlite::Connection::open(ofrd.data.join("ofr.db")).unwrap();
    db.execute(
        "UPDATE tasks SET state = 'BLOCKED', finished_at = NULL WHERE id = ?1",
        [task.id.to_string()],
    )
    .unwrap();
    drop(db);
    // Changing and adding the factory again makes a new copy; the task's
    // copy stays, since its row is unfinished.
    std::fs::write(
        f.path().join("workers/helper/worker.md"),
        worker("description: helps", "You are the changed helper."),
    )
    .unwrap();
    c.add_factory(&f.path().to_string_lossy()).await.unwrap();
    assert_eq!(count(), 2, "the unfinished task's factory copy was removed");
    ofrd.stop().await;
}

/// The foreman ends a conversation with `end_task`; End pressed while the
/// foreman works ends it when the turn does.
#[tokio::test(flavor = "multi_thread")]
async fn a_conversation_ends_by_end_task_or_end_during_a_turn() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let task = submit(c, f.path(), None, "say: done\nend: fixed the login test").await;
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(done.runs[0].result.as_deref(), Some("fixed the login test"));
    assert!(activity.iter().any(|a| matches!(&a.kind,
        ActivityKind::ConversationEnded { by, summary: Some(s) } if by == "foreman" && s == "fixed the login test")));
    assert!(!kinds(&activity).contains(&"your_turn".to_string()));

    let task = submit(c, f.path(), None, "sleep: 3\nsay: slow").await;
    until(c, &task, 0, |a| matches!(a.kind, ActivityKind::HarnessStarted { .. })).await;
    c.end_task(&task.id.to_string(), &EndTask::default()).await.unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert!(!kinds(&activity).contains(&"your_turn".to_string()), "{activity:#?}");
    assert!(kinds(&activity).contains(&"conversation_ended".to_string()));
    ofrd.stop().await;
}

/// An idle conversation's sandbox sleeps: the container stops, and the next
/// message starts it and resumes the session. After long enough with no
/// message, the conversation ends SUCCEEDED.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_conversation_sleeps_then_ends() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, |c| {
        c.conversation_sleep = Duration::from_secs(2);
        c.conversation_end = Duration::from_secs(8);
    })
    .await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let task = submit(c, f.path(), None, "say: hi").await;
    let id = task.id.to_string();
    let label = format!("label=ofr.task={id}");
    let seen = next_turn(c, &task, 0).await;
    let own = |list: Vec<ofr_types::SandboxView>| list.into_iter().filter(|s| s.task == task.id).collect::<Vec<_>>();
    let awake = own(c.sandboxes().await.unwrap());
    assert_eq!(awake.len(), 1, "{awake:#?}");
    assert_eq!(awake[0].run, task.runs[0].id);
    assert!(awake[0].size_bytes.is_some(), "{awake:#?}");
    let slept = until(
        c,
        &task,
        seen.last().unwrap().seq,
        |a| matches!(&a.kind, ActivityKind::Notice { message } if message.contains("sleeps")),
    )
    .await;
    assert_eq!(containers_running(&label).await, 0, "the sandbox should be stopped");
    let asleep = own(c.sandboxes().await.unwrap());
    assert!(asleep.len() == 1 && !asleep[0].running, "{asleep:#?}");
    let all = tokio::process::Command::new("docker")
        .args(["ps", "-aq", "--filter", &label])
        .output()
        .await
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&all.stdout).lines().count(),
        1,
        "the sandbox should be kept"
    );

    c.send_message(&id, &say("history")).await.unwrap();
    let seen = next_turn(c, &task, slept.last().unwrap().seq).await;
    assert!(messages(&seen).contains(&"history 2".to_string()), "{seen:#?}");
    assert_eq!(containers_running(&label).await, 1, "the sandbox should be awake");

    // Nobody writes again: it sleeps, then ends.
    let (done, activity) = {
        let rest = until(
            c,
            &task,
            seen.last().unwrap().seq,
            |a| matches!(a.kind, ActivityKind::RunState { state, parent: None, .. } if state.is_final()),
        )
        .await;
        (c.task(&id).await.unwrap(), rest)
    };
    assert_eq!(done.runs[0].state, RunState::Succeeded, "{activity:#?}");
    assert!(activity.iter().any(|a| matches!(&a.kind,
        ActivityKind::ConversationEnded { by, .. } if by == "idle")));
    assert!(containers_gone(&label).await, "the sandbox was not removed");
    ofrd.stop().await;
}

/// When an idle conversation sleeps, the sandboxes of its finished child
/// runs stop too, and are kept until the task ends. The next message wakes
/// only the foreman's.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_conversation_stops_its_finished_runs_sandboxes() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, |c| {
        c.conversation_sleep = Duration::from_secs(2);
        c.conversation_end = Duration::from_secs(600);
    })
    .await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let task = submit(c, f.path(), None, "spawn: helper: say: from the child\nsay: hi").await;
    let id = task.id.to_string();
    let label = format!("label=ofr.task={id}");
    let seen = next_turn(c, &task, 0).await;
    assert_eq!(c.task(&id).await.unwrap().runs.len(), 2, "{seen:#?}");
    let slept = until(
        c,
        &task,
        seen.last().unwrap().seq,
        |a| matches!(&a.kind, ActivityKind::Notice { message } if message.contains("sleeps")),
    )
    .await;
    assert_eq!(containers_running(&label).await, 0, "every sandbox should be stopped");
    let all = tokio::process::Command::new("docker")
        .args(["ps", "-aq", "--filter", &label])
        .output()
        .await
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&all.stdout).lines().count(),
        2,
        "the sandboxes should be kept"
    );

    // Waking starts the foreman's sandbox only.
    c.send_message(&id, &say("history")).await.unwrap();
    next_turn(c, &task, slept.last().unwrap().seq).await;
    assert_eq!(
        containers_running(&label).await,
        1,
        "only the foreman's sandbox should wake"
    );

    c.end_task(&id, &EndTask::default()).await.unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert!(containers_gone(&label).await, "the sandboxes were not removed");
    ofrd.stop().await;
}

/// A worker whose sandbox was created but whose opening failed, here on a
/// setup command, is finished too: its container stops when the
/// conversation sleeps, and goes when the task ends.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_conversation_stops_a_failed_runs_sandbox() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, |c| {
        c.conversation_sleep = Duration::from_secs(2);
        c.conversation_end = Duration::from_secs(600);
    })
    .await;
    let c = &ofrd.client;
    let f = factory(&[
        ("factory.yaml", manifest("")),
        ("runners/box.yaml", runner("")),
        ("runners/broken.yaml", runner("setupCommands:\n  - exit 3\n")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        (
            "workers/broken/worker.md",
            worker("description: never starts\nrunner: broken", "Broken."),
        ),
    ]);
    let task = submit(c, f.path(), None, "spawn: broken: say: x\nsay: hi").await;
    let id = task.id.to_string();
    let label = format!("label=ofr.task={id}");
    let seen = next_turn(c, &task, 0).await;
    let runs = c.task(&id).await.unwrap().runs;
    assert_eq!(runs.len(), 2, "{seen:#?}");
    assert_eq!(runs[1].state, RunState::Error, "{seen:#?}");
    until(
        c,
        &task,
        seen.last().unwrap().seq,
        |a| matches!(&a.kind, ActivityKind::Notice { message } if message.contains("sleeps")),
    )
    .await;
    assert_eq!(containers_running(&label).await, 0, "every sandbox should be stopped");
    let all = tokio::process::Command::new("docker")
        .args(["ps", "-aq", "--filter", &label])
        .output()
        .await
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&all.stdout).lines().count(),
        2,
        "the sandboxes should be kept"
    );

    c.end_task(&id, &EndTask::default()).await.unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert!(containers_gone(&label).await, "the sandboxes were not removed");
    ofrd.stop().await;
}

/// A conversation recovered after a restart sleeps too, though its session
/// was not resumed, and the next message wakes it.
#[tokio::test(flavor = "multi_thread")]
async fn a_conversation_sleeps_after_a_restart() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let task = submit(&ofrd.client, f.path(), None, "say: hi").await;
    let id = task.id.to_string();
    let label = format!("label=ofr.task={id}");
    let seen = next_turn(&ofrd.client, &task, 0).await;
    assert_eq!(containers_running(&label).await, 1);
    let dir = ofrd.stop().await;

    let ofrd = Ofrd::start_tuned(dir, &[], STUB_LOGIN, |c| {
        c.conversation_sleep = Duration::from_secs(2);
        c.conversation_end = Duration::from_secs(600);
    })
    .await;
    let c = &ofrd.client;
    let mut running = 1;
    for _ in 0..200 {
        running = containers_running(&label).await;
        if running == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(running, 0, "the foreman's sandbox should be stopped");
    let all = tokio::process::Command::new("docker")
        .args(["ps", "-aq", "--filter", &label])
        .output()
        .await
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&all.stdout).lines().count(),
        1,
        "the sandbox should be kept"
    );

    let before = c.task(&id).await.unwrap();
    assert_eq!(before.state, RunState::Blocked);
    c.send_message(&id, &say("history")).await.unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    assert!(messages(&seen).contains(&"history 2".to_string()), "{seen:#?}");
    assert_eq!(containers_running(&label).await, 1, "the sandbox should be awake");

    c.end_task(&id, &EndTask::default()).await.unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert!(containers_gone(&label).await, "the sandbox was not removed");
    ofrd.stop().await;
}

/// A conversation waiting for your turn survives a restart, and the next
/// message resumes the foreman's session.
#[tokio::test(flavor = "multi_thread")]
async fn a_conversation_survives_a_restart() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let task = submit(&ofrd.client, f.path(), None, "say: hi").await;
    let id = task.id.to_string();
    let seen = next_turn(&ofrd.client, &task, 0).await;
    ofrd.client.send_message(&id, &say("history")).await.unwrap();
    next_turn(&ofrd.client, &task, seen.last().unwrap().seq).await;
    let dir = ofrd.stop().await;

    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    let waiting = c.task(&id).await.unwrap();
    assert_eq!(waiting.state, RunState::Blocked);
    assert_eq!(waiting.questions.iter().filter(|q| q.is_open()).count(), 1);
    c.send_message(&id, &say("history\nend: wrapped up")).await.unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert!(messages(&activity).contains(&"history 3".to_string()), "{activity:#?}");
    assert_eq!(done.runs[0].result.as_deref(), Some("wrapped up"));
    // Nothing was recorded twice.
    assert_eq!(
        kinds(&activity).iter().filter(|k| *k == "your_turn").count(),
        2,
        "{activity:#?}"
    );
    ofrd.stop().await;
}

/// The answer to `followed_up`'s gate that sends the work on to `done`.
const SHIP_IT: &str = "say: finish: done | | ship it";

/// Implement by one worker and review by another, whose gate waits for a
/// person, then a stage the foreman does itself.
fn followed_up() -> tempfile::TempDir {
    with_blueprint(
        "  worker: foreman
  start:
    to: implement
  stages:
    implement:
      worker: dev
      prompt: |
        history
        say: finish: review | | review it
      to: review
    review:
      worker: rev
      prompt: |
        history
        gate: approval
      gates:
        approval:
          prompt: Approve the pull request?
          outputs: The decision.
      to: done
    done:
      worker: foreman
      prompt: |
        finish: end | shipped
      to: end
",
        &["dev", "rev"],
    )
}

/// After `end`, a follow-up resumes the stage it concerns (ofr's choice, as
/// Warp's): the foreman names the stage, the blueprint's edges and gates hold
/// again from there, and each stage continues the worker run it had, across a
/// restart too. The task waits for you again at the next `end`.
#[tokio::test(flavor = "multi_thread")]
async fn a_follow_up_goes_back_through_the_stages() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = followed_up();
    let task = submit_to(c, f.path(), Target::default(), "finish: implement | | build it").await;
    let id = task.id.to_string();
    let seen = until(c, &task, 0, is_question).await;
    c.answer_gate(&id, "review", "approval", &answer(SHIP_IT))
        .await
        .unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    let waiting = c.task(&id).await.unwrap();
    assert_eq!(waiting.runs.len(), 3);
    let open = |t: &TaskView| t.runs.iter().filter(|r| !r.state.is_final()).count();
    assert_eq!(open(&waiting), 3, "the workers' runs stay open: {waiting:#?}");

    // A question is answered without any stage; a name that is no stage is refused.
    c.send_message(&id, &say("finish: nowhere\nsay: it is blue"))
        .await
        .unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    assert!(edges(&seen).is_empty(), "{seen:#?}");
    let refused = tool_errors(&seen);
    assert!(
        refused.iter().any(|e| e.contains("implement") && e.contains("review")),
        "{refused:?}"
    );

    // One that needs work goes through implement and review again.
    c.send_message(&id, &say("finish: implement | | make it red"))
        .await
        .unwrap();
    let seen = until(c, &task, seen.last().unwrap().seq, is_question).await;
    assert!(messages(&seen).contains(&"history 2".to_string()), "{seen:#?}");
    let dir = ofrd.stop().await;

    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    c.answer_gate(&id, "review", "approval", &answer(SHIP_IT))
        .await
        .unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    let dir = ofrd.stop().await;

    // And once more after a restart at `end`.
    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    c.send_message(&id, &say("finish: implement | | make it green"))
        .await
        .unwrap();
    let seen = until(c, &task, seen.last().unwrap().seq, is_question).await;
    assert!(messages(&seen).contains(&"history 3".to_string()), "{seen:#?}");
    c.answer_gate(&id, "review", "approval", &answer(SHIP_IT))
        .await
        .unwrap();
    next_turn(c, &task, seen.last().unwrap().seq).await;
    c.end_task(
        &id,
        &EndTask {
            by: Some("tester".into()),
        },
    )
    .await
    .unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(done.runs.len(), 3, "every visit continued the same runs: {done:#?}");
    assert!(done.runs.iter().all(|r| r.state == RunState::Succeeded), "{done:#?}");
    assert_eq!(
        edges(&activity)[1..],
        ["implement->review", "review->done", "done->end"].repeat(3)
    );
    ofrd.stop().await;
}

/// A message sent while a stage works or waits is kept, across a restart too,
/// and reaches the foreman with that stage's outputs (ofr's choice).
#[tokio::test(flavor = "multi_thread")]
async fn a_message_during_a_stage_reaches_the_foreman_when_it_returns() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = followed_up();
    let task = submit_to(
        &ofrd.client,
        f.path(),
        Target::default(),
        "finish: implement | | build it",
    )
    .await;
    let id = task.id.to_string();
    let seen = until(&ofrd.client, &task, 0, is_question).await;
    ofrd.client.send_message(&id, &say("say: heard one")).await.unwrap();
    ofrd.client.send_message(&id, &say("say: heard two")).await.unwrap();
    let dir = ofrd.crash().await;

    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    c.answer_gate(&id, "review", "approval", &answer(SHIP_IT))
        .await
        .unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    let at = |what: &dyn Fn(&ActivityKind) -> bool| seen.iter().position(|a| what(&a.kind));
    let one = at(&|k| matches!(k, ActivityKind::Message { text, .. } if text == "heard one")).expect("heard one");
    let two = at(&|k| matches!(k, ActivityKind::Message { text, .. } if text == "heard two")).expect("heard two");
    let left =
        at(&|k| matches!(k, ActivityKind::StageFinished { stage, .. } if stage == "review")).expect("review left");
    assert!(one < two && two < left, "{seen:#?}");
    // Delivered once: the conversation waits for you, and nothing is left over.
    assert_eq!(messages(&seen).iter().filter(|m| *m == "heard one").count(), 1);
    assert_eq!(c.task(&id).await.unwrap().state, RunState::Blocked);
    c.end_task(&id, &EndTask::default()).await.unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    ofrd.stop().await;
}

/// What the foreman does in a turn it takes by itself counts too: it can send
/// the work to a stage while the task waits for you, and that is recovered.
#[tokio::test(flavor = "multi_thread")]
async fn the_foreman_sends_work_on_in_a_turn_of_its_own() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let f = followed_up();
    let task = submit_to(c, f.path(), Target::default(), "finish: implement | | build it").await;
    let id = task.id.to_string();
    let seen = until(c, &task, 0, is_question).await;
    c.answer_gate(&id, "review", "approval", &answer(SHIP_IT))
        .await
        .unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    c.send_message(
        &id,
        &say("background: 2 | Look around | found one | finish: implement | | fix it\nsay: looking"),
    )
    .await
    .unwrap();
    let seen = until(c, &task, seen.last().unwrap().seq, is_question).await;
    let waiting = c.task(&id).await.unwrap();
    assert_eq!(waiting.stage.as_deref(), Some("review"));
    assert_eq!(waiting.questions.iter().filter(|q| q.is_open()).count(), 1);
    let dir = ofrd.stop().await;

    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    c.answer_gate(&id, "review", "approval", &answer(SHIP_IT))
        .await
        .unwrap();
    next_turn(c, &task, seen.last().unwrap().seq).await;
    c.end_task(&id, &EndTask::default()).await.unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(
        edges(&activity)[1..],
        ["implement->review", "review->done", "done->end"].repeat(2)
    );
    ofrd.stop().await;
}

/// A task's sandboxes stay awake while an agent in them still writes, and
/// sleep once it has been quiet for the whole period (ofr's choice). One that
/// works in silence counts as idle.
#[tokio::test(flavor = "multi_thread")]
async fn background_work_keeps_a_conversation_awake() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, |c| {
        c.conversation_sleep = Duration::from_secs(2);
    })
    .await;
    let c = &ofrd.client;
    let f = basic("", "description: helps");
    let loud = submit(c, f.path(), None, "mutter: 5\nsay: hi").await;
    let silent = submit(c, f.path(), None, "background: 6 | Think | thought\nsay: hi").await;
    let (loud, silent) = tokio::join!(until(c, &loud, 0, sleeps), until(c, &silent, 0, sleeps));
    assert!(messages(&loud).contains(&"still going 10".to_string()), "{loud:#?}");
    assert!(!messages(&silent).contains(&"thought".to_string()), "{silent:#?}");
    ofrd.stop().await;
}

/// The same holds for a task waiting at a gate.
#[tokio::test(flavor = "multi_thread")]
async fn background_work_keeps_a_task_at_a_gate_awake() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, |c| {
        c.conversation_sleep = Duration::from_secs(2);
    })
    .await;
    let c = &ofrd.client;
    let f = gated();
    let task = submit_to(c, f.path(), Target::default(), "finish: review | | mutter: 5").await;
    let seen = until(c, &task, 0, sleeps).await;
    assert!(seen.iter().any(is_question), "{seen:#?}");
    assert!(messages(&seen).contains(&"still going 10".to_string()), "{seen:#?}");
    ofrd.stop().await;
}

fn sleeps(a: &Activity) -> bool {
    matches!(&a.kind, ActivityKind::Notice { message } if message.contains("sandbox sleeps"))
}

/// A merge reaches the task that follows the pull request (ofr's choice; the
/// spec is silent after `end`): the foreman gets one message, whether it is
/// waiting for you, a stage is at a gate, or ofrd was down. A pull request
/// closed unmerged says nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_reaches_the_task_once() {
    if !docker_available().await {
        return;
    }
    let quick = |c: &mut RuntimeConfig| c.follow_interval = Duration::from_millis(300);
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, quick).await;
    let c = &ofrd.client;
    let f = factory(&[
        ("factory.yaml", manifest("codeForges: [stub]\n")),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
    ]);
    let (one, two, three) = (
        pull(1, PullRequestState::Open),
        pull(2, PullRequestState::Open),
        pull(3, merged("ccc")),
    );
    let task = submit(
        c,
        f.path(),
        None,
        &format!(
            "follow: https://elsewhere.example/pull/1\nfollow: https://forge.example/none\nfollow: {three}\n\
             follow: {one}\nfollow: {one}\nfollow: {two}\nsay: opened"
        ),
    )
    .await;
    let id = task.id.to_string();
    let seen = next_turn(c, &task, 0).await;
    let refused = tool_errors(&seen);
    assert_eq!(refused.len(), 2, "{refused:?}");
    assert!(refused[0].contains("code forges (stub)"), "{refused:?}");
    assert!(refused[1].contains("no such pull request"), "{refused:?}");
    assert!(
        seen.iter().any(|a| matches!(&a.kind,
            ActivityKind::ToolResult { output, is_error: false, .. } if output.contains("`main` as commit ccc"))),
        "{seen:#?}"
    );

    // Merged while the task waits for you: the foreman takes a turn about it.
    pull(1, merged("aaa"));
    let after = seen.last().unwrap().seq;
    let seen = next_turn(c, &task, after).await;
    let from_forge = |seen: &[Activity]| -> Vec<String> {
        seen.iter()
            .filter_map(|a| match &a.kind {
                ActivityKind::UserMessage { text, by: Some(b), .. } if b == "stub" => Some(text.clone()),
                _ => None,
            })
            .collect()
    };
    assert_eq!(
        from_forge(&seen),
        [format!("{one} was merged into `main` as commit aaa.")]
    );

    // Merged while ofrd was down: delivered when it is back, and never again.
    let dir = ofrd.stop().await;
    pull(2, merged("bbb"));
    let ofrd = Ofrd::start_tuned(dir, &[], STUB_LOGIN, quick).await;
    let c = &ofrd.client;
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    assert_eq!(
        from_forge(&seen),
        [format!("{two} was merged into `main` as commit bbb.")]
    );
    let dir = ofrd.stop().await;
    let ofrd = Ofrd::start_tuned(dir, &[], STUB_LOGIN, quick).await;
    let c = &ofrd.client;

    // One closed without merging changes nothing.
    let four = pull(4, PullRequestState::Open);
    c.send_message(&id, &say(&format!("follow: {four}\nhistory")))
        .await
        .unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    assert!(messages(&seen).contains(&"history 4".to_string()), "{seen:#?}");
    tokio::time::sleep(Duration::from_secs(1)).await;
    c.end_task(&id, &EndTask::default()).await.unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(from_forge(&activity).len(), 2, "{activity:#?}");
    ofrd.stop().await;
}

/// A merge while a stage waits at its gate reaches the foreman when that
/// stage returns.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_during_a_stage_waits_for_the_foreman() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, |c| {
        c.follow_interval = Duration::from_millis(300);
    })
    .await;
    let c = &ofrd.client;
    let f = followed_up();
    let yaml = f.path().join("factory.yaml");
    let text = std::fs::read_to_string(&yaml).unwrap();
    std::fs::write(&yaml, format!("{text}codeForges: [stub]\n")).unwrap();
    let url = pull(10, PullRequestState::Open);
    let task = submit_to(
        c,
        f.path(),
        Target::default(),
        &format!("follow: {url}\nfinish: implement | | build it"),
    )
    .await;
    let id = task.id.to_string();
    let seen = until(c, &task, 0, is_question).await;
    pull(10, merged("ddd"));
    let seen = until(
        c,
        &task,
        seen.last().unwrap().seq,
        |a| matches!(&a.kind, ActivityKind::UserMessage { by: Some(b), queued: true, .. } if b == "stub"),
    )
    .await;
    assert_eq!(c.task(&id).await.unwrap().stage.as_deref(), Some("review"));
    c.answer_gate(&id, "review", "approval", &answer(SHIP_IT))
        .await
        .unwrap();
    let seen = next_turn(c, &task, seen.last().unwrap().seq).await;
    assert!(edges(&seen).contains(&"done->end".to_string()), "{seen:#?}");
    // The foreman had it with the review's outputs, so no turn is owed.
    assert_eq!(c.task(&id).await.unwrap().state, RunState::Blocked);
    ofrd.stop().await;
}

/// A stand-in OTLP/HTTP collector: it keeps every span it receives, with the
/// request's `Authorization` header.
/// A received span, with the `Authorization` header it came with.
type Received = (Option<String>, serde_json::Value);

#[derive(Clone, Default)]
struct StubCollector {
    spans: Arc<std::sync::Mutex<Vec<Received>>>,
    /// Bodies posted to Langfuse's score API, `/api/public/scores`.
    scores: Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
}

impl StubCollector {
    async fn start() -> (Self, String) {
        use axum::extract::State;
        use axum::http::HeaderMap;
        let me = Self::default();
        async fn traces(
            State(me): State<StubCollector>,
            headers: HeaderMap,
            axum::Json(body): axum::Json<serde_json::Value>,
        ) -> axum::Json<serde_json::Value> {
            let auth = headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .map(String::from);
            for rs in body["resourceSpans"].as_array().unwrap() {
                for ss in rs["scopeSpans"].as_array().unwrap() {
                    for s in ss["spans"].as_array().unwrap() {
                        me.spans.lock().unwrap().push((auth.clone(), s.clone()));
                    }
                }
            }
            axum::Json(serde_json::json!({}))
        }
        async fn scores(
            State(me): State<StubCollector>,
            axum::Json(body): axum::Json<serde_json::Value>,
        ) -> axum::Json<serde_json::Value> {
            me.scores.lock().unwrap().push(body);
            axum::Json(serde_json::json!({"id": "x"}))
        }
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/v1/traces", l.local_addr().unwrap());
        let app = axum::Router::new()
            .route("/v1/traces", axum::routing::post(traces))
            .route("/api/public/scores", axum::routing::post(scores))
            .with_state(me.clone());
        tokio::spawn(axum::serve(l, app).into_future());
        (me, url)
    }

    /// The spans of one trace, once `want` of them have arrived.
    async fn wait_for(&self, trace: &str, want: usize) -> Vec<serde_json::Value> {
        for _ in 0..200 {
            let got: Vec<_> = self
                .spans
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, s)| s["traceId"] == trace)
                .map(|(_, s)| s.clone())
                .collect();
            if got.len() >= want {
                return got;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("expected {want} spans; got {:#?}", self.spans.lock().unwrap());
    }
}

fn telemetry(data: &Path, endpoint: &str) -> ofr_core::TelemetryConfig {
    ofr_core::TelemetryConfig {
        endpoint: endpoint.into(),
        headers: vec![("Authorization".into(), "Bearer sk-test".into())],
        cursor: data.join("telemetry-cursor"),
        scores: None,
        view: ofr_types::TelemetryView::Otlp {
            endpoint: endpoint.into(),
        },
    }
}

fn span_attr<'a>(span: &'a serde_json::Value, key: &str) -> Option<&'a serde_json::Value> {
    span["attributes"]
        .as_array()?
        .iter()
        .find(|a| a["key"] == key)
        .map(|a| &a["value"])
}

/// ofr's choice (the spec says nothing about telemetry): every task is one
/// OTLP trace whose id is the task id, with a span per run nested as the runs
/// are, a span per agent turn and a span per tool call.
#[tokio::test(flavor = "multi_thread")]
async fn tasks_are_exported_as_traces() {
    if !docker_available().await {
        return;
    }
    let (collector, endpoint) = StubCollector::start().await;
    let dir = DataDir::new();
    let data = dir.path().join("data");
    let ofrd = Ofrd::start_tuned(dir, &[], STUB_LOGIN, |c| {
        c.telemetry = Some(telemetry(&data, &endpoint));
    })
    .await;
    let f = basic("", "description: helps");
    let task = submit(
        &ofrd.client,
        f.path(),
        None,
        "say: thinking\nspawn: helper: say: from the child",
    )
    .await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    let (foreman, helper) = (task.runs[0].id, task.runs[1].id);

    // Two runs, two turns, one tool call (spawn_worker).
    let trace = task.id.0.simple().to_string();
    let spans = collector.wait_for(&trace, 5).await;
    let by_type = |t: &str| -> Vec<&serde_json::Value> {
        spans
            .iter()
            .filter(|s| span_attr(s, "langfuse.observation.type").unwrap()["stringValue"] == t)
            .collect()
    };
    let runs = by_type("agent");
    assert_eq!(runs.len(), 2, "{spans:#?}");
    let id_of = |run: ofr_types::RunId| -> String {
        runs.iter()
            .find(|s| span_attr(s, "ofr.run.id").unwrap()["stringValue"] == run.to_string())
            .unwrap()["spanId"]
            .as_str()
            .unwrap()
            .to_string()
    };
    let root = runs.iter().find(|s| s.get("parentSpanId").is_none()).unwrap();
    assert_eq!(root["name"], "foreman");
    assert_eq!(root["spanId"], id_of(foreman));
    let child = runs.iter().find(|s| s["name"] == "helper").unwrap();
    assert_eq!(child["parentSpanId"], id_of(foreman));

    let turns = by_type("generation");
    assert_eq!(turns.len(), 2);
    let child_turn = turns.iter().find(|s| s["parentSpanId"] == id_of(helper)).unwrap();
    assert_eq!(
        span_attr(child_turn, "gen_ai.request.model").unwrap()["stringValue"],
        "stub-model"
    );
    assert_eq!(span_attr(child_turn, "gen_ai.usage.cost").unwrap()["doubleValue"], 0.0);
    let root_turn = turns.iter().find(|s| s["parentSpanId"] == id_of(foreman)).unwrap();
    assert_eq!(
        span_attr(root_turn, "langfuse.observation.input").unwrap()["stringValue"],
        "say: thinking\nspawn: helper: say: from the child"
    );

    let tools = by_type("tool");
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0]["parentSpanId"], root_turn["spanId"]);
    assert!(
        tools[0]["name"].as_str().unwrap().contains("spawn_worker"),
        "{}",
        tools[0]["name"]
    );

    for s in &spans {
        assert_eq!(
            span_attr(s, "langfuse.session.id").unwrap()["stringValue"],
            task.id.to_string()
        );
        assert_eq!(span_attr(s, "ofr.factory").unwrap()["stringValue"], "case");
    }
    assert!(
        collector
            .spans
            .lock()
            .unwrap()
            .iter()
            .all(|(auth, _)| auth.as_deref() == Some("Bearer sk-test"))
    );
    // The export position is kept for the next ofrd.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let cursor: u64 = std::fs::read_to_string(ofrd.data.join("telemetry-cursor"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(cursor >= activity.last().unwrap().seq);
    ofrd.stop().await;
}

/// A collector that cannot be reached never changes a run's outcome.
#[tokio::test(flavor = "multi_thread")]
async fn an_unreachable_collector_does_not_affect_runs() {
    if !docker_available().await {
        return;
    }
    let closed = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        format!("http://{}/v1/traces", l.local_addr().unwrap())
    };
    let dir = DataDir::new();
    let data = dir.path().join("data");
    let ofrd = Ofrd::start_tuned(dir, &[], STUB_LOGIN, |c| {
        c.telemetry = Some(telemetry(&data, &closed));
    })
    .await;
    let f = basic("", "description: helps");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hello").await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(messages(&activity), ["hello"]);
    ofrd.stop().await;
}

/// A scorer file (§5.7): `good` (1.0) passes and `bad` (0.0) does not.
fn scorer(front: &str, rubric: &str) -> String {
    format!(
        "---\n{front}\nlabels:\n  - value: good\n    score: 1.0\n  - value: bad\n    score: 0.0\npassingScore: 0.5\n---\n{rubric}\n"
    )
}

/// A task's scores, once `want` of them are no longer pending.
async fn scores(client: &Client, task: &TaskView, want: usize) -> Vec<ofr_types::ScoreView> {
    for _ in 0..1200 {
        let got = client.task_scores(&task.id.to_string()).await.unwrap();
        let done = got
            .iter()
            .filter(|s| s.status != ofr_types::ScoreStatus::Pending)
            .count();
        if done >= want {
            return got;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "expected {want} scores; got {:#?}",
        client.task_scores(&task.id.to_string()).await.unwrap()
    );
}

/// The activity of one run.
async fn run_activity(client: &Client, task: &TaskView, run: ofr_types::RunId) -> Vec<Activity> {
    let all = until(client, task, 0, |a| {
        a.run == Some(run) && matches!(&a.kind, ActivityKind::RunState { state, .. } if state.is_final())
    })
    .await;
    all.into_iter().filter(|a| a.run == Some(run)).collect()
}

/// Deliverables (ofr's choice): a run hands over files and links, which stay
/// after its sandbox is gone. A judge gets the last version of each.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_delivers_files_and_links() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[("DEPLOY_TOKEN", "deploy-abcdef123")]).await;
    let c = &ofrd.client;
    let f = basic(
        "secrets: [DEPLOY_TOKEN]\nscorerDefaults:\n  model: judge-model\n",
        "description: helps\nsecrets: [DEPLOY_TOKEN]",
    );
    let p = f.path().join("scorers/quality/scorer.md");
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    let script = "file: /ofr/evidence/deliverables/list.md\nfile: /ofr/evidence/deliverables/2-The book.txt\nscore: good | read it";
    std::fs::write(p, scorer("name: Quality\nworkers: [helper]", script)).unwrap();

    let task = submit(
        c,
        f.path(),
        Some("helper"),
        "shell: mkdir out && printf draft > 'out/The book.txt'\n\
         deliver: out/The book.txt | The book\n\
         deliver: https://example.com/pull/1 | The pull request deploy-abcdef123\n\
         shell: printf final > 'out/The book.txt'\n\
         deliver: /workspace/out/The book.txt | The book\n\
         deliver: out/nothing.txt | Nothing\n\
         deliver: out | A folder\n\
         deliver: ftp://example.com/a | A link\n\
         shell: truncate -s 105906176 big.bin\n\
         deliver: big.bin | Too big",
    )
    .await;
    let id = task.id.to_string();
    let (task, activity) = finish(c, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    let list: Vec<_> = task
        .deliverables
        .iter()
        .map(|d| {
            (
                d.title.as_str(),
                d.file.as_ref().map(|f| f.name.as_str()),
                d.url.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        list,
        [
            ("The book", Some("The book.txt"), None),
            ("The pull request [redacted]", None, Some("https://example.com/pull/1")),
            ("The book", Some("The book.txt"), None),
        ]
    );
    assert_eq!(kinds(&activity).iter().filter(|k| *k == "delivered").count(), 3);
    let refused: Vec<String> = activity
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::ToolResult {
                output, is_error: true, ..
            } => Some(output.clone()),
            _ => None,
        })
        .collect();
    let why = ["no such file", "make an archive", "http(s) link", "larger than 100 MB"];
    assert_eq!(refused.len(), why.len(), "{refused:#?}");
    for (said, why) in refused.iter().zip(why) {
        assert!(said.contains(why), "{said}");
    }

    scores(c, &task, 1).await;
    assert!(containers_gone(&format!("label=ofr.task={id}")).await);
    let file = task.deliverables[2].file.as_ref().unwrap();
    assert_eq!(
        (file.media_type.as_str(), file.size_bytes),
        ("text/plain; charset=utf-8", 5)
    );
    assert_eq!(c.deliverable(&id, task.deliverables[2].id).await.unwrap(), "final");
    assert_eq!(c.deliverable(&id, task.deliverables[0].id).await.unwrap(), "draft");
    let status = async |d| match c.deliverable(&id, d).await {
        Err(ofr_client::Error::Api { status, .. }) => status.as_u16(),
        x => panic!("{x:?}"),
    };
    assert_eq!(status(task.deliverables[1].id).await, 400);
    assert_eq!(status(ofr_types::DeliverableId::new()).await, 404);

    let task = c.task(&id).await.unwrap();
    let judge = task.runs.iter().find(|r| r.scorer.is_some()).unwrap();
    let said = messages(&run_activity(c, &task, judge.id).await);
    assert!(
        said[0].contains("- The pull request [redacted]: https://example.com/pull/1")
            && said[0].contains("- The book: the file `2-The book.txt`"),
        "{said:#?}"
    );
    assert_eq!(said[1], "final");
    ofrd.stop().await;
}

/// §5.7 scorers, §4 scorer chain: a scorer that targets a worker judges each
/// of its runs once the run ends, in a judge run of its own under the judged
/// run. The judge's model comes from `scorerDefaults`, never from
/// `workerDefaults`; it reads the rubric, transcript and result in
/// /ofr/evidence and returns a label with `submit_score`. A scorer whose
/// `samplingRate` is 0 judges nothing by itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_scorer_judges_each_run() {
    if !docker_available().await {
        return;
    }
    let (collector, endpoint) = StubCollector::start().await;
    let dir = DataDir::new();
    let data = dir.path().join("data");
    let scores_url = endpoint.replace("/v1/traces", "/api/public/scores");
    let ofrd = Ofrd::start_tuned(dir, &[], STUB_LOGIN, |c| {
        let mut t = telemetry(&data, &endpoint);
        t.scores = Some(scores_url);
        c.telemetry = Some(t);
    })
    .await;
    let f = basic("scorerDefaults:\n  model: judge-model\n", "description: helps");
    for (path, text) in [
        (
            "scorers/quality/scorer.md",
            scorer(
                "name: Quality\nworkers: [helper]",
                "file: /ofr/evidence/transcript.md\nfile: /ofr/evidence/result.md\nfile: /ofr/evidence/rubric.md\nscore: good | it said hello",
            ),
        ),
        (
            "scorers/never/scorer.md",
            scorer("name: Never\nworkers: [helper]\nsamplingRate: 0", "score: bad | no"),
        ),
    ] {
        let p = f.path().join(path);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, text).unwrap();
    }
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hello").await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    let judged = task.runs[0].id;

    let list = scores(&ofrd.client, &task, 1).await;
    assert_eq!(list.len(), 1, "{list:#?}");
    let s = &list[0];
    assert_eq!(s.scorer, "Quality");
    assert_eq!(s.unit, ofr_types::ScoreUnit::Run { run: judged });
    assert_eq!(s.status, ofr_types::ScoreStatus::Done, "{s:#?}");
    assert_eq!(s.label.as_deref(), Some("good"));
    assert_eq!(s.score, Some(1.0));
    assert_eq!(s.passed, Some(true));
    assert_eq!(s.reasoning.as_deref(), Some("it said hello"));

    // The judge is a run of the task, under the judged run; the task stays as it was.
    let task = ofrd.client.task(&task.id.to_string()).await.unwrap();
    assert_eq!(task.state, RunState::Succeeded);
    let judge = task.runs.iter().find(|r| r.scorer.is_some()).unwrap();
    assert_eq!(Some(judge.id), s.scorer_run);
    assert_eq!(judge.scorer.as_deref(), Some("Quality"));
    assert_eq!(judge.parent, Some(judged));
    assert_eq!(judge.state, RunState::Succeeded);

    let mine = run_activity(&ofrd.client, &task, judge.id).await;
    let model = mine.iter().find_map(|a| match &a.kind {
        ActivityKind::HarnessStarted { model, .. } => model.clone(),
        _ => None,
    });
    assert_eq!(model.as_deref(), Some("judge-model"));
    let said = messages(&mine);
    assert!(
        said[0].contains("# Transcript") && said[0].contains("**Agent:** hello"),
        "{said:#?}"
    );
    assert_eq!(said[1], "hello\n");
    assert!(
        said[2].contains("# Quality") && said[2].contains("Passing score: 0.5"),
        "{said:#?}"
    );

    // The verdict is on the activity stream, under the judged run, and in Langfuse.
    let recorded = until(&ofrd.client, &task, 0, |a| {
        matches!(a.kind, ActivityKind::ScoreRecorded { .. })
    })
    .await;
    let last = recorded.last().unwrap();
    assert_eq!(last.run, Some(judged));
    for _ in 0..100 {
        if !collector.scores.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let sent = collector.scores.lock().unwrap().clone();
    assert_eq!(sent.len(), 1, "{sent:#?}");
    assert_eq!(sent[0]["name"], "Quality");
    assert_eq!(sent[0]["value"], 1.0);
    assert_eq!(sent[0]["dataType"], "NUMERIC");
    assert_eq!(sent[0]["traceId"], task.id.0.simple().to_string());
    assert_eq!(sent[0]["comment"], "good: it said hello");
    assert_eq!(sent[0]["observationId"], hex8(judged));

    // The factory's scores, and only failing ones.
    let all = ofrd.client.factory_scores("case", None, false, 50).await.unwrap();
    assert_eq!(all.len(), 1);
    let failing = ofrd.client.factory_scores("case", None, true, 50).await.unwrap();
    assert!(failing.is_empty());
    ofrd.stop().await;
}

fn hex8(run: ofr_types::RunId) -> String {
    run.0.as_bytes()[..8].iter().map(|b| format!("{b:02x}")).collect()
}

/// §5.7: `ofr score` judges a task on demand, whatever the sampling rate, and
/// a new score of a unit replaces the earlier one. A label the scorer lacks
/// is refused with the valid ones; a judge that returns no label is a scoring
/// error, not a failing verdict.
#[tokio::test(flavor = "multi_thread")]
async fn scoring_on_demand_replaces_and_errors_are_not_verdicts() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    for (path, text) in [
        (
            "scorers/strict/scorer.md",
            scorer(
                "name: Strict\nworkers: [helper]\nsamplingRate: 0",
                "score: great | not a label\nscore: bad | too short",
            ),
        ),
        (
            "scorers/silent/scorer.md",
            scorer("name: Silent\nworkers: [helper]\nsamplingRate: 0", "say: no verdict"),
        ),
    ] {
        let p = f.path().join(path);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, text).unwrap();
    }
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(ofrd.client.task_scores(&task.id.to_string()).await.unwrap().is_empty());

    let id = task.id.to_string();
    let started = ofrd
        .client
        .score(&id, &ofr_types::ScoreRequest::default())
        .await
        .unwrap();
    assert_eq!(started.len(), 2);
    assert!(started.iter().all(|s| s.status == ofr_types::ScoreStatus::Pending));
    let list = scores(&ofrd.client, &task, 2).await;
    let strict = list.iter().find(|s| s.scorer == "Strict").unwrap();
    assert_eq!(strict.label.as_deref(), Some("bad"));
    assert_eq!(strict.passed, Some(false));
    let silent = list.iter().find(|s| s.scorer == "Silent").unwrap();
    assert_eq!(silent.status, ofr_types::ScoreStatus::Error);
    assert_eq!(silent.passed, None);
    assert!(
        silent
            .error
            .as_deref()
            .unwrap()
            .contains("without calling submit_score")
    );

    // The invalid label was refused with the valid ones.
    let judge = strict.scorer_run.unwrap();
    let mine = run_activity(&ofrd.client, &task, judge).await;
    let errors = tool_errors(&mine);
    assert!(
        errors[0].contains("`great` is not one of this scorer's labels: `good`, `bad`"),
        "{errors:?}"
    );

    // Failing lists the bad verdict only; a scoring error is not failing.
    let failing = ofrd.client.factory_scores("case", None, true, 50).await.unwrap();
    assert_eq!(failing.len(), 1);
    assert_eq!(failing[0].scorer, "Strict");

    // Scoring again replaces the unit's score.
    let again = ofrd
        .client
        .score(
            &id,
            &ofr_types::ScoreRequest {
                run: Some(task.runs[0].id.short()),
                scorer: Some("Strict".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(again.len(), 1);
    let mut list = vec![];
    for _ in 0..600 {
        list = ofrd.client.task_scores(&id).await.unwrap();
        if list.iter().all(|s| s.status != ofr_types::ScoreStatus::Pending)
            && list.iter().any(|s| s.scorer == "Strict" && s.scorer_run != Some(judge))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(list.len(), 2, "{list:#?}");
    let strict = list.iter().find(|s| s.scorer == "Strict").unwrap();
    assert_ne!(strict.scorer_run, Some(judge));
    assert_eq!(strict.status, ofr_types::ScoreStatus::Done);

    // A scorer the factory lacks is refused.
    let err = ofrd
        .client
        .score(
            &id,
            &ofr_types::ScoreRequest {
                run: None,
                scorer: Some("Nope".into()),
            },
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no scorer named `Nope`"), "{err}");
    ofrd.stop().await;
}

/// §5.7: a stage scorer judges each visit to its stage once the stage's
/// worker names the edge out of it, and a task scorer (`scopeMode: task`)
/// judges the whole task once it ends. The evidence holds what the stage's
/// run changed in its repository, from the commit it was checked out at.
#[tokio::test(flavor = "multi_thread")]
async fn stage_and_task_scorers_judge_with_diffs() {
    if !docker_available().await {
        return;
    }
    let image = git_image().await;
    let ofrd = Ofrd::start(&[]).await;
    let f = factory(&[
        (
            "factory.yaml",
            "schemaVersion: \"0.1\"\nname: case\ncodeForges: [stub]\nrepositories:\n  - owner: acme\n    name: app\n\
                 workerDefaults:\n  model: stub-model\n  runner: box\nscorerDefaults:\n  runner: plain\n\
                 blueprint:\n  worker: foreman\n  start:\n    to: build\n  stages:\n    build:\n      worker: helper\n\
                 \x20     outputs: The build.\n      prompt: |\n        say: finish: end | built it\n      to: end\n"
                .to_string(),
        ),
        (
            "runners/box.yaml",
            format!(
                "platform:\n  os: linux\n  linux:\n    dockerImage: {image}\n\
                 setupCommands:\n  - echo changed >> README.md\n  - echo new > NEW.md\n"
            ),
        ),
        ("runners/plain.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/helper/worker.md", worker("description: helps", "Helper.")),
        (
            "scorers/stage/scorer.md",
            scorer(
                "name: Build quality\nstages: [build]",
                "file: /ofr/evidence/diffs/app.diff\nfile: /ofr/evidence/result.md\nscore: good | fine",
            ),
        ),
        (
            "scorers/task/scorer.md",
            scorer(
                "name: Whole task\nscopeMode: task",
                "file: /ofr/evidence/transcript.md\nscore: bad | meh",
            ),
        ),
    ]);
    let task = submit_to(&ofrd.client, f.path(), Target::default(), "finish: build | | build it").await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded, "{activity:#?}");
    let list = scores(&ofrd.client, &task, 2).await;
    assert_eq!(list.len(), 2, "{list:#?}");

    let stage = list.iter().find(|s| s.scorer == "Build quality").unwrap();
    let ofr_types::ScoreUnit::Stage { stage: name, run, .. } = &stage.unit else {
        panic!("{stage:#?}")
    };
    assert_eq!(name, "build");
    let helper = task.runs.iter().find(|r| r.worker == "helper").unwrap();
    assert_eq!(*run, helper.id);
    assert_eq!(stage.label.as_deref(), Some("good"));
    let mine = run_activity(&ofrd.client, &task, stage.scorer_run.unwrap()).await;
    let said = messages(&mine);
    assert!(said[0].contains("+changed") && said[0].contains("+new"), "{said:#?}");
    assert_eq!(said[1], "finish: end | built it\n");

    let whole = list.iter().find(|s| s.scorer == "Whole task").unwrap();
    assert_eq!(whole.unit, ofr_types::ScoreUnit::Task);
    assert_eq!(whole.passed, Some(false));
    let judge = whole.scorer_run.unwrap();
    let task = ofrd.client.task(&task.id.to_string()).await.unwrap();
    assert_eq!(
        task.runs.iter().find(|r| r.id == judge).unwrap().parent,
        Some(task.runs[0].id)
    );
    let mine = run_activity(&ofrd.client, &task, judge).await;
    let transcript = &messages(&mine)[0];
    // The whole tree, without other judges.
    assert!(
        transcript.contains("## foreman") && transcript.contains("## helper"),
        "{transcript}"
    );
    assert!(!transcript.contains("Build quality"), "{transcript}");
    ofrd.stop().await;
}

/// §5.7, restart recovery: a stage's child run that finished its work before
/// ofrd restarted, while the task waited at a later gate, keeps its diff. Its
/// worker scorer judges with it once the gate is answered and the run closes.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_scorer_judges_with_diffs_after_a_restart() {
    if !docker_available().await {
        return;
    }
    let (ofrd, task, implement) = changed_before_a_restart(
        "scorers/impl/scorer.md",
        scorer(
            "name: Implementation quality\nworkers: [helper]",
            "file: /ofr/evidence/diffs/app.diff\nscore: good | fine",
        ),
    )
    .await;
    let list = scores(&ofrd.client, &task, 1).await;
    let s = list.iter().find(|s| s.scorer == "Implementation quality").unwrap();
    assert_eq!(s.unit, ofr_types::ScoreUnit::Run { run: implement }, "{s:#?}");
    assert_eq!(s.status, ofr_types::ScoreStatus::Done, "{s:#?}");
    let mine = run_activity(&ofrd.client, &task, s.scorer_run.unwrap()).await;
    let said = messages(&mine);
    assert!(said[0].contains("+changed"), "{said:#?}");
    let diff = ofrd
        .data
        .join("blobs/runs")
        .join(implement.to_string())
        .join("diffs/app.diff");
    assert!(std::fs::read_to_string(diff).unwrap().contains("+changed"));
    ofrd.stop().await;
}

/// Restart recovery: without a worker scorer, the diff of a stage's child run
/// that no turn resumed after the restart is read from its sandbox, attached
/// again for it, when the run closes; and the sandbox is still removed.
#[tokio::test(flavor = "multi_thread")]
async fn a_child_runs_diff_is_read_after_a_restart() {
    if !docker_available().await {
        return;
    }
    let (ofrd, task, implement) = changed_before_a_restart(
        "scorers/task/scorer.md",
        scorer("name: Whole task\nscopeMode: task", "score: good | fine"),
    )
    .await;
    scores(&ofrd.client, &task, 1).await;
    let diff = ofrd
        .data
        .join("blobs/runs")
        .join(implement.to_string())
        .join("diffs/app.diff");
    assert!(std::fs::read_to_string(diff).unwrap().contains("+changed"));
    let label = format!("label=ofr.task={}", task.id);
    assert!(containers_gone(&label).await, "the sandboxes were not removed");
    ofrd.stop().await;
}

/// A task whose `implement` stage, a child run of `helper`, changes README.md,
/// then waits at the `review` gate while ofrd restarts; the gate is answered
/// and the task finishes. Returns the restarted ofrd, the task and the
/// implement run.
async fn changed_before_a_restart(path: &str, scorer: String) -> (Ofrd, TaskView, ofr_types::RunId) {
    let image = git_image().await;
    let ofrd = Ofrd::start(&[]).await;
    let f = factory(&[
        (
            "factory.yaml",
            "schemaVersion: \"0.1\"\nname: case\ncodeForges: [stub]\nrepositories:\n  - owner: acme\n    name: app\n\
                 workerDefaults:\n  model: stub-model\n  runner: box\nscorerDefaults:\n  runner: plain\n\
                 blueprint:\n  worker: foreman\n  start:\n    to: implement\n  stages:\n    implement:\n      worker: helper\n\
                 \x20     outputs: The change.\n      prompt: |\n        say: finish: review | changed it | review it\n      to: review\n\
                 \x20   review:\n      worker: rev\n      prompt: |\n        history\n      gates:\n        approval:\n\
                 \x20         prompt: Approve?\n          outputs: \"'yes'\"\n      to: end\n"
                .to_string(),
        ),
        (
            "runners/box.yaml",
            format!(
                "platform:\n  os: linux\n  linux:\n    dockerImage: {image}\n\
                 setupCommands:\n  - echo changed >> README.md\n"
            ),
        ),
        ("runners/plain.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/helper/worker.md", worker("description: helps", "Helper.")),
        ("workers/rev/worker.md", worker("description: reviews", "Reviewer.")),
        (path, scorer),
    ]);
    let task = submit_to(
        &ofrd.client,
        f.path(),
        Target::default(),
        "finish: implement | | change it",
    )
    .await;
    let id = task.id.to_string();
    until(&ofrd.client, &task, 0, is_question).await;
    let dir = ofrd.stop().await;

    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let c = &ofrd.client;
    c.answer_gate(&id, "review", "approval", &answer("say: finish: end | shipped"))
        .await
        .unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    let implement = done.runs.iter().find(|r| r.worker == "helper").unwrap().id;
    (ofrd, done, implement)
}

/// §5.7, ofr's choice: a judge that was working when ofrd stopped is not
/// resumed; its score ends as a scoring error.
#[tokio::test(flavor = "multi_thread")]
async fn a_judge_cut_off_by_a_restart_is_a_scoring_error() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let p = f.path().join("scorers/slow/scorer.md");
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(
        p,
        scorer("name: Slow\nworkers: [helper]", "sleep: 60\nscore: good | late"),
    )
    .unwrap();
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    // Wait for the judge's turn to start.
    until(&ofrd.client, &task, 0, |a| {
        matches!(a.kind, ActivityKind::HarnessStarted { .. }) && a.run != Some(task.runs[0].id)
    })
    .await;
    let dir = ofrd.crash().await;
    let ofrd = Ofrd::start_in(dir, &[], STUB_LOGIN).await;
    let list = ofrd.client.task_scores(&task.id.to_string()).await.unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].status, ofr_types::ScoreStatus::Error);
    assert!(list[0].error.as_deref().unwrap().contains("ofrd stopped"), "{list:#?}");
    let task = ofrd.client.task(&task.id.to_string()).await.unwrap();
    let judge = task.runs.iter().find(|r| r.scorer.is_some()).unwrap();
    assert_eq!(judge.state, RunState::Error);
    ofrd.stop().await;
}

/// Start a benchmark run of a factory's suite and wait for it to end.
async fn benchmark(
    client: &Client,
    dir: &Path,
    suite: &str,
    request: ofr_types::StartBenchmark,
) -> ofr_types::BenchmarkRunView {
    let f = client.add_factory(&dir.to_string_lossy()).await.unwrap();
    let run = client.start_benchmark(&f.name, suite, &request).await.unwrap();
    benchmark_ended(client, &run).await
}

async fn benchmark_ended(client: &Client, run: &ofr_types::BenchmarkRunView) -> ofr_types::BenchmarkRunView {
    for _ in 0..1800 {
        let now = client.benchmark_run(&run.id.to_string()).await.unwrap();
        if now.state.is_final() {
            return now;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "benchmark run did not end: {:#?}",
        client.benchmark_run(&run.id.to_string()).await.unwrap()
    );
}

/// The model each run of a task started with, by worker or scorer.
async fn models(client: &Client, task: &TaskView) -> Vec<(String, String)> {
    let task = client.task(&task.id.to_string()).await.unwrap();
    let mut out = vec![];
    for r in &task.runs {
        let mine = run_activity(client, &task, r.id).await;
        if let Some(m) = mine.iter().find_map(|a| match &a.kind {
            ActivityKind::HarnessStarted { model, .. } => model.clone(),
            _ => None,
        }) {
            out.push((r.scorer.clone().unwrap_or_else(|| r.worker.clone()), m));
        }
    }
    out
}

/// §5.8 benchmarks, a worker suite: one trial per task and configuration,
/// each an ordinary task of that worker with the configuration's `model` on
/// its runs. The built-in correctness judge reads the task's
/// `successCriteria` with labels pass and fail, on `correctnessScorer`'s
/// model; every factory scorer of the worker judges each trial, whatever its
/// sampling rate; scorers of other targets do not. The summary has one row
/// per configuration.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_suite_compares_its_configurations() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("scorerDefaults:\n  model: judge-model\n", "description: helps");
    for (path, text) in [
        (
            "scorers/quality/scorer.md",
            scorer(
                "name: Quality\nworkers: [helper]\nsamplingRate: 0",
                "score: good | fine",
            ),
        ),
        (
            "scorers/foreman/scorer.md",
            scorer(
                "name: Foreman only\nworkers: [foreman]\nsamplingRate: 0",
                "score: bad | no",
            ),
        ),
        (
            "benchmarks/smoke/suite.yaml",
            "name: Smoke\nworker: helper\ncorrectnessScorer:\n  model: correctness-model\n\
             configurations:\n  - name: fast\n    workers:\n      - worker: helper\n        model: fast-model\n\
             \x20 - name: slow\n    workers:\n      - worker: helper\n        model: slow-model\n\
             tasks: [hello, nope]\n"
                .to_string(),
        ),
        (
            "benchmarks/smoke/tasks/hello.yaml",
            "title: Hello\nprompt: \"say: hello\"\nsuccessCriteria: \"score: pass | it said hello\"\n".to_string(),
        ),
        (
            "benchmarks/smoke/tasks/nope.yaml",
            "title: Nope\nprompt: \"say: nope\"\nsuccessCriteria: \"score: fail | it did not say hello\"\n".to_string(),
        ),
    ] {
        let p = f.path().join(path);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, text).unwrap();
    }
    let c = &ofrd.client;
    let run = benchmark(c, f.path(), "smoke", Default::default()).await;
    assert_eq!(run.state, RunState::Succeeded, "{run:#?}");
    assert_eq!(run.suite, "Smoke");
    let order: Vec<(&str, &str)> = run
        .trials
        .iter()
        .map(|t| (t.task_slug.as_str(), t.configuration.as_str()))
        .collect();
    assert_eq!(
        order,
        [("hello", "fast"), ("hello", "slow"), ("nope", "fast"), ("nope", "slow")]
    );
    for t in &run.trials {
        assert_eq!(t.state, RunState::Succeeded, "{t:#?}");
        let task = c.task(&t.task.unwrap().to_string()).await.unwrap();
        let trial = task.trial.as_ref().unwrap();
        assert_eq!(trial.benchmark_run, Some(run.id));
        assert_eq!(trial.configuration, t.configuration);
        assert_eq!(task.target.worker.as_deref(), Some("helper"));
        let want = if t.configuration == "fast" {
            "fast-model"
        } else {
            "slow-model"
        };
        let models = models(c, &task).await;
        assert!(models.contains(&("helper".into(), want.into())), "{models:?}");
        assert!(
            models.contains(&("correctness".into(), "correctness-model".into())),
            "{models:?}"
        );
        assert!(models.contains(&("Quality".into(), "judge-model".into())), "{models:?}");
        assert_eq!(t.correct, Some(t.task_slug == "hello"), "{t:#?}");
        let correctness = t.scores.iter().find(|s| s.scorer == "correctness").unwrap();
        assert_eq!(correctness.unit, ofr_types::ScoreUnit::Run { run: task.runs[0].id });
        assert!(t.scores.iter().any(|s| s.scorer == "Quality" && s.score == Some(1.0)));
        assert!(!t.scores.iter().any(|s| s.scorer == "Foreman only"), "{t:#?}");
    }
    assert_eq!(run.summary.len(), 2);
    for s in &run.summary {
        assert_eq!(
            (s.trials, s.finished, s.correct, s.judged, s.scoring_errors),
            (2, 2, 1, 2, 0),
            "{s:#?}"
        );
        assert_eq!(s.scorers.len(), 1);
        assert_eq!(
            (s.scorers[0].scorer.as_str(), s.scorers[0].average, s.scorers[0].count),
            ("Quality", 1.0, 2)
        );
    }

    // Only some configurations and tasks, by name; the run is listed and
    // found by a prefix of its id.
    let one = benchmark(
        c,
        f.path(),
        "Smoke",
        ofr_types::StartBenchmark {
            configurations: vec!["slow".into()],
            tasks: vec!["hello".into()],
            parallel: Some(1),
            sealed: false,
        },
    )
    .await;
    assert_eq!(one.trials.len(), 1);
    assert_eq!(one.summary.len(), 1);
    assert_eq!(one.summary[0].configuration, "slow");
    let listed = c.benchmark_runs(Some("case"), 10).await.unwrap();
    assert_eq!(listed.iter().map(|r| r.id).collect::<Vec<_>>(), [one.id, run.id]);
    assert_eq!(c.benchmark_run(&run.id.short()).await.unwrap().id, run.id);

    // Unknown suites, configurations and tasks are refused with what there is.
    for (suite, req) in [
        ("nope", ofr_types::StartBenchmark::default()),
        (
            "smoke",
            ofr_types::StartBenchmark {
                configurations: vec!["medium".into()],
                ..Default::default()
            },
        ),
        (
            "smoke",
            ofr_types::StartBenchmark {
                tasks: vec!["bye".into()],
                ..Default::default()
            },
        ),
    ] {
        let err = c.start_benchmark("case", suite, &req).await.unwrap_err();
        let (code, _) = status(err);
        assert_eq!(code, 404);
    }
    ofrd.stop().await;
}

/// §5.8, a stage suite: each trial enters the suite's stage and ends when the
/// stage finishes, whatever edge it takes; correctness judges that stage. A
/// task's `startingRepoRefs`, in either form, are checked out at their exact
/// commits; a pinned repository the run spec does not list is added.
#[tokio::test(flavor = "multi_thread")]
async fn a_stage_suite_ends_with_its_stage_on_pinned_commits() {
    if !docker_available().await {
        return;
    }
    let image = git_image().await;
    let ofrd = Ofrd::start(&[]).await;
    let app = StubForge::commits("app");
    let docs = StubForge::commits("docs");
    assert_eq!(app.len(), 2);
    let f = factory(&[
        (
            "factory.yaml",
            "schemaVersion: \"0.1\"\nname: case\ncodeForges: [stub]\nrepositories:\n  - owner: acme\n    name: app\n\
             workerDefaults:\n  model: stub-model\n  runner: box\n\
             blueprint:\n  worker: foreman\n  start:\n    to: build\n  stages:\n    build:\n      worker: helper\n\
             \x20     prompt: |\n        file: /workspace/app/README.md\n        file: /workspace/app/CHANGELOG.md\n\
             \x20       file: /workspace/docs/README.md\n        say: finish: review | built it | review it\n      to: review\n\
             \x20   review:\n      worker: reviewer\n      prompt: |\n        say: finish: end | reviewed\n      to: end\n"
                .to_string(),
        ),
        ("runners/box.yaml", format!("platform:\n  os: linux\n  linux:\n    dockerImage: {image}\n")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/helper/worker.md", worker("description: helps", "Helper.")),
        ("workers/reviewer/worker.md", worker("description: reviews", "Reviewer.")),
        (
            "benchmarks/build/suite.yaml",
            "name: Build\nstage: build\ntasks: [pinned]\n".to_string(),
        ),
        (
            "benchmarks/build/tasks/pinned.yaml",
            format!(
                "title: Pinned\nprompt: \"say: starting\"\nsuccessCriteria: \"score: pass | built\"\n\
                 startingRepoRefs:\n  - \"stub:acme/app@{}\"\n  - codeForge: stub\n    owner: acme\n    repo: docs\n    ref: {}\n",
                app[0], docs[0]
            ),
        ),
    ]);
    let c = &ofrd.client;
    let run = benchmark(c, f.path(), "build", Default::default()).await;
    assert_eq!(run.state, RunState::Succeeded, "{run:#?}");
    assert_eq!(run.summary[0].configuration, "factory");
    let t = &run.trials[0];
    let task = c.task(&t.task.unwrap().to_string()).await.unwrap();
    if t.state != RunState::Succeeded {
        let all = until(c, &task, 0, |a| matches!(a.kind, ActivityKind::ScoreRecorded { .. })).await;
        panic!(
            "{:#?}",
            all.iter()
                .map(|a| format!("{:?} {:?}", a.run, a.kind))
                .collect::<Vec<_>>()
        );
    }
    let workers: Vec<&str> = task
        .runs
        .iter()
        .filter(|r| r.scorer.is_none())
        .map(|r| r.worker.as_str())
        .collect();
    assert_eq!(workers, ["foreman", "helper"], "the trial ends with its stage");
    let helper = task.runs.iter().find(|r| r.worker == "helper").unwrap();
    let said = messages(&run_activity(c, &task, helper.id).await);
    // The trial's prompt reaches the stage as its inputs.
    assert_eq!(said[0], "starting");
    assert_eq!(said[1], "app readme\n");
    assert!(
        said[2].starts_with("cannot read /workspace/app/CHANGELOG.md"),
        "{said:#?}"
    );
    assert_eq!(said[3], "docs readme\n");
    assert_eq!(t.correct, Some(true));
    let correctness = t.scores.iter().find(|s| s.scorer == "correctness").unwrap();
    assert!(
        matches!(&correctness.unit, ofr_types::ScoreUnit::Stage { stage, run, .. } if stage == "build" && *run == helper.id),
        "{correctness:#?}"
    );
    ofrd.stop().await;
}

/// The test image with git and python3, which the stand-in for `gh` needs.
async fn sealed_image() -> String {
    static IMAGE: tokio::sync::OnceCell<String> = tokio::sync::OnceCell::const_new();
    let git = git_image().await;
    IMAGE
        .get_or_init(|| async move {
            let dir = tempfile::tempdir().unwrap();
            let file = format!(
                "FROM {git}\nRUN apt-get update && apt-get install -y --no-install-recommends python3 && rm -rf /var/lib/apt/lists/*\n"
            );
            std::fs::write(dir.path().join("Dockerfile"), file).unwrap();
            let tag = "ofr-test-sealed:latest";
            let out = docker(&["build", "--quiet", "-t", tag, &dir.path().to_string_lossy()]).await;
            assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
            tag.to_string()
        })
        .await
        .clone()
}

/// A sealed benchmark (ofr's choice): the trial's runs share a private copy of
/// the repository, `gh` is a stand-in, and the factory's secrets stay away but
/// those a worker names in `x-test-secrets`. The judge and the API get the
/// pull requests it opened.
#[tokio::test(flavor = "multi_thread")]
async fn a_sealed_trial_reaches_no_forge() {
    if !docker_available().await {
        return;
    }
    let image = sealed_image().await;
    let app = StubForge::commits("app");
    let ofrd = Ofrd::start(&[
        ("GITHUB_TOKEN", "gh-token-123"),
        ("DEPLOY_KEY", "deploy-key-1"),
        ("PICTURE_KEY", "picture-key-1"),
    ])
    .await;
    let make = "git config --global user.name a && git config --global user.email a@b && git switch -qc more \
                && echo more >> README.md && git commit -qam 'Say more' && git push -q origin more \
                && gh pr create --title 'Say more' --body 'Why not' > /tmp/made 2>&1; echo $? >> /tmp/made";
    let look = "(git log --oneline --all | wc -l; gh pr list; gh pr view 1 --json state,files; \
                gh pr merge 1 --squash; gh issue create -t x; git pull -q; cat README.md) > /tmp/seen 2>&1";
    let [make, look] = [make, look].map(|s| s.replace(';', "~"));
    let f = factory(&[
        (
            "factory.yaml",
            "schemaVersion: \"0.1\"\nname: case\ncodeForges: [stub]\nrepositories:\n  - owner: acme\n    name: app\n\
             workerDefaults:\n  model: stub-model\n  runner: box\n"
                .to_string(),
        ),
        (
            "runners/box.yaml",
            format!("platform:\n  os: linux\n  linux:\n    dockerImage: {image}\n"),
        ),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        (
            "workers/helper/worker.md",
            worker(
                "description: helps\nsecrets: [GITHUB_TOKEN, DEPLOY_KEY, PICTURE_KEY]\n\
                 x-test-secrets: [PICTURE_KEY, GITHUB_TOKEN]\n\
                 mcpServers:\n  deploy:\n    url: https://deploy.example/mcp\n    headers: {Authorization: \"Bearer ${DEPLOY_KEY}\"}",
                "Helper.",
            ),
        ),
        ("workers/checker/worker.md", worker("description: checks", "Checker.")),
        (
            "benchmarks/whole/suite.yaml",
            "name: Whole\nscopeMode: task\ntasks: [more]\n".to_string(),
        ),
        (
            "benchmarks/whole/tasks/more.yaml",
            format!(
                "title: More\nprompt: |\n  spawn: helper: env: GITHUB_TOKEN;env: DEPLOY_KEY;env-shape: PICTURE_KEY;shell: {make};file: /tmp/made\n  \
                 spawn: checker: shell: {};file: /tmp/seen\n\
                 successCriteria: |\n  file: /ofr/evidence/pull-requests.json\n  score: pass | done\n\
                 startingRepoRefs:\n  - \"stub:acme/app@{}\"\n",
                look, app[0]
            ),
        ),
    ]);
    let c = &ofrd.client;
    let request = ofr_types::StartBenchmark {
        sealed: true,
        ..Default::default()
    };
    let run = benchmark(c, f.path(), "whole", request).await;
    assert!(run.sealed);
    let id = run.trials[0].task.unwrap().to_string();
    let task = c.task(&id).await.unwrap();
    let mut said = HashMap::new();
    for r in &task.runs {
        let who = r.scorer.clone().unwrap_or_else(|| r.worker.clone());
        said.insert(who, messages(&run_activity(c, &task, r.id).await));
    }
    assert!(task.sealed);
    assert_eq!(run.trials[0].correct, Some(true), "{task:#?}\n{said:#?}");
    let helper = &said["helper"];
    assert_eq!(
        helper[..3],
        [
            "GITHUB_TOKEN is unset",
            "DEPLOY_KEY is unset",
            "PICTURE_KEY has 13 chars, ends y-1"
        ]
    );
    assert_eq!(helper[3], "https://github.test/acme/app/pull/1\n0\n");
    let seen = &said["checker"][0];
    let lines: Vec<&str> = seen.lines().collect();
    assert_eq!(lines[0], "2", "only the pinned commit and the new one: {seen}");
    assert_eq!(lines[1], "1\tSay more\tmore\tOPEN");
    assert_eq!(lines[2], r#"{"state": "OPEN", "files": [{"path": "README.md"}]}"#);
    assert_eq!(lines[3], "Merged pull request #1");
    assert!(lines[4].contains("does not exist in a sealed run"), "{seen}");
    assert_eq!(lines[5..], ["app readme", "more"]);
    let evidence = &said["correctness"][0];
    assert!(evidence.contains("+more") && evidence.contains("MERGED"), "{evidence}");

    let pulls = c.sealed_pull_requests(&id).await.unwrap();
    assert_eq!(pulls.len(), 1);
    assert_eq!(
        (
            pulls[0].repository.as_str(),
            pulls[0].branch.as_str(),
            pulls[0].base.as_str(),
            pulls[0].body.as_str()
        ),
        ("acme/app", "more", "main", "Why not")
    );
    assert!(pulls[0].diff.contains("+more"));
    let left = ofrd.data.join("blobs/sealed").join(&id);
    let left: Vec<_> = std::fs::read_dir(left)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(left, ["pull-requests.json"], "the copies are gone");
    let notices: Vec<_> = run_activity(c, &task, task.runs.iter().find(|r| r.worker == "helper").unwrap().id)
        .await
        .into_iter()
        .filter_map(|a| match a.kind {
            ActivityKind::Notice { message } => Some(message),
            _ => None,
        })
        .collect();
    assert!(
        notices.iter().any(|n| n.contains("MCP server `deploy`")),
        "{notices:#?}"
    );
    ofrd.stop().await;
}

/// §5.8, a `scopeMode: task` suite: each trial runs the whole task from its
/// entry point, and is not a conversation even when the foreman leads it.
/// Task scorers judge it. Cancelling a run cancels running trials and starts
/// no more.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_suite_runs_whole_tasks_and_cancels() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    for (path, text) in [
        (
            "scorers/whole/scorer.md",
            scorer("name: Whole\nscopeMode: task\nsamplingRate: 0", "score: good | fine"),
        ),
        (
            "benchmarks/whole/suite.yaml",
            "name: Whole\nscopeMode: task\ntasks: [done]\n".to_string(),
        ),
        (
            "benchmarks/whole/tasks/done.yaml",
            "title: Done\nprompt: \"say: done\"\nsuccessCriteria: \"score: pass | done\"\n".to_string(),
        ),
        (
            "benchmarks/slow/suite.yaml",
            "name: Slow\nscopeMode: task\ntasks: [one, two]\n".to_string(),
        ),
        (
            "benchmarks/slow/tasks/one.yaml",
            "title: One\nprompt: \"sleep: 60\"\nsuccessCriteria: \"score: pass | ok\"\n".to_string(),
        ),
        (
            "benchmarks/slow/tasks/two.yaml",
            "title: Two\nprompt: \"sleep: 60\"\nsuccessCriteria: \"score: pass | ok\"\n".to_string(),
        ),
    ] {
        let p = f.path().join(path);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, text).unwrap();
    }
    let c = &ofrd.client;
    let run = benchmark(c, f.path(), "whole", Default::default()).await;
    assert_eq!(run.state, RunState::Succeeded, "{run:#?}");
    let t = &run.trials[0];
    assert_eq!(t.state, RunState::Succeeded, "{t:#?}");
    assert_eq!(t.correct, Some(true));
    let task = c.task(&t.task.unwrap().to_string()).await.unwrap();
    assert_eq!(task.runs[0].worker, "foreman");
    for name in ["correctness", "Whole"] {
        let s = t.scores.iter().find(|s| s.scorer == name).unwrap();
        assert_eq!(s.unit, ofr_types::ScoreUnit::Task, "{s:#?}");
    }

    // Cancel while the first trial runs; the second never starts.
    let started = c
        .start_benchmark(
            "case",
            "slow",
            &ofr_types::StartBenchmark {
                parallel: Some(1),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    for _ in 0..300 {
        let now = c.benchmark_run(&started.id.to_string()).await.unwrap();
        if now.trials[0].state == RunState::Inprogress {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    c.cancel_benchmark(&started.id.to_string()).await.unwrap();
    let ended = benchmark_ended(c, &started).await;
    assert_eq!(ended.state, RunState::Cancelled, "{ended:#?}");
    assert_eq!(ended.trials[0].state, RunState::Cancelled);
    assert_eq!(ended.trials[1].state, RunState::Cancelled);
    assert!(ended.trials[1].task.is_none());
    let (code, _) = status(c.cancel_benchmark(&started.id.to_string()).await.unwrap_err());
    assert_eq!(code, 409);
    ofrd.stop().await;
}

/// A login for each stand-in harness.
const AGENT_LOGIN: &[(&str, &str)] = &[
    ("CLAUDE_CODE_OAUTH_TOKEN", "stub-login"),
    ("OPENAI_API_KEY", "stub-openai"),
    ("GEMINI_API_KEY", "stub-gemini"),
    ("ANTHROPIC_API_KEY", "stub-anthropic"),
    ("STUB_AGENT_KEY", "stub-agent-key"),
];

/// A run is the same whatever `harness.type` runs it (§5.1 leaves the types to
/// the runtime): the agent gets the worker's instructions and settings, its
/// messages and tool calls are the run's activity, it reaches ofr's own tools
/// under a network policy, each message is a turn of one session, and the
/// session goes on after ofrd restarts. `harness` is the worker's `harness`
/// block; `shows` are messages the agent writes about what it was given.
async fn a_harness_works(harness: &str, shows: &[&str]) {
    if !docker_available().await {
        return;
    }
    let f = factory(&[
        ("factory.yaml", manifest("networkPolicy: {}\n")),
        ("runners/box.yaml", runner("")),
        (
            "workers/foreman/worker.md",
            worker(
                &format!("workerRole: foreman\nharness: {harness}"),
                "You are the foreman.",
            ),
        ),
        (
            "workers/helper/worker.md",
            worker(
                &format!("description: helps\nharness: {harness}"),
                "You are the helper.",
            ),
        ),
    ]);
    let ofrd = Ofrd::start_with_login(&[], AGENT_LOGIN).await;
    let task = submit(
        &ofrd.client,
        f.path(),
        None,
        "settings\nsay: hello\nspawn: helper: say: from the helper\nsay: spawned",
    )
    .await;
    let id = task.id.to_string();
    let seen = next_turn(&ofrd.client, &task, 0).await;
    let said = messages(&seen);
    for text in shows.iter().chain(&["hello", "from the helper", "spawned"]) {
        assert!(said.iter().any(|m| m.contains(text)), "no {text:?} in {seen:#?}");
    }
    assert!(
        said.iter()
            .any(|m| m.starts_with("instructions: ") && m.contains("You are the foreman.")),
        "{seen:#?}"
    );
    // Each message is whole, and nobody else's is shown.
    assert_eq!(said.iter().filter(|m| *m == "hello").count(), 1, "{said:#?}");
    assert!(!said.iter().any(|m| m.contains("subagent's own")), "{said:#?}");
    let (mut call, mut result) = (None, None);
    for a in &seen {
        match &a.kind {
            ActivityKind::ToolCall { id, name, .. } if name.contains("spawn_worker") => call = Some(id.clone()),
            ActivityKind::ToolResult { id, is_error, .. } if Some(id) == call.as_ref() => result = Some(*is_error),
            _ => {}
        }
    }
    assert_eq!(result, Some(false), "no spawn_worker call and result: {seen:#?}");
    let Some(ActivityKind::YourTurn { message, .. }) = seen.last().map(|a| a.kind.clone()) else {
        unreachable!()
    };
    assert_eq!(message, "spawned");

    // The next message is a turn of the same session.
    ofrd.client.send_message(&id, &say("history")).await.unwrap();
    let seen = next_turn(&ofrd.client, &task, seen.last().unwrap().seq).await;
    assert_eq!(messages(&seen), ["history 2"], "{seen:#?}");

    // So is one after ofrd restarts.
    let ofrd = Ofrd::start_in(ofrd.stop().await, &[], AGENT_LOGIN).await;
    ofrd.client
        .send_message(&id, &say("history\nend: wrapped up"))
        .await
        .unwrap();
    let (done, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    let after: Vec<_> = messages(&activity)
        .into_iter()
        .filter(|m| m.starts_with("history") || m.starts_with("replayed"))
        .collect();
    assert_eq!(after, ["history 2", "history 3"], "{activity:#?}");
    assert_eq!(done.runs[0].result.as_deref(), Some("wrapped up"));

    // A turn the agent reports as failed ends the run in ERROR, saying why.
    let failed = submit(&ofrd.client, f.path(), Some("helper"), "say: trying\nfail").await;
    let (failed, activity) = finish(&ofrd.client, &failed).await;
    assert!(
        matches!(failed.state, RunState::Failed | RunState::Error),
        "{activity:#?}"
    );
    assert!(failed.runs[0].reason.is_some(), "{failed:#?}");

    // So does an agent that dies.
    let died = submit(&ofrd.client, f.path(), Some("helper"), "say: trying\nexit: 3").await;
    let (died, activity) = finish(&ofrd.client, &died).await;
    assert!(
        matches!(died.state, RunState::Failed | RunState::Error),
        "{activity:#?}"
    );
    ofrd.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn codex_runs_a_worker() {
    // The key is given to codex over its protocol, not in its environment.
    let shows = ["login chars: 11", "effort: high"];
    a_harness_works("{type: codex, model: gpt-5, reasoningLevel: high}", &shows).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn gemini_runs_a_worker() {
    a_harness_works(
        "{type: gemini, model: gemini-3-pro, reasoningLevel: low}",
        &["effort: LOW"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pi_runs_a_worker() {
    a_harness_works(
        "{type: pi, model: anthropic/some-model, reasoningLevel: high}",
        &["effort: high"],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_acp_agent_runs_a_worker() {
    a_harness_works("{type: stub-acp, model: large}", &["model: large", "permission: yes"]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_uhp_server_runs_a_worker() {
    a_harness_works("{type: stub-uhp, model: some-model}", &["skills: "]).await;
}

/// Two folders of test tasks for improvement rounds, one task each. `task` is
/// the end of both tasks' files.
fn test_tasks(suite: &str, task: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (folder, name) in [("visible", "easy"), ("hidden", "hard")] {
        let place = dir.path().join(folder).join("benchmarks/books");
        std::fs::create_dir_all(place.join("tasks")).unwrap();
        let suite = format!("name: Books\n{suite}\ntasks: [{name}]\n");
        std::fs::write(place.join("suite.yaml"), suite).unwrap();
        std::fs::write(
            place.join("tasks").join(format!("{name}.yaml")),
            format!("title: {name}\n{task}"),
        )
        .unwrap();
    }
    dir
}

async fn use_tests(c: &Client, factory: &str, tests: &Path, limit: f64) {
    let folder = |name: &str| Some(Some(tests.join(name).to_string_lossy().into_owned()));
    let change = ofr_types::ChangeSettings {
        visible_tests: folder("visible"),
        hidden_tests: folder("hidden"),
        round_limit_usd: Some(Some(limit)),
        ..Default::default()
    };
    c.change_settings(factory, &change).await.unwrap();
}

/// A factory in the folder `fac` of the stub repository `name`, whose
/// `improver` compares it with a change.
fn lab(name: &str, image: &str, rest: &[(&str, String)], blueprint: &str) -> PathBuf {
    let mut files = vec![
        (
            "fac/factory.yaml",
            format!(
                "schemaVersion: \"0.1\"\nname: case\ncodeForges: [stub]\nrepositories:\n  - {{owner: acme, name: app}}\n  \
                 - {{owner: acme, name: {name}, deferred: true}}\nworkerDefaults:\n  model: stub-model\n  runner: box\n{blueprint}"
            ),
        ),
        ("fac/README.md", "Not one of a factory's own files.\n".into()),
        (
            "fac/runners/box.yaml",
            format!("platform:\n  os: linux\n  linux:\n    dockerImage: {image}\n"),
        ),
        (
            "fac/workers/foreman/worker.md",
            worker("workerRole: foreman", "Foreman."),
        ),
        ("fac/workers/helper/worker.md", worker("description: helps", "Helper.")),
        (
            "fac/workers/improver/worker.md",
            worker(
                &format!("description: improves\nrequiredRepos: [{{owner: acme, name: {name}}}]\nx-comparisons: run"),
                "Improver.",
            ),
        ),
    ];
    files.extend(rest.iter().cloned());
    StubForge::repository(name, &files).join("fac")
}

/// What an improver's agent does first: commit a change of the factory.
fn change(repository: &str, edit: &str) -> String {
    format!(
        "shell: cd /workspace/{repository} && git config --global user.name a && git config --global user.email a@b \
         && git switch -qC idea && {edit} && git commit -qam idea\n"
    )
}

fn compare(repository: &str, commit: &str) -> String {
    format!(
        "shell: cd /workspace/{repository} && factory-compare {commit} > /tmp/out 2>&1; echo \"exit $?\" >> /tmp/out\nfile: /tmp/out\n"
    )
}

/// An improvement round (ofr's choice): `factory-compare` runs the factory in
/// use and a changed one on the same sealed test tasks, three times each. Gates
/// get the task's `x-answer`, its `x-check` has to succeed, and the worker
/// learns the hidden tasks' results only as totals. The next worker finds the
/// comparison, with the names Git has for both versions.
#[tokio::test(flavor = "multi_thread")]
async fn a_round_compares_a_changed_factory() {
    if !docker_available().await {
        return;
    }
    let image = sealed_image().await;
    let make = "git config --global user.name a && git config --global user.email a@b && git switch -qc book \
                && echo bad > BOOK && git add BOOK && git commit -qm Book && git push -q origin book \
                && gh pr create --title Book --body b";
    let look =
        "ls /factory > /tmp/ls; command -v factory-compare >> /tmp/ls; cat /factory/comparisons/*.json > /tmp/seen";
    let blueprint = format!(
        "blueprint:\n  worker: foreman\n  start:\n    to: build\n  stages:\n    build:\n      worker: helper\n\
         \x20     prompt: |\n        shell: {make}\n        cost: 0.5\n        gate: approval | ready\n\
         \x20     gates:\n        approval:\n          prompt: Approve?\n          outputs: \"'yes'\"\n      to: end\n\
         \x20   improve:\n      worker: improver\n      prompt: Improve the factory.\n      to: review\n\
         \x20   review:\n      worker: reviewer\n      prompt: |\n        shell: {look}\n        file: /tmp/ls\n\
         \x20       file: /tmp/seen\n        say: finish: end | fine\n      to: end\n"
    );
    let reviewer = worker("description: reviews\nx-comparisons: read", "Reviewer.");
    let rest = [("fac/workers/reviewer/worker.md", reviewer)];
    let fac = lab("lab-compare", &image, &rest, &blueprint);
    let tests = test_tasks(
        "scopeMode: task",
        &format!(
            "prompt: \"finish: build | | make a book\"\nx-answer: \"say: finish: end | built\"\n\
             x-check: |\n  cat BOOK\n  echo looked > /tmp/evidence/looked\n  grep -q good BOOK\n\
             successCriteria: |\n  file: /tmp/evidence/check.txt\n  file: /tmp/evidence/looked\n  score: pass | fine\n\
             startingRepoRefs:\n  - \"stub:acme/app@{}\"\n",
            StubForge::commits("app")[0]
        ),
    );
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    c.add_factory(&fac.to_string_lossy()).await.unwrap();
    use_tests(c, "case", tests.path(), 25.0).await;
    let script = [
        change(
            "lab-compare",
            "sed -i 's/echo bad/echo good/; s/0.5/0.25/' fac/factory.yaml",
        ),
        "shell: cd /workspace/lab-compare && git rev-parse HEAD~1:fac HEAD:fac > /tmp/trees\nfile: /tmp/trees\n".into(),
        compare("lab-compare", "HEAD"),
        // One comparison a round: the same commit has its result, another gets none.
        compare("lab-compare", "HEAD"),
        "shell: cd /workspace/lab-compare && echo >> fac/factory.yaml && git commit -qam more\n".into(),
        compare("lab-compare", "HEAD"),
        "say: finish: review | round: pull request https://github.test/acme/lab-compare/pull/7 | look\n".into(),
    ]
    .concat();
    let target = Target {
        stage: Some("improve".into()),
        ..Default::default()
    };
    let task = submit_to(c, &fac, target, &script).await;
    let (task, activity) = finish(c, &task).await;
    let by = |worker: &str| {
        let run = task.runs.iter().find(|r| r.worker == worker).unwrap().id;
        messages(
            &activity
                .iter()
                .filter(|a| a.run == Some(run))
                .cloned()
                .collect::<Vec<_>>(),
        )
    };
    let said = by("improver");
    assert_eq!(said.len(), 5, "{said:#?}");
    let trees: Vec<&str> = said[0].lines().collect();
    let (printed, exit) = said[1].rsplit_once("exit ").unwrap();
    assert_eq!(exit, "0\n", "{printed}");
    let result: ofr_types::ComparisonResult = serde_json::from_str(printed).unwrap();
    assert_eq!([result.current.tree.as_str(), result.changed.tree.as_str()], trees[..]);
    let easy = &result.visible["books/easy"];
    assert_eq!((easy.current.passes, easy.current.runs), (0, 3));
    assert_eq!((easy.changed.passes, easy.changed.runs), (3, 3));
    assert_eq!(easy.changed.average_cost_usd, 0.25);
    assert_eq!(result.hidden.tasks, 1);
    assert_eq!(
        (result.hidden.totals.current.passes, result.hidden.totals.changed.passes),
        (0, 3)
    );
    assert_eq!((result.current.cost_usd, result.changed.cost_usd), (3.0, 1.5));
    assert_eq!(result.changed.cost_per_success_usd, Some(0.25));
    assert_eq!(result.cost_per_success_change_percent, None);
    assert!(!printed.contains("hard"), "a hidden task's name got out: {printed}");
    assert_eq!(said[2], said[1]);
    assert!(
        said[3].contains("already has its comparison") && said[3].ends_with("exit 1\n"),
        "{}",
        said[3]
    );

    let seen = by("reviewer");
    assert_eq!(seen[0], "comparisons\n");
    assert_eq!(
        serde_json::from_str::<ofr_types::ComparisonResult>(&seen[1]).unwrap(),
        result
    );

    let rounds = c.rounds("case").await.unwrap();
    assert_eq!(rounds.len(), 1);
    let round = c.round(&task.id.short()).await.unwrap();
    assert_eq!(round, rounds[0]);
    assert_eq!((round.task, round.state), (task.id, RunState::Succeeded));
    assert_eq!(
        round.pull_request.as_deref(),
        Some("https://github.test/acme/lab-compare/pull/7")
    );
    assert_eq!(round.spent_usd, 4.5);
    let comparison = round.comparison.unwrap();
    assert_eq!(comparison.state, RunState::Succeeded);
    assert_eq!(comparison.result, Some(result));
    assert_eq!(comparison.runs.len(), 12);
    // They took turns.
    let turns: Vec<bool> = comparison.runs.iter().map(|r| r.changed).collect();
    assert_eq!(turns[..8], [false, true, false, true, true, false, true, false]);
    let one = c.task(&comparison.runs[0].task.unwrap().to_string()).await.unwrap();
    assert!(one.sealed);
    assert_eq!(one.trial.unwrap().round, Some(task.id));
    // The round's money is not the month's, and nothing of it stays behind.
    assert_eq!(c.factory_settings("case").await.unwrap().month_spent_usd, 0.0);
    let left = std::fs::read_dir(ofrd.data.join("blobs/rounds")).unwrap().count();
    assert_eq!(left, 0, "the copies of both versions are gone");
    let sealed = ofrd.data.join("blobs/sealed").join(one.id.to_string());
    assert!(!sealed.join("shared").exists(), "the test run's repositories are gone");
    ofrd.stop().await;
}

/// A comparison goes on by itself after ofrd stopped, needs no place of its
/// own beside the worker that waits for it, and has its result ready when that
/// worker asks again. One that reaches the round's limit ends without one.
#[tokio::test(flavor = "multi_thread")]
async fn a_comparison_goes_on_after_a_restart_and_ends_at_the_limit() {
    if !docker_available().await {
        return;
    }
    let fac = lab("lab-restart", &sealed_image().await, &[], "");
    let tests = test_tasks(
        "worker: helper",
        "prompt: \"cost: 1\"\nsuccessCriteria: \"score: pass | ok\"\n",
    );
    let ofrd = one_at_a_time(DataDir::new()).await;
    let script =
        change("lab-restart", "sed -i s/Helper/Better/ fac/workers/helper/worker.md") + &compare("lab-restart", "HEAD");
    let c = &ofrd.client;
    c.add_factory(&fac.to_string_lossy()).await.unwrap();
    use_tests(c, "case", tests.path(), 100.0).await;
    let task = submit(c, &fac, Some("improver"), &script).await;
    let id = task.id.to_string();
    let judged = async |c: &Client, want: usize| {
        for _ in 0..1200 {
            let round = c.round(&id).await.ok();
            let comparison = round.and_then(|r| r.comparison);
            if comparison.is_some_and(|k| k.runs.iter().filter(|r| r.passed.is_some()).count() >= want) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("{want} test runs were not judged: {:#?}", c.round(&id).await);
    };
    judged(c, 2).await;
    let ofrd = one_at_a_time(ofrd.crash().await).await;
    let c = &ofrd.client;
    // The worker's turn waits for a person; its comparison does not.
    let (q, _) = asks_to_retry(c, &task, 0).await;
    judged(c, 12).await;
    c.answer_question(&id, q.id, &choose("retry", "")).await.unwrap();
    let (_, activity) = finish(c, &task).await;
    let said = messages(&activity);
    let (printed, exit) = said.last().unwrap().rsplit_once("exit ").unwrap();
    assert_eq!(exit, "0\n", "{printed}");
    let result: ofr_types::ComparisonResult = serde_json::from_str(printed).unwrap();
    assert_eq!((result.current.visible_passes, result.changed.visible_passes), (3, 3));
    assert_eq!(result.cost_per_success_change_percent, Some(0.0));

    use_tests(c, "case", tests.path(), 2.0).await;
    let task = submit(c, &fac, Some("improver"), &script).await;
    let (_, activity) = finish(c, &task).await;
    let said = messages(&activity);
    assert_eq!(
        said.last().unwrap(),
        "There is no comparison. The test runs reached the limit of $2.00 for one round.\nexit 1\n"
    );
    let round = c.round(&task.id.to_string()).await.unwrap();
    assert_eq!(round.comparison.unwrap().state, RunState::Failed);
    assert!(round.spent_usd >= 2.0 && round.spent_usd <= 3.0, "{}", round.spent_usd);
    ofrd.stop().await;
}

/// `x-past-tasks` (ofr's choice): the worker finds the factory's tasks of the
/// last 30 days in `/factory/history`, with a transcript for each stage, and
/// neither its own nor test runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_reads_past_tasks() {
    if !docker_available().await {
        return;
    }
    let f = with_blueprint(
        "  worker: foreman\n  start:\n    to: build\n  stages:\n    build:\n      worker: helper\n      prompt: |\n\
         \x20       say: building\n        cost: 0.5\n        say: finish: end | built it\n      to: end\n",
        &["helper"],
    );
    std::fs::create_dir_all(f.path().join("workers/reader")).unwrap();
    std::fs::write(
        f.path().join("workers/reader/worker.md"),
        worker("description: reads\nx-past-tasks: true", "Reader."),
    )
    .unwrap();
    let ofrd = Ofrd::start(&[]).await;
    let c = &ofrd.client;
    let past = submit_to(c, f.path(), Target::default(), "finish: build | | a small one").await;
    finish(c, &past).await;
    let script = "shell: cd /factory/history && ls > /tmp/ls && cat */task.json > /tmp/task && cat */01-build.md > /tmp/build\n\
                  file: /tmp/ls\nfile: /tmp/task\nfile: /tmp/build";
    let task = submit(c, f.path(), Some("reader"), script).await;
    let (_, activity) = finish(c, &task).await;
    let said = messages(&activity);
    assert_eq!(said[0], format!("{}\n", past.id));
    let about: serde_json::Value = serde_json::from_str(&said[1]).unwrap();
    assert_eq!(about["request"], "finish: build | | a small one");
    assert_eq!(about["status"], "SUCCEEDED");
    let stage = &about["stages"][0];
    assert_eq!(stage["stage"], "build");
    assert_eq!(stage["transcript"], "01-build.md");
    assert_eq!(stage["output"], "finish: end | built it");
    assert_eq!(stage["costUsd"], 0.5);
    assert!(said[2].contains("**Agent:** building"), "{}", said[2]);
    ofrd.stop().await;
}

/// A try (ofr's extension): one sealed task with a factory that is not added.
/// It works from a copy, gets the secrets a person allowed and no others, asks
/// at gates, goes on after a restart, and stays apart from the added factory
/// of the same name.
#[tokio::test(flavor = "multi_thread")]
async fn a_try_does_one_task_with_a_factory_that_is_not_added() {
    if !docker_available().await {
        return;
    }
    let image = sealed_image().await;
    let secrets = [
        ("GITHUB_TOKEN", "gh-token-123"),
        ("DEPLOY_KEY", "deploy-key-1"),
        ("PICTURE_KEY", "picture-key-1"),
    ];
    let make = "git config --global user.name a && git config --global user.email a@b && git switch -qc more \
                && echo more >> README.md && git commit -qam More && git push -q origin more \
                && gh pr create --title More --body b; echo hello > /tmp/note.txt";
    let draft = |rest: &str| {
        factory(&[
            (
                "factory.yaml",
                format!(
                    "schemaVersion: \"0.1\"\nname: case\ncodeForges: [stub]\nrepositories: []\n\
                     workerDefaults:\n  model: stub-model\n  runner: box\n{rest}\
                     blueprint:\n  worker: foreman\n  start:\n    to: build\n  stages:\n    build:\n      worker: helper\n\
                     \x20     prompt: |\n        env: GITHUB_TOKEN\n        env: DEPLOY_KEY\n        env-shape: PICTURE_KEY\n\
                     \x20       shell: {make}\n        deliver: /tmp/note.txt | A note\n        cost: 0.5\n        gate: approval | ready\n\
                     \x20     gates:\n        approval:\n          prompt: Approve?\n          outputs: \"'yes'\"\n      to: end\n"
                ),
            ),
            (
                "runners/box.yaml",
                format!("platform:\n  os: linux\n  linux:\n    dockerImage: {image}\n"),
            ),
            ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
            (
                "workers/helper/worker.md",
                worker(
                    "description: helps\nsecrets: [GITHUB_TOKEN, DEPLOY_KEY, PICTURE_KEY]",
                    "Helper.",
                ),
            ),
        ])
    };
    let ofrd = Ofrd::start(&secrets).await;
    let c = &ofrd.client;
    let added = basic("", "description: helps");
    c.add_factory(&added.path().to_string_lossy()).await.unwrap();

    let dir = draft("");
    let request = ofr_types::TryFactory {
        path: dir.path().to_string_lossy().into_owned(),
        prompt: "finish: build | | go".into(),
        repo: Some("stub:acme/app".parse().unwrap()),
        secrets: vec!["PICTURE_KEY".into()],
        limit_usd: Some(3.0),
    };
    let refused = async |change: &dyn Fn(&mut ofr_types::TryFactory)| {
        let mut r = request.clone();
        change(&mut r);
        let error = format!("{:?}", c.try_factory(&r).await.unwrap_err());
        assert!(error.contains("status: 4"), "{error}");
        error
    };
    let said = refused(&|r| r.secrets = vec!["GITHUB_TOKEN".into()]).await;
    assert!(said.contains("never gets `GITHUB_TOKEN`"), "{said}");
    let said = refused(&|r| r.secrets = vec!["OTHER".into()]).await;
    assert!(said.contains("does not use a secret `OTHER`"), "{said}");
    refused(&|r| r.prompt = " ".into()).await;
    refused(&|r| r.limit_usd = Some(0.0)).await;
    let broken = draft("colour: red\n");
    let said = refused(&|r| r.path = broken.path().to_string_lossy().into_owned()).await;
    assert!(said.contains("colour"), "{said}");
    // A login of its own choice is a secret like any other.
    let login = draft("");
    let manifest = login.path().join("factory.yaml");
    let harness = "harness: {type: claude, model: stub-model, auth: {source: secret, secretName: DEPLOY_KEY}}";
    let text = std::fs::read_to_string(&manifest).unwrap();
    std::fs::write(&manifest, text.replace("model: stub-model", harness)).unwrap();
    let said = refused(&|r| r.path = login.path().to_string_lossy().into_owned()).await;
    assert!(said.contains("logs in with the secret `DEPLOY_KEY`"), "{said}");

    let task = c.try_factory(&request).await.unwrap();
    assert!(task.is_try && task.sealed);
    assert_eq!(task.limit_usd, Some(3.0));
    let id = task.id.to_string();
    let asked = |a: &Activity| matches!(a.kind, ActivityKind::GateOpened { .. });
    let seen = until(c, &task, 0, asked).await;
    let said = messages(&seen);
    assert_eq!(
        said,
        [
            "GITHUB_TOKEN is unset",
            "DEPLOY_KEY is unset",
            "PICTURE_KEY has 13 chars, ends y-1"
        ]
    );

    // Nothing of it is the added factory's.
    assert_eq!(c.factories().await.unwrap().len(), 1);
    let listed = async |c: &Client, tries| {
        let query = TaskQuery {
            tries,
            ..Default::default()
        };
        let all = c.tasks(&query).await.unwrap();
        all.iter().map(|t| t.id).collect::<Vec<_>>()
    };
    assert_eq!(listed(c, false).await, []);
    assert_eq!(listed(c, true).await, [task.id]);
    assert_eq!(c.factory_settings("case").await.unwrap().month_spent_usd, 0.0);
    let (code, _) = status(c.score(&id, &Default::default()).await.unwrap_err());
    assert_eq!(code, 409);

    // The draft may change or go, and so may the added factory.
    drop(dir);
    let ofrd = Ofrd::start_in(ofrd.stop().await, &secrets, STUB_LOGIN).await;
    let c = &ofrd.client;
    c.remove_factory("case").await.unwrap();
    c.answer_gate(&id, "build", "approval", &answer("say: finish: end | built"))
        .await
        .unwrap();
    let (done, activity) = finish(c, &task).await;
    assert_eq!(done.state, RunState::Succeeded, "{activity:#?}");
    assert_eq!(done.cost_usd, Some(0.5));
    assert_eq!(done.deliverables[0].title, "A note");
    assert_eq!(c.sealed_pull_requests(&id).await.unwrap()[0].title, "More");
    assert_eq!(listed(c, true).await, [task.id]);
    let copies = std::fs::read_dir(ofrd.data.join("factories")).map(|d| d.count());
    assert_eq!(copies.unwrap_or(0), 0, "its copy of the factory is gone");
    ofrd.stop().await;
}

/// A factory that plans tasks for a project's list. A task's text says which
/// pull request its worker delivers.
async fn planner() -> tempfile::TempDir {
    let f = with_blueprint(
        "  worker: foreman
  x-task-list: {stage: implement}
  start:
    to: plan
  stages:
    plan:
      worker: planner
      prompt: Plan.
      gates:
        approval:
          prompt: Approve the plan?
          outputs: The decision.
          x-answers: [approved, changes]
          x-approves-tasks: approved
      to:
        - stage: end
          when: The tasks are on the list.
        - stage: implement
          when: Otherwise.
    implement:
      worker: dev
      prompt: Build it.
      to: end
",
        &["planner", "dev"],
    );
    let yaml = f.path().join("factory.yaml");
    let text = std::fs::read_to_string(&yaml).unwrap();
    std::fs::write(&yaml, format!("{text}codeForges: [stub]\n")).unwrap();
    let image = format!(
        "platform:\n  os: linux\n  linux:\n    dockerImage: {}\n",
        git_image().await
    );
    std::fs::write(f.path().join("runners/box.yaml"), image).unwrap();
    f
}

/// The text of a task whose worker delivers a pull request, for a `propose`
/// in the inputs of a stage.
fn delivers(url: &str) -> String {
    format!("deliver: {url}~say: finish: end ¦ opened it")
}

async fn listed(c: &Client, what: &str, done: impl Fn(&TaskListView) -> bool) -> TaskListView {
    let mut last = None;
    for _ in 0..600 {
        let l = c.list(APP).await.unwrap();
        if done(&l) {
            return l;
        }
        last = Some(l);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("{what} never happened: {last:#?}");
}

fn statuses(l: &TaskListView) -> Vec<(u32, EntryStatus)> {
    l.entries.iter().map(|e| (e.number, e.status)).collect()
}

const APP: &str = "stub:acme/app";

fn quick_lists(c: &mut RuntimeConfig) {
    c.follow_interval = Duration::from_millis(300);
}

/// ofr's extension `x-task-list`: a plan's tasks go on the project's list once
/// a person approves it, ofr starts one after another, each is done when its
/// pull request is merged, and all of that survives a restart.
#[tokio::test(flavor = "multi_thread")]
async fn an_approved_plan_becomes_tasks_done_one_after_another() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, quick_lists).await;
    let c = &ofrd.client;
    let f = planner().await;
    let (one, two) = (pull(601, merged("aaa")), pull(602, PullRequestState::Open));
    let added = c.add_factory(&f.path().to_string_lossy()).await.unwrap();
    let propose = format!(
        "propose: The whole plan. | Sound | {} | | Mute | {} | 1;gate: approval | please",
        delivers(&one),
        delivers(&two)
    );
    let planning = c
        .submit(
            &added.name,
            &SubmitTask {
                prompt: format!("finish: plan | | {propose}"),
                repos: vec![APP.parse().unwrap()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let id = planning.id.to_string();
    let seen = until(c, &planning, 0, is_question).await;
    assert_eq!(tool_errors(&seen), Vec::<String>::new());
    let q = c.task(&id).await.unwrap().questions[0].clone();
    let p = q.proposal.clone().unwrap();
    assert_eq!((p.tasks, p.approve.as_str()), (2, "approved"));
    let note = q.note.unwrap();
    assert!(note.starts_with("please\n\n"), "{note}");
    assert!(note.contains("\n1. Sound\n2. Mute (after 1)"), "{note}");
    assert!(
        c.list(APP).await.unwrap().entries.is_empty(),
        "only a person puts them there"
    );

    // Another answer puts nothing on the list, and says so.
    let after = seen.last().unwrap().seq;
    c.answer_question(&id, q.id, &choose("changes", "gate: approval | again"))
        .await
        .unwrap();
    let seen = until(c, &planning, after, is_question).await;
    assert!(c.list(APP).await.unwrap().entries.is_empty());
    let q = c
        .task(&id)
        .await
        .unwrap()
        .questions
        .into_iter()
        .find(|q| q.is_open())
        .unwrap();
    let yes = Answer {
        limit_usd: Some(5.0),
        ..choose("approved", "say: finish: end | planned")
    };
    c.answer_question(&id, q.id, &yes).await.unwrap();
    until(c, &planning, seen.last().unwrap().seq, |a| {
        matches!(a.kind, ActivityKind::YourTurn { .. })
    })
    .await;

    // The first is merged at once, so the second starts, and waits for you.
    let working =
        |l: &TaskListView| l.entries[1].pull_requests.len() == 1 && l.entries[1].status == EntryStatus::Working;
    let l = listed(c, "the second task", |l| l.entries.len() == 2 && working(l)).await;
    assert_eq!(statuses(&l), [(1, EntryStatus::Done), (2, EntryStatus::Working)]);
    assert_eq!((l.plans.len(), l.plans[0].limit_usd), (1, Some(5.0)));
    let first = c.task(&l.entries[0].tasks[0].to_string()).await.unwrap();
    assert_eq!(first.target.stage.as_deref(), Some("implement"));
    assert_eq!(first.limit_usd, Some(5.0));
    assert_eq!(first.labels["task-list"], "stub:acme/app#1");
    assert!(first.prompt.starts_with("Sound\n\n"), "{}", first.prompt);
    assert!(first.prompt.ends_with("The whole plan.\n"), "{}", first.prompt);

    // Merged while ofrd was down. It had delivered before its turn was over,
    // and stopping a turn asks whether to try it again.
    let second = c.task(&l.entries[1].tasks[0].to_string()).await.unwrap();
    until(c, &second, 0, |a| matches!(a.kind, ActivityKind::YourTurn { .. })).await;
    let dir = ofrd.stop().await;
    pull(602, merged("bbb"));
    let ofrd = Ofrd::start_tuned(dir, &[], STUB_LOGIN, quick_lists).await;
    let c = &ofrd.client;
    let l = listed(c, "the merge", |l| l.entries[1].status == EntryStatus::Done).await;
    assert_eq!(l.entries.iter().map(|e| e.tasks.len()).collect::<Vec<_>>(), [1, 1]);
    let second = c.task(&l.entries[1].tasks[0].to_string()).await.unwrap();
    let (second, activity) = finish(c, &second).await;
    assert_eq!(second.state, RunState::Succeeded);
    assert!(kinds(&activity).contains(&"conversation_ended".to_string()));
    ofrd.stop().await;
}

/// A person adds, orders, stops and retries tasks; an agent only suggests
/// them. One that failed holds up only what waits for it.
#[tokio::test(flavor = "multi_thread")]
async fn a_person_keeps_the_task_list() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, quick_lists).await;
    let c = &ofrd.client;
    let f = planner().await;
    let factory = c.add_factory(&f.path().to_string_lossy()).await.unwrap().name;
    let paused = |p| ChangeList { paused: Some(p) };
    let entry = |title: &str, text: &str, waits_for: Vec<u32>| AddEntry {
        title: title.into(),
        text: text.into(),
        factory: factory.clone(),
        waits_for,
        by: Some("dana".into()),
        ..Default::default()
    };
    let to = |status| ChangeEntry {
        status: Some(status),
        ..Default::default()
    };
    let status = |r: Result<TaskListView, ofr_client::Error>| match r {
        Err(ofr_client::Error::Api { status, .. }) => status.as_u16(),
        x => panic!("{x:?}"),
    };
    c.change_list(APP, &paused(true)).await.unwrap();
    // The foreman suggests one, twice, and asks for nothing else.
    let talk = "suggest: Fix the tuner | It is flat.;suggest: fix the tuner | Again.;tasks;say: suggested";
    c.add_entry(APP, &entry("Talk", &talk.replace(';', "\n"), vec![]))
        .await
        .unwrap();
    c.add_entry(APP, &entry("After it", "say: hi", vec![1])).await.unwrap();
    let l = c.add_entry(APP, &entry("First", "say: hi", vec![])).await.unwrap();
    assert_eq!(l.entries[0].reason.as_deref(), Some("the list is paused"));
    assert_eq!(l.entries[0].added_by.as_deref(), Some("dana"));
    assert_eq!(status(c.add_entry(APP, &entry("x", "", vec![9])).await), 404);
    assert_eq!(status(c.add_entry(APP, &entry(" ", "", vec![])).await), 400);
    let circle = ChangeEntry {
        waits_for: Some(vec![2]),
        ..Default::default()
    };
    assert_eq!(status(c.change_entry(APP, 1, &circle).await), 400);
    let front = ChangeEntry {
        before: Some(Some(1)),
        ..Default::default()
    };
    let l = c.change_entry(APP, 3, &front).await.unwrap();
    assert_eq!(l.entries.iter().map(|e| e.number).collect::<Vec<_>>(), [3, 1, 2]);
    c.change_entry(APP, 3, &to(EntryStatus::Dropped)).await.unwrap();

    // It goes on: the talk starts, and the one after it waits.
    c.change_list(APP, &paused(false)).await.unwrap();
    let l = listed(c, "the suggestion", |l| l.entries.len() == 4).await;
    let of = |l: &TaskListView, n: u32| l.entries.iter().find(|e| e.number == n).unwrap().clone();
    assert_eq!(of(&l, 4).status, EntryStatus::Suggested);
    assert_eq!(of(&l, 2).reason.as_deref(), Some("waits for #1"));
    let task = c.task(&of(&l, 1).tasks[0].to_string()).await.unwrap();
    let seen = until(c, &task, 0, is_question).await;
    assert_eq!(tool_errors(&seen), ["it is on the list already, as #4"]);
    let text = messages(&seen).join("\n");
    assert!(text.contains("#1 [working] Talk (this task)"), "{text}");
    assert!(text.contains("#4 [suggested] Fix the tuner"), "{text}");
    assert_eq!(status(c.change_entry(APP, 1, &to(EntryStatus::Done)).await), 409);

    // Stopped by a person: stuck, and another task that waits for nothing starts.
    c.cancel(&task.id.to_string()).await.unwrap();
    let l = listed(c, "the stop", |l| of(l, 1).status == EntryStatus::Stuck).await;
    assert_eq!(of(&l, 1).reason.as_deref(), Some("its task was stopped"));
    assert_eq!(of(&l, 2).status, EntryStatus::Todo);
    c.change_entry(APP, 4, &to(EntryStatus::Todo)).await.unwrap();
    let l = listed(c, "the start", |l| of(l, 4).status == EntryStatus::Working).await;
    let fourth = c.task(&of(&l, 4).tasks[0].to_string()).await.unwrap();
    until(c, &fourth, 0, is_question).await;

    // Tried again, in a task that hears of the first try. Done, so the next starts.
    c.change_entry(APP, 1, &to(EntryStatus::Todo)).await.unwrap();
    let l = listed(c, "the retry", |l| of(l, 1).tasks.len() == 2).await;
    let again = c.task(&of(&l, 1).tasks[1].to_string()).await.unwrap();
    let hears = format!("An earlier try, task {}, ended CANCELLED.", task.id.short());
    assert!(again.prompt.contains(&hears), "{}", again.prompt);
    until(c, &again, 0, is_question).await;
    c.cancel(&again.id.to_string()).await.unwrap();
    listed(c, "the second stop", |l| of(l, 1).status == EntryStatus::Stuck).await;
    c.change_entry(APP, 1, &to(EntryStatus::Done)).await.unwrap();
    let l = listed(c, "what waited", |l| of(l, 2).status == EntryStatus::Working).await;
    let all = c.lists().await.unwrap();
    assert_eq!((all.len(), all[0].working, all[0].done), (1, 2, 1));
    for n in [2, 4] {
        c.cancel(&of(&l, n).tasks[0].to_string()).await.unwrap();
    }
    listed(c, "the end", |l| {
        [2, 4].iter().all(|n| of(l, *n).status == EntryStatus::Stuck)
    })
    .await;
    ofrd.stop().await;
}

/// A task of the list that turns out to be several takes its parts' place,
/// and the parts share the limit of their plan.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_of_the_list_is_split() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start_tuned(DataDir::new(), &[], STUB_LOGIN, quick_lists).await;
    let c = &ofrd.client;
    let f = planner().await;
    let factory = c.add_factory(&f.path().to_string_lossy()).await.unwrap().name;
    let url = pull(611, PullRequestState::Open);
    let big = format!(
        "finish: plan | | propose: The plan. | One | cost: 2~{} | | Two | say: hi | ;gate: approval",
        delivers(&url)
    );
    let entry = AddEntry {
        title: "Big".into(),
        text: big,
        factory,
        ..Default::default()
    };
    c.add_entry(APP, &entry).await.unwrap();
    let after = AddEntry {
        title: "After".into(),
        text: "say: hi".into(),
        waits_for: vec![1],
        ..entry
    };
    c.add_entry(APP, &after).await.unwrap();
    let l = listed(c, "the start", |l| l.entries[0].status == EntryStatus::Working).await;
    let whole = c.task(&l.entries[0].tasks[0].to_string()).await.unwrap();
    until(c, &whole, 0, is_question).await;
    let open = c.task(&whole.id.to_string()).await.unwrap().questions;
    let yes = choose("approved", "say: finish: end | planned");
    c.answer_question(&whole.id.to_string(), open[0].id, &yes)
        .await
        .unwrap();

    // Its own task is over without a person ending it, and the first part starts.
    let opened = |l: &TaskListView| l.entries.len() == 4 && !l.entries[1].pull_requests.is_empty();
    let l = listed(c, "the first part", opened).await;
    let order: Vec<_> = l.entries.iter().map(|e| (e.number, e.title.as_str())).collect();
    assert_eq!(order, [(1, "Big"), (3, "One"), (4, "Two"), (2, "After")]);
    assert_eq!(l.entries[0].status, EntryStatus::Done);
    assert_eq!(l.entries[0].reason.as_deref(), Some("split into #3 and #4"));
    assert_eq!(l.entries[3].reason.as_deref(), Some("waits for #3 and #4"));
    let whole = c.task(&whole.id.to_string()).await.unwrap();
    assert_eq!(whole.state, RunState::Succeeded);

    // What the plan may spend is spent, until a person allows more.
    let l = listed(c, "the second part", |l| l.entries[2].status == EntryStatus::Working).await;
    let two = l.entries[2].tasks[0].to_string();
    c.cancel(&two).await.unwrap();
    listed(c, "the stop", |l| l.entries[2].status == EntryStatus::Stuck).await;
    let limit = |usd| ChangePlan { limit_usd: Some(usd) };
    c.change_plan(APP, l.plans[0].id, &limit(Some(1.0))).await.unwrap();
    let again = ChangeEntry {
        status: Some(EntryStatus::Todo),
        ..Default::default()
    };
    let l = c.change_entry(APP, 4, &again).await.unwrap();
    assert_eq!(
        l.entries[2].reason.as_deref(),
        Some("its plan has spent $2.00, and its limit is $1.00")
    );
    c.change_plan(APP, l.plans[0].id, &limit(None)).await.unwrap();
    let l = listed(c, "the retry", |l| l.entries[2].status == EntryStatus::Working).await;

    // Merged while its task waits for a person: nobody has to end it.
    pull(611, merged("ccc"));
    listed(c, "the merge", |l| l.entries[1].status == EntryStatus::Done).await;
    let one = c.task(&l.entries[1].tasks[0].to_string()).await.unwrap();
    let (one, _) = finish(c, &one).await;
    assert_eq!(one.state, RunState::Succeeded);
    let l = c
        .change_entry(
            APP,
            2,
            &ChangeEntry {
                status: Some(EntryStatus::Dropped),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    c.cancel(&l.entries[2].tasks[1].to_string()).await.unwrap();
    listed(c, "the end", |l| l.entries[2].status == EntryStatus::Stuck).await;
    ofrd.stop().await;
}
