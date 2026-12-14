//! Execution conformance cases: worker runs, spawn_worker, blueprints with
//! stages, edges, gates and nested scopes, and repository checkout.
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
use ofr_client::{ActivityQuery, Client};
use ofr_core::{Adapters, Forge, Harness, Mount, Runtime, RuntimeConfig};
use ofr_types::{Activity, ActivityKind, Answer, RunState, SubmitTask, Target, TaskView};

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

struct Ofrd {
    client: Client,
    _dir: tempfile::TempDir,
    stop: tokio::sync::oneshot::Sender<()>,
    server: tokio::task::JoinHandle<Result<(), String>>,
    data: PathBuf,
}

impl Ofrd {
    async fn start(secrets: &[(&str, &str)]) -> Self {
        Self::start_with_login(secrets, STUB_LOGIN).await
    }

    /// `login` stands in for the Claude credentials in ofrd's environment.
    async fn start_with_login(secrets: &[(&str, &str)], login: &[(&str, &str)]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let runtime = runtime(&data, secrets, login).await;
        let socket = dir.path().join("ofrd.sock");
        let listener = ofrd::bind_socket(&socket).await.unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            ofrd::serve(runtime, listener, async move {
                let _ = stopped.await;
            })
            .await
            .map_err(|e| format!("{e:#}"))
        });
        Self {
            client: Client::new(&socket),
            _dir: dir,
            stop,
            server,
            data,
        }
    }

    /// Stop ofrd; the returned directory keeps its data until dropped.
    async fn stop(self) -> tempfile::TempDir {
        let _ = self.stop.send(());
        // Stopping ends open activity streams too, so the server must finish.
        let done = tokio::time::timeout(Duration::from_secs(10), self.server).await;
        assert!(done.is_ok(), "ofrd did not stop within 10s");
        self._dir
    }
}

/// A Claude login for `auth.source: environment`, the same on every machine.
const STUB_LOGIN: &[(&str, &str)] = &[("CLAUDE_CODE_OAUTH_TOKEN", "stub-login")];

async fn runtime(data: &Path, secrets: &[(&str, &str)], login: &[(&str, &str)]) -> Runtime {
    let store = ofr_store_sqlite::SqliteStore::open(&data.join("ofr.db"), &data.join("blobs")).unwrap();
    let runner = ofr_runner_docker::DockerRunner::connect(&data.to_string_lossy()).unwrap();
    let stub = PathBuf::from(env!("CARGO_BIN_EXE_stub-claude"));
    let claude = ofr_harness_claude_cli::ClaudeCli::find(Some(&stub))
        .unwrap()
        .with_ambient_auth(login);
    let secrets: HashMap<String, String> = secrets.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
    Runtime::start(
        Adapters {
            store: Arc::new(store),
            secrets: Arc::new(ofr_secrets_env::EnvSecrets::from_map(secrets)),
            runner: Arc::new(runner),
            harnesses: HashMap::from([(
                ofr_harness_claude_cli::HARNESS_TYPE.to_string(),
                Arc::new(claude) as Arc<dyn Harness>,
            )]),
            forges: HashMap::from([("stub".to_string(), Arc::new(StubForge) as Arc<dyn Forge>)]),
        },
        RuntimeConfig {
            default_image: image(),
            ..Default::default()
        },
    )
    .await
    .unwrap()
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

impl Forge for StubForge {
    fn clone_url(&self, owner: &str, name: &str) -> String {
        format!("file:///forge/{owner}/{name}.git")
    }
    fn clone_env(&self) -> Vec<(String, String)> {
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
                repos: vec![],
            },
        )
        .await
        .unwrap()
}

/// All activity of a task, until its root run ends.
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

fn messages(activity: &[Activity]) -> Vec<String> {
    activity
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::Message { text } => Some(text.clone()),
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

/// §5.1 networkPolicy is enforced from phase 4, so until then a run that has
/// one fails closed.
#[tokio::test(flavor = "multi_thread")]
async fn what_this_phase_lacks_fails_closed() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("networkPolicy: {}\n", "description: helps");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Error);
    assert!(task.runs[0].reason.as_deref().unwrap().contains("networkPolicy"));
    assert!(!kinds(&activity).contains(&"sandbox_ready".to_string()));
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
    // One factory.yaml does not declare is refused before the task starts.
    let refused = ofrd
        .client
        .submit(&f2.name, &launch(vec!["acme/other".parse().unwrap()]))
        .await;
    assert!(format!("{:?}", refused.unwrap_err()).contains("not declared in factory.yaml"));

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

/// Stopping ofrd while a client follows a run fails the run (it was not
/// cancelled by anyone), ends the stream, and removes the sandbox.
#[tokio::test(flavor = "multi_thread")]
async fn stopping_ofrd_fails_running_runs() {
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
    let mut last = None;
    while let Some(a) = stream.next().await {
        if let Ok(a) = a {
            last = Some(a.kind);
        }
    }
    assert!(
        matches!(
            &last,
            Some(ActivityKind::RunState {
                state: RunState::Failed,
                ..
            })
        ),
        "the stream should end on the failed run, got {last:?}"
    );
    let store = ofr_store_sqlite::SqliteStore::open(&data.join("ofr.db"), &data.join("blobs")).unwrap();
    let stored = ofr_core::Store::task(&store, task.id).unwrap().unwrap();
    assert_eq!(stored.state, RunState::Failed);
    assert_eq!(
        stored.runs[0].reason.as_deref(),
        Some("ofrd stopped while the run was in progress")
    );
    let label = format!("label=ofr.run={}", stored.runs[0].id);
    assert!(containers_gone(&label).await, "the sandbox was not removed");
}

/// With `auth.source: environment` (the default), ofrd's Claude credentials
/// reach the agent; with none, the run says so before claude starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_without_a_claude_login_says_so() {
    if !docker_available().await {
        return;
    }
    let notice = |activity: &[Activity]| {
        activity.iter().any(
            |a| matches!(&a.kind, ActivityKind::Notice { message } if message.starts_with("no Claude credentials")),
        )
    };
    let ofrd = Ofrd::start(&[]).await;
    let f = basic("", "description: helps");
    let task = submit(&ofrd.client, f.path(), Some("helper"), "env: CLAUDE_CODE_OAUTH_TOKEN").await;
    let (_, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(
        messages(&activity),
        ["CLAUDE_CODE_OAUTH_TOKEN=stub-login"],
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
                repos: vec![],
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
    assert_eq!(task.questions.len(), 2);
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
                repos: vec![],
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

/// Runs an earlier ofrd left in progress are FAILED when ofrd starts again,
/// and its containers removed (restart recovery proper is phase 3).
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_fails_interrupted_runs() {
    if !docker_available().await {
        return;
    }
    use ofr_core::Store;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    // What a crashed ofrd leaves: a run in progress and its container.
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

    let rt = runtime(&data, &[], STUB_LOGIN).await;
    let t = rt.task(&task.id.to_string()).unwrap();
    assert_eq!(t.state, RunState::Failed);
    assert_eq!(t.runs[0].state, RunState::Failed);
    assert!(
        t.runs[0].reason.as_deref().unwrap().contains("ofrd restarted"),
        "{:?}",
        t.runs[0]
    );
    assert!(
        containers_gone(&format!("label={label}")).await,
        "the old container was not removed"
    );
    rt.shutdown().await;
}
