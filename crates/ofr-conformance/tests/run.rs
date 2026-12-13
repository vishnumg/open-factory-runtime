//! Execution conformance cases for the first slice of phase 2.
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
use ofr_core::{Adapters, Harness, Runtime, RuntimeConfig};
use ofr_types::{Activity, ActivityKind, RunState, SubmitTask, Target, TaskView};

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
        },
        RuntimeConfig {
            default_image: image(),
            ..Default::default()
        },
    )
    .await
    .unwrap()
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

fn notices(activity: &[Activity]) -> Vec<String> {
    activity
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::Notice { message } => Some(message.clone()),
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
/// the run's secrets. workerDefaults' map is replaced by the worker's;
/// factory-wide servers always apply (ofr's choice, from Warp).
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
    assert_eq!(names, ["everywhere", "ofr", "own"]);
    assert_eq!(servers["own"]["type"], "sse");
    assert_eq!(servers["ofr"]["type"], "http");
    ofrd.stop().await;
}

/// §5.1 networkPolicy is enforced from phase 4, so until then a run that has
/// one fails closed. Repositories are prepared from phase 3; until then the
/// run says so and starts in an empty workspace.
#[tokio::test(flavor = "multi_thread")]
async fn what_this_phase_lacks_fails_closed_or_is_said() {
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

    let f = factory(&[
        (
            "factory.yaml",
            "schemaVersion: \"0.1\"\nname: repos\nrepositories:\n  - owner: acme\n    name: app\n\
             workerDefaults:\n  model: stub-model\n  runner: box\n"
                .into(),
        ),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/helper/worker.md", worker("description: helps", "Helper.")),
    ]);
    let task = submit(&ofrd.client, f.path(), Some("helper"), "say: hi").await;
    let (task, activity) = finish(&ofrd.client, &task).await;
    assert_eq!(task.state, RunState::Succeeded);
    assert!(notices(&activity).iter().any(|n| n.contains("acme/app")));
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

/// Targets this slice cannot run yet are refused at submit, not queued.
#[tokio::test(flavor = "multi_thread")]
async fn blueprint_targets_are_refused_for_now() {
    if !docker_available().await {
        return;
    }
    let ofrd = Ofrd::start(&[]).await;
    let f = factory(&[
        (
            "factory.yaml",
            manifest(
                "blueprint:\n  worker: foreman\n  start:\n    to: only\n  stages:\n    only:\n      worker: helper\n      prompt: Do it.\n      to: end\n",
            ),
        ),
        ("runners/box.yaml", runner("")),
        ("workers/foreman/worker.md", worker("workerRole: foreman", "Foreman.")),
        ("workers/helper/worker.md", worker("description: helps", "Helper.")),
    ]);
    let name = ofrd.client.add_factory(&f.path().to_string_lossy()).await.unwrap().name;
    let err = ofrd
        .client
        .submit(
            &name,
            &SubmitTask {
                target: Target::default(),
                prompt: "go".into(),
            },
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("drives the blueprint"), "{err}");
    let err = ofrd
        .client
        .submit(
            &name,
            &SubmitTask {
                target: Target {
                    worker: None,
                    stage: Some("only".into()),
                },
                prompt: "go".into(),
            },
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("stage `only`"), "{err}");
    // A worker target still runs; with a blueprint it has no spawn_worker tool.
    let task = submit(&ofrd.client, f.path(), Some("helper"), "spawn: helper: say: x").await;
    let (task, _) = finish(&ofrd.client, &task).await;
    assert!(task.runs[0].result.as_deref().unwrap().contains("is not listed"));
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
