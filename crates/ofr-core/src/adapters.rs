//! The adapter slots this part of ofr uses: harness, runner, store, secrets,
//! code forge and integration.
//!
//! Core knows only these traits. Adapter crates implement them, and ofrd picks
//! one per slot from its config. No backend is privileged.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::Stream;
use ofr_ofs::model::{InstanceShape, RunnerFile};
use ofr_ofs::{ResolvedHarness, RunSpec};
use ofr_types::{
    Activity, ActivityKind, BenchmarkRunId, DeliverableView, DeliveryView, FactorySettings, FactoryView, QuestionView,
    RepoRequest, RunId, RunState, RunView, ScoreView, SecretSource, SendMessage, TaskId, TaskView,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::io::AsyncWrite;

/// A schedule's identity: factory, automation and the schedule's `name`
/// (empty for the one unnamed schedule an automation may have, §5.4).
pub type ScheduleKey = (String, String, String);

/// When a schedule fires next, and the start it missed that waits for a person.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleState {
    pub cron: String,
    pub next: jiff::Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missed: Option<ofr_types::MissedStart>,
}

/// Rows for factories, tasks and runs, and the activity history beside them.
///
/// A run's state is its row; activity is the append-only history. ofrd is the
/// only writer.
pub trait Store: Send + Sync {
    fn put_factory(&self, factory: &FactoryView) -> anyhow::Result<()>;
    fn factories(&self) -> anyhow::Result<Vec<FactoryView>>;
    /// Forget a factory. Its tasks' rows stay.
    fn delete_factory(&self, name: &str) -> anyhow::Result<()>;
    /// Insert or update a task row. `runs` is ignored: runs are rows of their own.
    fn put_task(&self, task: &TaskView) -> anyhow::Result<()>;
    /// Add something a task handed over.
    fn put_deliverable(&self, task: TaskId, deliverable: &DeliverableView) -> anyhow::Result<()>;
    /// Change what a task may spend, which [`Store::put_task`] only sets for a new one.
    fn set_task_limit(&self, id: TaskId, limit_usd: Option<f64>) -> anyhow::Result<()>;
    /// What the factory's runs have cost that ended since then or still run.
    fn spent(&self, factory: &str, since: jiff::Timestamp) -> anyhow::Result<f64>;
    fn put_factory_settings(&self, factory: &str, settings: &FactorySettings) -> anyhow::Result<()>;
    /// A factory's settings, or the defaults. They stay when it is removed.
    fn factory_settings(&self, factory: &str) -> anyhow::Result<FactorySettings>;
    /// Save when a schedule is due next and what it missed.
    fn put_schedule(&self, key: &ScheduleKey, state: &ScheduleState) -> anyhow::Result<()>;
    fn schedules(&self) -> anyhow::Result<Vec<(ScheduleKey, ScheduleState)>>;
    fn delete_schedule(&self, key: &ScheduleKey) -> anyhow::Result<()>;
    /// Remember whether a person paused an automation. It stays when the
    /// factory is removed, so adding it again starts nothing by surprise.
    fn set_paused(&self, factory: &str, automation: &str, paused: bool) -> anyhow::Result<()>;
    /// The paused automations, by factory and name.
    fn paused(&self) -> anyhow::Result<Vec<(String, String)>>;
    /// Insert or update a run row.
    fn put_run(&self, run: &RunView) -> anyhow::Result<()>;
    /// A task with its runs.
    fn task(&self, id: TaskId) -> anyhow::Result<Option<TaskView>>;
    /// Insert or update a question put to a person.
    fn put_question(&self, question: &QuestionView) -> anyhow::Result<()>;
    /// Task ids whose hex form (no hyphens) starts with `prefix`.
    fn task_ids_with_prefix(&self, prefix: &str) -> anyhow::Result<Vec<TaskId>>;
    /// Tasks that match `filter`, newest first.
    fn tasks(&self, filter: &TaskFilter) -> anyhow::Result<Vec<TaskView>>;
    /// Remember that `task` answers the submission `key` to `factory`, before
    /// the task's own row is written. `request` is what was asked for.
    fn put_submission(&self, factory: &str, key: &str, task: TaskId, request: &str) -> anyhow::Result<()>;
    /// The task that answers a submission, if it has a row, and what was asked for.
    fn submission(&self, factory: &str, key: &str) -> anyhow::Result<Option<(TaskId, String)>>;
    /// Record an activity item, giving it the next sequence number.
    fn append_activity(&self, activity: &mut Activity) -> anyhow::Result<()>;
    /// Recorded activity after `after`, oldest first.
    fn activity(&self, filter: &ActivityFilter, after: u64, limit: usize) -> anyhow::Result<Vec<Activity>>;
    /// Record a delivery to the ingress, keeping only the most recent ones per
    /// factory and source.
    fn put_delivery(&self, delivery: &DeliveryView) -> anyhow::Result<()>;
    /// The id of an accepted delivery with this key, if one is still kept.
    fn accepted_delivery(&self, factory: &str, source: &str, key: &str) -> anyhow::Result<Option<String>>;
    /// A factory's recent deliveries, newest first.
    fn deliveries(&self, factory: &str, limit: usize) -> anyhow::Result<Vec<DeliveryView>>;
    /// Tasks not in a final state, oldest first.
    fn unfinished_tasks(&self) -> anyhow::Result<Vec<TaskId>>;
    /// What ofrd needs to pick a task up again after a restart.
    fn put_recovery(&self, task: TaskId, recovery: &Value) -> anyhow::Result<()>;
    fn recovery(&self, task: TaskId) -> anyhow::Result<Option<Value>>;
    /// Append one step of a task's journal: what its runs did, in order, so a
    /// restarted ofrd can replay the task to where it was waiting.
    fn put_step(&self, task: TaskId, run: RunId, step: &Value) -> anyhow::Result<()>;
    /// A task's journal, oldest first.
    fn steps(&self, task: TaskId) -> anyhow::Result<Vec<(RunId, Value)>>;
    /// Keep a message waiting for a task's foreman, after those already kept.
    fn queue_message(&self, task: TaskId, message: &SendMessage) -> anyhow::Result<()>;
    /// The messages waiting for a task's foreman, oldest first.
    fn queued_messages(&self, task: TaskId) -> anyhow::Result<Vec<SendMessage>>;
    /// Forget a task's waiting messages: the foreman has them, or the task ended.
    fn clear_messages(&self, task: TaskId) -> anyhow::Result<()>;
    /// Save the answer the waiting messages make up, and forget them.
    fn answer_with_messages(&self, question: &QuestionView) -> anyhow::Result<()>;
    /// Remember a pull request a task follows. Following it twice is once.
    fn follow_pull_request(&self, task: TaskId, url: &str) -> anyhow::Result<()>;
    /// Every pull request followed, with the task that follows it.
    fn followed_pull_requests(&self) -> anyhow::Result<Vec<(TaskId, String)>>;
    /// Forget a follow and keep `message` for the task's foreman, in one
    /// write. Returns `false`, keeping nothing, when it was not followed.
    fn deliver_pull_request(&self, task: TaskId, url: &str, message: &SendMessage) -> anyhow::Result<bool>;
    /// Forget everything a task follows.
    fn unfollow_pull_requests(&self, task: TaskId) -> anyhow::Result<()>;
    /// Where run blobs, such as raw harness output, are kept.
    fn blob_dir(&self) -> PathBuf;
    /// Insert a score, or replace the one with the same task, scorer and unit.
    fn put_score(&self, score: &ScoreView) -> anyhow::Result<()>;
    /// Scores that match `filter`, newest first.
    fn scores(&self, filter: &ScoreFilter) -> anyhow::Result<Vec<ScoreView>>;
    /// What the test runs of an improvement round and their judges cost.
    fn spent_on_round(&self, round: TaskId) -> anyhow::Result<f64>;
    /// Insert or replace an improvement round, kept as `body`. `comparing` is
    /// whether a comparison of it goes on.
    fn put_round(&self, task: TaskId, factory: &str, comparing: bool, body: &Value) -> anyhow::Result<()>;
    fn round(&self, task: TaskId) -> anyhow::Result<Option<Value>>;
    /// Improvement rounds, newest first; `comparing` only those that compare.
    fn rounds(&self, factory: Option<&str>, comparing: bool) -> anyhow::Result<Vec<Value>>;
    /// Insert or replace a project's task list, kept as `body`.
    fn put_list(&self, project: &str, body: &Value) -> anyhow::Result<()>;
    fn list(&self, project: &str) -> anyhow::Result<Option<Value>>;
    /// Every task list, by project.
    fn lists(&self) -> anyhow::Result<Vec<(String, Value)>>;
    /// Insert or replace a benchmark run, kept as `body`.
    fn put_benchmark(&self, id: BenchmarkRunId, factory: &str, finished: bool, body: &Value) -> anyhow::Result<()>;
    fn benchmark(&self, id: BenchmarkRunId) -> anyhow::Result<Option<Value>>;
    /// Benchmark runs, newest first; `unfinished` only those not finished.
    fn benchmarks(&self, factory: Option<&str>, unfinished: bool, limit: usize) -> anyhow::Result<Vec<Value>>;
    /// Benchmark run ids whose hex form starts with `prefix`.
    fn benchmark_ids_with_prefix(&self, prefix: &str) -> anyhow::Result<Vec<BenchmarkRunId>>;
}

/// Which scores to list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScoreFilter {
    pub factory: Option<String>,
    pub task: Option<TaskId>,
    pub scorer: Option<String>,
    pub status: Option<ofr_types::ScoreStatus>,
    /// Only finished scores that did not pass.
    pub failing: bool,
    pub limit: usize,
}

impl Default for ScoreFilter {
    fn default() -> Self {
        Self {
            factory: None,
            task: None,
            scorer: None,
            status: None,
            failing: false,
            limit: 50,
        }
    }
}

/// Which tasks to list. Empty `states` means every state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskFilter {
    pub factory: Option<String>,
    pub states: Vec<RunState>,
    /// Only tasks created before this one, for paging.
    pub before: Option<TaskId>,
    pub limit: usize,
    /// Only tasks with every one of these labels; without a value, any value.
    pub labels: Vec<(String, Option<String>)>,
    /// Only tasks that work on this repository, in any letter case. Without a
    /// `code_forge`, on any forge.
    pub repo: Option<RepoRequest>,
    /// The tries of factories that are not added, in place of tasks.
    pub tries: bool,
}

impl Default for TaskFilter {
    fn default() -> Self {
        Self {
            factory: None,
            states: vec![],
            before: None,
            limit: 50,
            labels: vec![],
            repo: None,
            tries: false,
        }
    }
}

/// Which activity to read or stream.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActivityFilter {
    pub factory: Option<String>,
    pub task: Option<TaskId>,
    /// Only these kinds, by the name in `kind`. Empty means every kind.
    pub kinds: Vec<String>,
}

impl ActivityFilter {
    pub fn matches(&self, a: &Activity) -> bool {
        self.factory.as_ref().is_none_or(|f| *f == a.factory)
            && self.task.is_none_or(|t| t == a.task)
            && (self.kinds.is_empty() || self.kinds.contains(&a.kind.name()))
    }
}

/// The factory name under which a [`Secrets`] store holds ofrd's own
/// secrets, the ones no factory owns, such as the Slack app's credentials
/// (one app serves every factory, ofr's choice). The empty name: a store that
/// keeps a folder per factory reads these from its root.
pub const OFRD_SECRETS: &str = "";

/// Secret values by name, read for one factory's runs. Factory files hold
/// names only (§5.1). An adapter only reads: its values are set and kept in the
/// store it reads, such as ofrd's environment or a secret manager. Values set
/// through ofr's API come before an adapter's, and core keeps those itself.
/// The factory is passed so a store can keep factories' values apart (ofr's choice: factories are isolated).
#[async_trait]
pub trait Secrets: Send + Sync {
    /// The value of `name` for runs of `factory`: `None` when the store has
    /// none, an error when the store could not be read.
    async fn get(&self, factory: &str, name: &str) -> anyhow::Result<Option<String>>;
    /// Where that value comes from, when there is one.
    async fn source(&self, factory: &str, name: &str) -> anyhow::Result<Option<SecretSource>>;
}

/// A code forge (`codeForges`, §5.1): where a run's repositories are cloned from.
///
/// ofr only prepares the repositories a run spec lists (§5.1): it clones each
/// one's default branch into the workspace. Branches, pushes and pull requests
/// are the agents' business. A forge can also be asked whether a pull request
/// has merged, for the tasks that follow one (ofr's choice).
#[async_trait]
pub trait Forge: Send + Sync {
    /// The URL `git clone` uses for `owner/name`.
    fn clone_url(&self, owner: &str, name: &str) -> String;
    /// The secret that holds this forge's clone token, if it uses one. Core
    /// reads it from the run's factory, like any other secret.
    fn token_secret(&self) -> Option<&str> {
        None
    }
    /// Environment for that one `git clone`, with the token when there is
    /// one, such as credentials as `GIT_CONFIG_*` variables. It is not left in
    /// the checkout or given to the agent.
    fn clone_env(&self, token: Option<&str>) -> Vec<(String, String)> {
        let _ = token;
        vec![]
    }
    /// Values in `clone_env` that must never be shown, for redaction.
    fn secret_values(&self, token: Option<&str>) -> Vec<String> {
        let _ = token;
        vec![]
    }
    /// Host paths the sandbox needs to clone from this forge.
    fn mounts(&self) -> Vec<Mount> {
        vec![]
    }
    /// The one URL this forge gives the pull request `url` points at, or
    /// `None` when it is not a pull request here.
    fn pull_request(&self, url: &str) -> Option<String> {
        let _ = url;
        None
    }
    /// The state of a pull request, by a URL from `pull_request`. `None` when
    /// nothing changed since the check that gave `tag`.
    async fn check_pull_request(
        &self,
        url: &str,
        token: Option<&str>,
        tag: Option<&str>,
    ) -> anyhow::Result<Option<PullRequestCheck>> {
        let _ = (url, token, tag);
        anyhow::bail!("this code forge cannot be asked about pull requests")
    }
    /// The hosts a clone from this forge connects to. A run with a network
    /// policy may always reach them for its repositories (platform egress).
    fn hosts(&self) -> Vec<String> {
        vec![]
    }
}

/// What a forge says about a pull request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullRequestCheck {
    pub state: PullRequestState,
    /// Passed to the next check, so an unchanged pull request costs little,
    /// such as an HTTP `ETag`.
    pub tag: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PullRequestState {
    Open,
    /// Closed without merging. It can still be opened again.
    Closed,
    /// Merged into `branch` as `commit`.
    Merged {
        branch: String,
        commit: String,
    },
}

/// A host path mounted into a sandbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mount {
    pub host: PathBuf,
    pub container: String,
    pub read_only: bool,
}

/// What a run asks of its runner.
#[derive(Debug, Clone)]
pub struct SandboxRequest {
    pub task: TaskId,
    pub run: RunId,
    /// The runner's name, `runners/<name>.yaml`.
    pub runner: String,
    pub spec: RunnerFile,
    /// The compute shape: the runner's `instanceShape`, or ofrd's default.
    pub shape: InstanceShape,
    /// Environment for every process in the sandbox: the run's secrets.
    pub env: Vec<(String, String)>,
    pub mounts: Vec<Mount>,
    pub network: SandboxNetwork,
    /// The value of the runner's `platform.linux.registryCredentialSecretName`
    /// (§5.5), for pulling its image: a Docker config JSON
    /// (`{"auths": {"<registry>": {...}}}`, ofr's choice). It never enters the sandbox.
    pub registry_credentials: Option<String>,
}

/// A sandbox's network.
#[derive(Debug, Clone, Default)]
pub struct SandboxNetwork {
    /// The run's network policy (§5.1). With one, the runner must let the
    /// sandbox reach only what it allows, and report what it refuses through
    /// [`Egress::check`](crate::Egress::check). Without one, the sandbox has
    /// its normal network.
    pub egress: Option<crate::Egress>,
    /// Services on the host the sandbox must reach through the gateway's host
    /// name (such as `host.docker.internal`), at the same port, whatever the
    /// policy: ofr's control server.
    pub host_services: Vec<std::net::SocketAddr>,
}

/// Where sandboxes reach the host, for the control server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostGateway {
    /// The name processes in a sandbox use, such as `host.docker.internal`.
    pub hostname: String,
    /// The host address to listen on so that name reaches it.
    pub bind: std::net::IpAddr,
}

/// Provides sandboxes (§5.5). It enforces the runner's platform and the run's
/// network policy (§5.1).
#[async_trait]
pub trait Runner: Send + Sync {
    /// The adapter's name, such as `docker`.
    fn name(&self) -> &str;
    /// Where sandboxes reach the host.
    async fn host_gateway(&self) -> anyhow::Result<HostGateway>;
    /// Create and start a sandbox. `notice` reports slow steps, such as an image pull.
    async fn create(
        &self,
        request: SandboxRequest,
        notice: &(dyn Fn(String) + Send + Sync),
    ) -> Result<Arc<dyn Sandbox>, String>;
    /// A sandbox this runner created earlier, by its id, started again if it
    /// stopped, as after the host restarted. Used to resume a task after ofrd
    /// restarts. `network` is the one the sandbox was created with.
    async fn attach(&self, id: &str, network: SandboxNetwork) -> Result<Arc<dyn Sandbox>, String>;
    /// Whether a sandbox this runner created still exists, stopped or not.
    async fn exists(&self, id: &str) -> anyhow::Result<bool>;
    /// Remove a sandbox by its id, if it still exists.
    async fn remove(&self, id: &str) -> anyhow::Result<()>;
    /// Stop a sandbox but keep it, to [`Runner::attach`] later: an idle
    /// conversation's sandbox sleeps. Runners that cannot stop one keep it running.
    async fn stop(&self, _id: &str) -> anyhow::Result<()> {
        Ok(())
    }
    /// Remove sandboxes an earlier ofrd left behind, except those in `keep`,
    /// which tasks being recovered still use.
    async fn cleanup(&self, keep: &[String]) -> anyhow::Result<()>;
    /// This ofrd's sandboxes and the disk each holds. Runners that cannot
    /// list them return none.
    async fn sandboxes(&self) -> anyhow::Result<Vec<ofr_types::SandboxView>> {
        Ok(vec![])
    }
}

/// Options for a process in a sandbox.
#[derive(Debug, Clone, Default)]
pub struct ExecOptions {
    /// Run as this user; the image's user when absent.
    pub user: Option<String>,
    pub workdir: Option<String>,
    pub env: Vec<(String, String)>,
}

/// A finished process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecOutput {
    pub exit_code: i64,
    /// stdout and stderr, interleaved.
    pub output: String,
}

/// One chunk of a running process's output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProcessOutput {
    Stdout(Bytes),
    Stderr(Bytes),
}

/// A running process in a sandbox.
pub struct Process {
    pub stdin: Pin<Box<dyn AsyncWrite + Send>>,
    pub output: Pin<Box<dyn Stream<Item = ProcessOutput> + Send>>,
    /// The exit code, once `output` has ended.
    pub exit: Pin<Box<dyn Future<Output = Option<i64>> + Send>>,
}

/// The non-root user a run's agent works as.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AgentUser {
    pub name: String,
    pub home: String,
}

/// One run's sandbox.
#[async_trait]
pub trait Sandbox: Send + Sync {
    /// The runner's id for this sandbox, for `Runner::attach`.
    fn id(&self) -> &str;
    /// The image or OS it runs.
    fn image(&self) -> &str;
    /// The working directory runs start in.
    fn workspace(&self) -> &str;
    async fn exec(&self, argv: &[String], options: &ExecOptions) -> anyhow::Result<ExecOutput>;
    async fn spawn(&self, argv: &[String], options: &ExecOptions) -> anyhow::Result<Process>;
    /// Write a file, owned by `owner` when given.
    async fn write_file(&self, path: &str, contents: &[u8], mode: u32, owner: Option<&str>) -> anyhow::Result<()>;
    /// Copy a host directory's contents to `path`, owned by `owner` when given.
    async fn copy_dir(&self, host: &Path, path: &str, owner: Option<&str>) -> anyhow::Result<()>;
    /// The user the agent runs as. When the image runs as root, the runner
    /// creates a non-root user (ofr's choice, adopted from Warp). The workspace
    /// belongs to this user.
    async fn agent_user(&self) -> anyhow::Result<AgentUser>;
    async fn release(&self) -> anyhow::Result<()>;
}

/// How the harness authenticates (`harness.auth`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HarnessAuthValue {
    /// `source: secret`: the value of the named secret.
    Secret(String),
    /// `source: environment`, or no auth: the harness's own login variables
    /// ([`Harness::login_secrets`]) that have a value for the run's factory.
    Environment(Vec<(String, String)>),
}

/// Everything a harness needs to start a session.
pub struct HarnessSession {
    pub run: RunId,
    pub spec: RunSpec,
    pub factory_root: PathBuf,
    pub sandbox: Arc<dyn Sandbox>,
    pub user: AgentUser,
    /// Where the session starts: the repository when the run has exactly one,
    /// otherwise the sandbox's workspace.
    pub workdir: String,
    /// The MCP servers the agent sees, in the spec's shape (`command`/`args`/`env`
    /// or `url`/`headers`), with secrets expanded and ofr's control server added.
    pub mcp_servers: Map<String, Value>,
    pub auth: HarnessAuthValue,
    /// Continue the run's earlier session, whose state is in the sandbox,
    /// instead of starting a new one: ofrd restarted while the run waited.
    pub resume: bool,
    /// What the harness may spend from now on, before it ends the turn as
    /// [`HarnessOutcome::over_budget`].
    pub budget_usd: Option<f64>,
    pub emit: Arc<dyn Fn(ActivityKind) + Send + Sync>,
    /// A turn the agent took by itself, answering no message, ended: one a
    /// background subagent finishing started, between or during the turns
    /// that [`Session::send`] starts. Its activity was emitted as it happened.
    pub unprompted: Arc<dyn Fn(HarnessOutcome) + Send + Sync>,
    /// One line of the harness's raw output, kept as a blob.
    pub raw: Arc<dyn Fn(&str) + Send + Sync>,
}

/// How a session's turn ended.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HarnessOutcome {
    pub result: Option<String>,
    pub is_error: bool,
    /// The session's cost so far.
    pub cost_usd: Option<f64>,
    /// The turn was ended because [`HarnessSession::budget_usd`] was spent.
    pub over_budget: bool,
}

/// An agent harness (`harness.type`).
#[async_trait]
pub trait Harness: Send + Sync {
    /// The variables the harness logs in with under `auth.source: environment`,
    /// such as `CLAUDE_CODE_OAUTH_TOKEN`, for a run with this harness block: an
    /// agent that works with several model providers needs the login of its
    /// model's. Core looks each one up in the run's factory's secrets, so a
    /// login comes from ofrd's environment or is set through the API.
    fn login_secrets(&self, harness: &ResolvedHarness) -> Vec<String> {
        let _ = harness;
        vec![]
    }
    /// Variables passed along with a login when they have a value, such as
    /// `ANTHROPIC_BASE_URL`. They are not a login themselves.
    fn login_settings(&self) -> Vec<String> {
        vec![]
    }
    /// Host paths the sandbox needs, such as the harness binary.
    fn mounts(&self) -> Vec<Mount>;
    /// The hosts the harness itself connects to, such as its model provider's
    /// API, given the run's harness block and login. A run with a network
    /// policy may always reach them (platform egress).
    fn hosts(&self, harness: &ResolvedHarness, auth: &HarnessAuthValue) -> Vec<String> {
        let _ = (harness, auth);
        vec![]
    }
    /// Start a session. One run is one session; inline stages and gate answers
    /// are further messages in it (§5.3).
    async fn start(&self, session: HarnessSession) -> anyhow::Result<Box<dyn Session>>;
}

/// What [`Session::send`] fails with when the session to resume does not
/// exist: its files are gone, or it was cut off before it kept anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionLost;

impl std::error::Error for SessionLost {}

impl std::fmt::Display for SessionLost {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the agent has no session to resume")
    }
}

/// A harness session in progress.
#[async_trait]
pub trait Session: Send {
    /// Send a user message and wait for the turn it starts to end. A turn
    /// the agent took by itself meanwhile is not that turn: it goes to
    /// [`HarnessSession::unprompted`].
    async fn send(&mut self, message: &str) -> anyhow::Result<HarnessOutcome>;
    /// End the session; the harness process exits.
    async fn close(self: Box<Self>);
}

/// What [`Integration::lookup`] resolves a name to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Lookup {
    /// A conversation, by its exact name, such as `#eng`.
    Channel,
    /// A person, by user name or email address.
    User,
}

/// A collaboration tool a factory attaches with `integrations` (factory.yaml),
/// such as Slack (`type: slack`) or Linear (`type: linear`).
///
/// Its events reach ofrd through the ingress, and core maps them onto ofr's
/// event catalog. This slot is how ofr talks back: a task started from a
/// conversation posts its questions and result in that conversation's thread.
/// Each call takes the credential from [`Integration::token`], by value.
///
/// In an issue tracker, the thread is the issue and its comments are the
/// messages. Only there do the methods with a default do anything.
#[async_trait]
pub trait Integration: Send + Sync {
    /// The credential for the other calls, from the values of the secrets
    /// that `triggers::token_secrets` names, in that order.
    async fn token(&self, secrets: &[String]) -> anyhow::Result<String> {
        let token = secrets.first().cloned();
        token.ok_or_else(|| anyhow::anyhow!("the integration has no credential"))
    }
    /// Where a person replies to the task, as ofr's questions say it.
    fn where_to_reply(&self) -> &'static str {
        "in this thread"
    }
    /// Post a message in a thread.
    async fn post(&self, token: &str, channel: &str, thread: &str, text: &str) -> anyhow::Result<()>;
    /// React to a message with an emoji, by name without colons.
    async fn react(&self, token: &str, channel: &str, message: &str, emoji: &str) -> anyhow::Result<()>;
    /// A thread's messages, oldest first, as the tool returns them.
    async fn thread(&self, token: &str, channel: &str, thread: &str) -> anyhow::Result<Vec<Value>>;
    /// The id of the one object a name refers to. `Err` says why there is not
    /// exactly one.
    async fn lookup(&self, token: &str, kind: Lookup, name: &str) -> Result<String, String>;
    /// Whether a user is a person, and not an app such as ofr itself.
    async fn is_person(&self, token: &str, user: &str) -> anyhow::Result<bool> {
        let _ = (token, user);
        Ok(true)
    }
    /// The links on the project an issue is in.
    async fn links(&self, token: &str, issue: &str) -> anyhow::Result<Vec<String>> {
        let _ = (token, issue);
        Ok(vec![])
    }
    /// Show how far a task is, in one comment that is edited each time.
    async fn progress(&self, token: &str, issue: &str, task: &str, text: &str) -> anyhow::Result<()> {
        let _ = (token, issue, task, text);
        Ok(())
    }
    /// Link a URL on the issue itself. `false` when there is no such place,
    /// so it is posted as a message.
    async fn attach(&self, token: &str, issue: &str, url: &str, title: &str) -> anyhow::Result<bool> {
        let _ = (token, issue, url, title);
        Ok(false)
    }
    /// Move the issue, unless its status is of that kind already.
    async fn set_status(&self, token: &str, issue: &str, status: IssueStatus) -> anyhow::Result<()> {
        let _ = (token, issue, status);
        Ok(())
    }
}

/// The kinds of status ofr moves an issue to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IssueStatus {
    /// A task works on it.
    Started,
    /// Its pull requests are merged.
    Done,
}
