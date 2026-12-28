//! The Runtime: factories, manual triggers, tasks, runs and the activity stream.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};

use futures::Stream;
use jiff::Timestamp;
use ofr_ofs::RunSpec;
use ofr_ofs::model::{AuthSource, InstanceShape, LinuxPlatform, Os, Platform, RunnerFile};
use ofr_types::{
    ACTIVITY_SCHEMA, Activity, ActivityKind, Answer, EndTask, FactoryView, QuestionId, QuestionKind, QuestionView,
    RAISE, RETRY, RepoRequest, RunId, RunState, RunView, STOP, SendMessage, SubmitTask, TaskId, TaskView,
};
use serde_json::{Map, Value};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use crate::adapters::*;
use crate::control::{CONTROL_SERVER_NAME, ControlServer, Point, RunControl};
use crate::egress::{Egress, EgressPolicy};
use crate::journal::{CUT_OFF, INTERRUPTED, Recovery, Replay, Step};
use crate::scope::Entry;
use crate::secrets::{ReadFor, SecretValues, WithEnv};

/// Where a run finds the payload of the event that started its task.
pub const EVENT_PAYLOAD: &str = "/ofr/event-payload.json";

/// ofr's own settings (ofrd config). The spec sets none of these.
#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    /// The shape a runner without `instanceShape` gets (§5.5 "runtime default").
    pub default_shape: InstanceShape,
    /// The image a run gets when its run spec names no runner.
    pub default_image: String,
    /// Where the control server listens. `None` asks the runner for its host gateway.
    pub control_listen: Option<SocketAddr>,
    /// The name sandboxes use for the control server's host. `None` asks the runner.
    pub control_host: Option<String>,
    /// How long a task waiting for a person stays idle, with no message and
    /// no output from its agents, before its sandboxes sleep (stopped, kept;
    /// the next message wakes them).
    pub conversation_sleep: std::time::Duration,
    /// How long a conversation waits for your message before it ends.
    pub conversation_end: std::time::Duration,
    /// How long a turn may go without any output from the task's agents
    /// before it counts as cut off. `None` lets it wait forever.
    pub turn_silence: Option<std::time::Duration>,
    /// How many runs work at once, over all tasks. The rest wait, `QUEUED`.
    /// `None` lets any number work.
    pub runs_at_once: Option<usize>,
    /// How often each followed pull request is checked.
    pub follow_interval: std::time::Duration,
    /// Where ofrd keeps its OIDC signing key for cloud identity, created on
    /// first start. `None` turns cloud identity off.
    pub identity_key: Option<PathBuf>,
    /// The file that keeps secret values set through the API, readable by
    /// ofrd's user only. `None` lets none be set.
    pub secrets_file: Option<PathBuf>,
    /// How often ofrd looks for new versions of the factories from GitHub.
    pub update_every: std::time::Duration,
    /// The ingress's public URL. The OIDC issuer is `<ingress_url>/oidc`.
    pub ingress_url: Option<String>,
    /// Where traces are exported. `None` exports none.
    pub telemetry: Option<crate::telemetry::TelemetryConfig>,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            default_shape: InstanceShape { vcpus: 2, memory_gb: 4 },
            default_image: "ubuntu:24.04".into(),
            control_listen: None,
            control_host: None,
            conversation_sleep: std::time::Duration::from_secs(30 * 60),
            conversation_end: std::time::Duration::from_secs(7 * 24 * 3600),
            turn_silence: Some(std::time::Duration::from_secs(2 * 3600)),
            runs_at_once: Some(3),
            follow_interval: std::time::Duration::from_secs(60),
            identity_key: None,
            secrets_file: None,
            update_every: std::time::Duration::from_secs(600),
            ingress_url: None,
            telemetry: None,
        }
    }
}

/// The adapters, one per slot.
pub struct Adapters {
    pub store: Arc<dyn Store>,
    pub secrets: Arc<dyn Secrets>,
    pub runner: Arc<dyn Runner>,
    /// Harnesses by `harness.type`.
    pub harnesses: HashMap<String, Arc<dyn Harness>>,
    /// Code forges by `codeForge` name, lowercase, such as `github`.
    pub forges: HashMap<String, Arc<dyn Forge>>,
    /// Integrations by `integrations[].type`, such as `slack`.
    pub integrations: HashMap<String, Arc<dyn Integration>>,
}

/// An error a caller of the Runtime can act on.
#[derive(Debug)]
pub enum RuntimeError {
    NotFound(String),
    Invalid(String),
    Conflict(String),
    /// A factory with errors; each diagnostic on its own line.
    Refused {
        message: String,
        diagnostics: Vec<String>,
    },
    Internal(anyhow::Error),
}

impl std::error::Error for RuntimeError {}

impl std::fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(m) | Self::Invalid(m) | Self::Conflict(m) => f.write_str(m),
            Self::Refused { message, .. } => f.write_str(message),
            Self::Internal(e) => write!(f, "{e:#}"),
        }
    }
}

impl From<anyhow::Error> for RuntimeError {
    fn from(e: anyhow::Error) -> Self {
        Self::Internal(e)
    }
}

pub(crate) struct LoadedFactory {
    pub view: FactoryView,
    pub factory: ofr_ofs::Factory,
    /// Each automation's triggers, with names in alias keys (such as Slack's
    /// `channels`) replaced by the ids they were looked up as.
    pub triggers: HashMap<String, Vec<ofr_ofs::model::Trigger>>,
}

impl LoadedFactory {
    pub fn new(view: FactoryView, factory: ofr_ofs::Factory) -> Self {
        let triggers = factory
            .automations
            .iter()
            .map(|(n, a)| (n.clone(), a.file.triggers.clone()))
            .collect();
        Self {
            view,
            factory,
            triggers,
        }
    }
}

/// Where a factory that is loaded is from.
pub(crate) enum Origin {
    /// A directory on this machine, which may be a Git checkout.
    Folder,
    /// ofrd's copy of a version from GitHub.
    GitHub {
        place: ofr_types::GitHubFolder,
        commit: Option<String>,
        tree: Option<String>,
    },
}

/// One task in progress.
pub(crate) struct TaskCtx {
    pub id: TaskId,
    pub factory: Arc<LoadedFactory>,
    pub cancel: CancellationToken,
    sandboxes: Mutex<Vec<Arc<dyn Sandbox>>>,
    /// Secret values seen by any of its runs, redacted from activity.
    pub(crate) secret_values: RwLock<HashSet<String>>,
    /// Runs waiting for a person, by question.
    pub waiters: Mutex<HashMap<QuestionId, tokio::sync::oneshot::Sender<QuestionView>>>,
    /// After a restart, answers to questions that were open, taken before
    /// replay reaches them, so a person can answer as soon as ofrd is up.
    pub(crate) early: Mutex<HashMap<QuestionId, tokio::sync::oneshot::Receiver<QuestionView>>>,
    /// The innermost blueprint stage, and its displayName.
    pub position: Mutex<(Option<String>, Option<String>)>,
    /// Repositories requested at launch, or by the automation that started
    /// the task, prepared for every run (§5.1, §4).
    pub launch_repos: Vec<ofr_ofs::ResolvedRepo>,
    /// The repositories the task was started for, whose own secrets it reads.
    pub projects: Vec<String>,
    /// The root run's spec, when an automation overrides its worker's (§4).
    pub root_spec: Option<RunSpec>,
    /// The event that started the task, written into every run's sandbox.
    pub payload: Option<Value>,
    /// The journal being replayed after a restart; `None` once the task is live.
    replay: Mutex<Option<Replay>>,
    /// Sandboxes the journal shows, which a recovered task removes when it ends.
    journal_sandboxes: Mutex<Vec<String>>,
    /// Sandboxes of runs that have finished, which an idle conversation stops.
    finished_sandboxes: Mutex<Vec<String>>,
    /// Sandboxes of open runs between turns that the task stopped while it
    /// waited for a person, such as a blueprint's driver while a stage's
    /// worker waits at a gate. A run's next turn starts its sandbox again.
    /// Held while they are stopped, so no turn wakes one halfway.
    asleep: tokio::sync::Mutex<HashSet<String>>,
    /// The sandbox of each run being opened, once created, so a run whose
    /// opening fails still has its sandbox stopped as finished.
    opening: Mutex<HashMap<RunId, String>>,
    /// Turns and sandbox preparations in progress, which a stop interrupts.
    active: AtomicUsize,
    /// The places its runs hold among those that work at once.
    pub(crate) places: crate::places::Held,
    /// Runs their agent spawned with `spawn_worker` that have not ended: the
    /// run that waits for each, and what ends it when that run is cut off.
    spawned: Mutex<HashMap<RunId, (RunId, CancellationToken)>>,
    /// The thread the task talks in, when it started in one.
    pub outbox: Option<crate::conversation::Outbox>,
    /// The task's flow, aborted when ofrd stops while the task waits.
    flow: Mutex<Option<tokio::task::AbortHandle>>,
    /// The task is a conversation with the foreman: it waits for your next
    /// message after each of the foreman's turns (ofr's choice).
    pub conversation: bool,
    /// Messages sent while the foreman was working, for its next turn.
    /// They are saved too, so they survive a restart.
    pub inbox: Mutex<Vec<SendMessage>>,
    /// Signalled when `inbox` grows or an end is requested, for a foreman
    /// that began to wait for you just before.
    pub inbox_ready: tokio::sync::Notify,
    /// Turns a run's agent took by itself, such as when a background
    /// subagent finished, not yet shown to a person waiting for its turn.
    pub unprompted: Mutex<Vec<(RunId, HarnessOutcome)>>,
    /// Signalled when `unprompted` grows.
    pub unprompted_ready: tokio::sync::Notify,
    /// When an agent of the task last wrote anything, background subagents
    /// included, or a person last sent it a message.
    last_active: Mutex<tokio::time::Instant>,
    /// Set when a person ends the conversation, with who did.
    pub end_requested: Mutex<Option<Option<String>>>,
    /// Set for a scorer's judge run: the labels `submit_score` takes. A judge
    /// keeps no journal and never changes its task's row (see `scoring`).
    pub judge: Option<Vec<String>>,
    /// Files written into every run's sandbox before its session starts.
    pub files: Vec<(String, crate::deliverables::Evidence)>,
    /// The benchmark trial the task is: its configuration's overrides apply
    /// to every run, and its pinned commits are checked out (§5.8).
    pub trial: Option<crate::benchmarks::Trial>,
    /// Set when nothing the task does may reach a forge (see `sealed`).
    pub sealed: Option<crate::sealed::Seal>,
    /// What has to succeed before the task's judge starts.
    pub check: Option<crate::sealed::Check>,
    /// Held while a sealed task copies a repository.
    pub(crate) copying: tokio::sync::Mutex<()>,
}

impl TaskCtx {
    /// Whose secrets the task's runs read.
    pub(crate) fn reads(&self) -> ReadFor<'_> {
        ReadFor {
            factory: &self.factory.view.name,
            projects: &self.projects,
        }
    }

    /// Someone wrote: the time until the task's sandboxes sleep starts again.
    pub fn touch(&self) {
        *self.last_active.lock().unwrap() = tokio::time::Instant::now();
    }

    /// When the task, which began to wait at `since`, has been idle for `period`.
    pub fn idle_at(&self, since: tokio::time::Instant, period: std::time::Duration) -> tokio::time::Instant {
        since.max(*self.last_active.lock().unwrap()) + period
    }

    /// What ends `run` when the run that spawned it is cut off.
    pub(crate) fn cut_off(&self, run: RunId) -> CancellationToken {
        let spawned = self.spawned.lock().unwrap();
        spawned.get(&run).map(|(_, t)| t.clone()).unwrap_or_default()
    }

    /// Whether an agent's `spawn_worker` call in `run` waits for its answer.
    fn waits_for_spawned(&self, run: RunId) -> bool {
        self.spawned.lock().unwrap().values().any(|(by, _)| *by == run)
    }

    /// The run spec for a run of `worker`: the automation's for the root
    /// worker, when an automation started the task, else the worker's own.
    pub fn run_spec(&self, worker: &str) -> RunSpec {
        if let Some(t) = &self.trial {
            return self
                .factory
                .factory
                .configured_run_spec(worker, &t.suite_slug, &t.r.configuration);
        }
        match &self.root_spec {
            Some(s) if s.worker == worker => s.clone(),
            _ => self.factory.factory.worker_run_spec(worker),
        }
    }

    /// Whether the task tries a factory that is not added.
    pub fn is_try(&self) -> bool {
        self.sealed.as_ref().is_some_and(|s| s.is_try)
    }

    /// The commit a repository is pinned to in this trial, if it is.
    fn pin(&self, repo: &ofr_ofs::ResolvedRepo) -> Option<String> {
        let forge = |r: &ofr_ofs::ResolvedRepo| r.code_forge.as_deref().unwrap_or(DEFAULT_FORGE).to_ascii_lowercase();
        self.trial.as_ref()?.pins.iter().find_map(|(r, commit)| {
            (r.owner == repo.owner && r.name == repo.name && forge(r) == forge(repo)).then(|| commit.clone())
        })
    }

    /// Whether the task is replaying its journal after a restart.
    pub fn replaying(&self) -> bool {
        self.replay.lock().unwrap().is_some()
    }

    /// The run's next journal step while replaying. When the journal has no
    /// more for this run, replay ends and the task is live from here on.
    pub fn next_step(&self, run: RunId) -> Option<Step> {
        let mut replay = self.replay.lock().unwrap();
        let step = replay.as_mut().and_then(|r| r.next(run));
        if step.is_none() {
            *replay = None;
        }
        step
    }

    /// Whether the run's next step while replaying is one `is` accepts.
    pub fn next_step_is(&self, run: RunId, is: impl Fn(&Step) -> bool) -> bool {
        self.replay
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|r| r.peek(run))
            .is_some_and(is)
    }

    /// End replay: from here on, steps are done, recorded and broadcast.
    pub fn go_live(&self) {
        *self.replay.lock().unwrap() = None;
    }
}

/// Append a step to the task's journal. Replayed steps are not recorded again.
pub(crate) fn record(inner: &Inner, ctx: &TaskCtx, run: RunId, step: &Step) {
    if ctx.replaying() || ctx.judge.is_some() {
        return;
    }
    let value = serde_json::to_value(step).unwrap_or(Value::Null);
    if let Err(e) = inner.adapters.store.put_step(ctx.id, run, &value) {
        tracing::error!(task = %ctx.id, error = %format!("{e:#}"), "could not record a journal step");
    }
}

/// Counts a turn or a sandbox preparation in progress while it lives.
pub(crate) struct Busy<'a>(&'a AtomicUsize);

impl<'a> Busy<'a> {
    pub fn new(ctx: &'a TaskCtx) -> Self {
        ctx.active.fetch_add(1, Ordering::SeqCst);
        Self(&ctx.active)
    }
}

impl Drop for Busy<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// What starts a task: a target, a prompt and what the trigger adds.
pub(crate) struct Start {
    pub target: ofr_types::Target,
    pub prompt: String,
    pub launch_repos: Vec<ofr_ofs::ResolvedRepo>,
    pub root_spec: Option<RunSpec>,
    pub trigger: Option<ofr_types::TriggerView>,
    pub payload: Option<Value>,
    pub trial: Option<crate::benchmarks::Trial>,
    /// Nothing it does reaches a forge (see `sealed`).
    pub sealed: Option<crate::sealed::Seal>,
    pub labels: BTreeMap<String, String>,
    /// What the task may spend; its factory's `taskLimitUsd` without one.
    pub limit_usd: Option<f64>,
    /// The submission this task answers: its `Idempotency-Key` and what was asked for.
    pub submission: Option<(String, String)>,
}

pub(crate) struct Inner {
    /// Every secret is read through this, never from the adapter itself.
    pub secrets: Arc<SecretValues>,
    pub adapters: Adapters,
    pub(crate) config: RuntimeConfig,
    pub(crate) control: Arc<ControlServer>,
    /// ofrd's OIDC issuer, for cloud identity.
    pub(crate) issuer: Option<Arc<crate::identity::Issuer>>,
    /// The tasks keeping each run's identity tokens fresh.
    refreshers: Mutex<HashMap<RunId, tokio::task::JoinHandle<()>>>,
    /// The tasks answering each run's `factory-compare`.
    answering: Mutex<HashMap<RunId, tokio::task::JoinHandle<()>>>,
    /// Serializes changes to improvement rounds.
    pub(crate) rounds: Mutex<()>,
    /// Serializes changes to task lists.
    pub(crate) lists: Mutex<()>,
    /// Wakes the loop that starts what is next on them.
    pub(crate) lists_wake: tokio::sync::Notify,
    pub factories: RwLock<HashMap<String, Arc<LoadedFactory>>>,
    /// What the last check of each factory from GitHub saw.
    pub github: Mutex<crate::github::SeenByFactory>,
    /// Schedules by factory, automation and schedule name, with their next fire.
    pub schedules: Mutex<HashMap<crate::adapters::ScheduleKey, crate::adapters::ScheduleState>>,
    /// The automations a person paused, by factory and name.
    pub paused: Mutex<std::collections::HashSet<(String, String)>>,
    /// Wakes the scheduler when factories change.
    pub schedule_wake: tokio::sync::Notify,
    /// Serializes a delivery's duplicate check with its record.
    pub ingress_lock: tokio::sync::Mutex<()>,
    /// Live tasks by the thread they started in: channel, thread. One Slack
    /// app serves every factory, so a thread belongs to tasks of any factory.
    pub threads: Mutex<HashMap<(String, String), Vec<TaskId>>>,
    /// What ofrd has heard from the Slack app since it started.
    pub(crate) slack_seen: Mutex<crate::automations::AppSeen>,
    /// And from Linear.
    pub(crate) linear_seen: Mutex<crate::automations::AppSeen>,
    pub(crate) tasks: Mutex<HashMap<TaskId, Arc<TaskCtx>>>,
    /// Serializes record-then-broadcast so sequence order is broadcast order.
    activity_lock: Mutex<()>,
    bus: broadcast::Sender<Activity>,
    pub(crate) places: Arc<crate::places::Places>,
    pub shutdown: CancellationToken,
    /// Cancelled when ofrd stops: turns in progress end as ERROR (interrupted).
    pub(crate) interrupt: CancellationToken,
    /// Serializes making factory copies with removing unused ones.
    pub(crate) copies: Mutex<()>,
    /// Serializes submissions that carry a key, so two at once start one task.
    submissions: Mutex<()>,
    /// Serializes changes to factories' files.
    pub(crate) changes: tokio::sync::Mutex<()>,
    /// Set once restart recovery has picked up every task, so the copies
    /// those tasks use are not removed before.
    recovered: std::sync::atomic::AtomicBool,
    me: Weak<Inner>,
}

impl Inner {
    /// A live task.
    pub(crate) fn task_ctx(&self, id: TaskId) -> Option<Arc<TaskCtx>> {
        self.tasks.lock().unwrap().get(&id).cloned()
    }

    /// Keep a message for the foreman's next turn, once `save` has stored it.
    /// Returns what `save` did: whether there was a message to keep.
    pub(crate) fn queue(
        &self,
        ctx: &TaskCtx,
        message: SendMessage,
        save: impl FnOnce(&SendMessage) -> anyhow::Result<bool>,
    ) -> anyhow::Result<bool> {
        let mut inbox = ctx.inbox.lock().unwrap();
        if !save(&message)? {
            return Ok(false);
        }
        inbox.push(message);
        ctx.touch();
        ctx.inbox_ready.notify_one();
        Ok(true)
    }

    /// Record the answer to the open question `q` and let its run go on.
    pub(crate) fn settle(
        &self,
        ctx: &TaskCtx,
        q: &QuestionView,
        answer: Answer,
        what: &str,
    ) -> Result<QuestionView, RuntimeError> {
        let (choice, text) = chosen(q, &answer).map_err(RuntimeError::Invalid)?;
        let Some(waiter) = ctx.waiters.lock().unwrap().remove(&q.id) else {
            return Err(ended(ctx.id, what));
        };
        let answered = QuestionView {
            answer: Some(text),
            choice,
            answered_by: answer.by.filter(|b| !b.trim().is_empty()),
            answered_at: Some(Timestamp::now()),
            ..q.clone()
        };
        // A failed save leaves the question waiting, not dropped.
        let by = answered.answered_by.clone();
        let approved = self.approve(ctx, q, answered.choice.as_deref(), answer.limit_usd, by);
        let saved = approved.and_then(|()| Ok(self.adapters.store.put_question(&answered)?));
        if let Err(e) = saved {
            ctx.waiters.lock().unwrap().insert(q.id, waiter);
            return Err(e);
        }
        emit(
            self,
            ctx,
            Some(q.run),
            ActivityKind::Answered {
                question: q.id,
                stage: q.stage.clone(),
                gate: q.gate.clone(),
                answer: answered.answer.clone().unwrap_or_default(),
                choice: answered.choice.clone(),
                by: answered.answered_by.clone(),
            },
        );
        let _ = waiter.send(answered.clone());
        Ok(answered)
    }

    /// Take the messages waiting for the foreman, as one text and who sent
    /// the last. `save` puts them where a restart finds them before they
    /// leave the queue.
    pub(crate) fn take_queued<E>(
        &self,
        ctx: &TaskCtx,
        save: impl FnOnce(&str, Option<String>) -> Result<(), E>,
    ) -> Result<bool, E> {
        let mut inbox = ctx.inbox.lock().unwrap();
        if inbox.is_empty() {
            return Ok(false);
        }
        let text = inbox.iter().map(|m| m.text.as_str()).collect::<Vec<_>>().join("\n\n");
        let by = inbox.iter().rev().find_map(|m| m.by.clone());
        save(&text, by)?;
        inbox.clear();
        if let Err(e) = self.adapters.store.clear_messages(ctx.id) {
            tracing::warn!(task = %ctx.id, error = %format!("{e:#}"), "could not clear a task's delivered messages");
        }
        Ok(true)
    }
}

/// The ofr runtime. Cheap to clone.
#[derive(Clone)]
pub struct Runtime {
    pub(crate) inner: Arc<Inner>,
}

impl Runtime {
    pub(crate) fn from_inner(inner: Arc<Inner>) -> Self {
        Self { inner }
    }

    /// Start the runtime: mark runs an earlier process left unfinished as
    /// FAILED, clean up their sandboxes, reload factories and open the control server.
    pub async fn start(adapters: Adapters, config: RuntimeConfig) -> anyhow::Result<Self> {
        let shutdown = CancellationToken::new();
        let (listen, hostname) = match (config.control_listen, config.control_host.clone()) {
            (Some(l), Some(h)) => (l, h),
            (l, h) => {
                let gw = adapters.runner.host_gateway().await?;
                (l.unwrap_or(SocketAddr::new(gw.bind, 0)), h.unwrap_or(gw.hostname))
            }
        };
        let control = ControlServer::start(listen, hostname, shutdown.child_token()).await?;

        // Sandboxes that unfinished tasks still use stay; any other an earlier
        // ofrd left behind goes.
        let unfinished = adapters.store.unfinished_tasks()?;
        let mut keep = vec![];
        for id in &unfinished {
            keep.extend(crate::journal::sandboxes(
                journal(adapters.store.as_ref(), *id)?.iter().map(|(_, s)| s),
            ));
        }
        if let Err(e) = adapters.runner.cleanup(&keep).await {
            tracing::warn!(error = %format!("{e:#}"), "could not clean up old sandboxes");
        }

        let issuer = match &config.identity_key {
            Some(path) => Some(Arc::new(crate::identity::Issuer::load_or_create(
                path,
                config.ingress_url.clone(),
            )?)),
            None => None,
        };
        let schedules = adapters.store.schedules()?.into_iter().collect();
        let paused = adapters.store.paused()?.into_iter().collect();
        let (bus, _) = broadcast::channel(4096);
        let secrets = SecretValues::new(adapters.secrets.clone(), config.secrets_file.clone());
        let inner = Arc::new_cyclic(|me| Inner {
            secrets: Arc::new(secrets),
            adapters,
            places: crate::places::Places::new(config.runs_at_once),
            config,
            control,
            issuer,
            refreshers: Mutex::new(HashMap::new()),
            answering: Mutex::new(HashMap::new()),
            rounds: Mutex::new(()),
            lists: Mutex::new(()),
            lists_wake: tokio::sync::Notify::new(),
            factories: RwLock::new(HashMap::new()),
            github: Mutex::default(),
            schedules: Mutex::new(schedules),
            paused: Mutex::new(paused),
            schedule_wake: tokio::sync::Notify::new(),
            ingress_lock: tokio::sync::Mutex::new(()),
            threads: Mutex::new(HashMap::new()),
            slack_seen: Mutex::default(),
            linear_seen: Mutex::default(),
            tasks: Mutex::new(HashMap::new()),
            activity_lock: Mutex::new(()),
            bus,
            shutdown,
            interrupt: CancellationToken::new(),
            copies: Mutex::new(()),
            submissions: Mutex::new(()),
            changes: tokio::sync::Mutex::new(()),
            recovered: Default::default(),
            me: me.clone(),
        });
        let rt = Self { inner };
        let factories = rt.inner.adapters.store.factories()?;
        crate::github::sweep(&rt.inner, &factories);
        for view in factories {
            let loaded = match view.github {
                Some(github) => {
                    let origin = Origin::GitHub {
                        place: github.place,
                        commit: view.commit,
                        tree: view.tree,
                    };
                    let path = std::path::Path::new(&view.path);
                    rt.load_from(path, origin, Some(view.added_at), false, |_, _| Ok(()))
                        .await
                }
                None => rt.load(&view.path, Some(view.added_at), false).await,
            };
            if let Err(e) = loaded {
                tracing::warn!(factory = %view.name, error = %e, "factory not loaded");
            }
        }
        for id in unfinished {
            rt.recover(id);
        }
        crate::scoring::sweep(&rt.inner);
        rt.inner.recovered.store(true, Ordering::SeqCst);
        rt.resume_benchmarks();
        rt.resume_rounds();
        rt.inner.prune_copies();
        tokio::spawn(crate::automations::schedule_loop(rt.inner.clone()));
        tokio::spawn(crate::follow::follow_loop(rt.inner.clone()));
        tokio::spawn(crate::lists::list_loop(rt.inner.clone()));
        tokio::spawn(crate::github::update_loop(rt.inner.clone()));
        if let Some(t) = rt.inner.config.telemetry.clone() {
            tokio::spawn(crate::telemetry::run(rt.inner.clone(), t));
        }
        Ok(rt)
    }

    /// Resolves once the runtime has been told to stop.
    pub fn stopped(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let token = self.inner.shutdown.clone();
        async move { token.cancelled().await }
    }

    /// Stop. Turns in progress are interrupted, and ask whether to try again;
    /// those, like all tasks waiting for a person, are left as they are, with
    /// their sandboxes, for the next ofrd to pick up. Interrupted tasks that do
    /// not ask, such as benchmark trials, end.
    pub async fn shutdown(&self) {
        let busy: Vec<TaskId> = {
            let tasks = self.inner.tasks.lock().unwrap();
            tasks
                .values()
                .filter(|t| t.active.load(Ordering::SeqCst) > 0)
                .map(|t| t.id)
                .collect()
        };
        self.inner.interrupt.cancel();
        // The interrupted tasks ask, or end and release their sandboxes.
        let settled = |id: &TaskId| match self.inner.task_ctx(*id) {
            Some(ctx) => {
                ctx.active.load(Ordering::SeqCst) == 0
                    && self.task(&id.to_string()).is_ok_and(|t| t.state == RunState::Blocked)
            }
            None => true,
        };
        while !busy.iter().all(settled) {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        self.halt();
    }

    /// Stop at once, as if the process had died: nothing more is recorded, and
    /// every task is left for the next ofrd to recover.
    /// Where traces are exported, when they are.
    pub fn telemetry(&self) -> Option<ofr_types::TelemetryView> {
        self.inner.config.telemetry.as_ref().map(|t| t.view.clone())
    }

    /// The OIDC discovery document, when ofrd is an issuer with a URL.
    pub fn oidc_discovery(&self) -> Option<Value> {
        self.inner.issuer.as_ref()?.discovery()
    }

    /// The issuer's public keys.
    pub fn oidc_jwks(&self) -> Option<Value> {
        Some(self.inner.issuer.as_ref()?.jwks())
    }

    /// The issuer URL, when ofrd has one.
    pub fn oidc_issuer(&self) -> Option<String> {
        self.inner.issuer.as_ref()?.url().map(String::from)
    }

    pub fn halt(&self) {
        let tasks: Vec<_> = self.inner.tasks.lock().unwrap().drain().map(|(_, t)| t).collect();
        for t in tasks {
            if let Some(flow) = t.flow.lock().unwrap().take() {
                flow.abort();
            }
        }
        self.inner.shutdown.cancel();
    }

    /// Start a task as [`Runtime::submit`] does, after looking for a newer
    /// version of a factory from GitHub.
    pub async fn submit_newest(
        &self,
        factory: &str,
        request: SubmitTask,
        key: Option<&str>,
    ) -> Result<TaskView, RuntimeError> {
        self.freshen(factory, crate::github::BEFORE_A_TASK).await;
        self.submit(factory, request, key)
    }

    /// Add a factory from a path, or refresh it if that path is already added.
    pub async fn add_factory(&self, path: &str) -> Result<FactoryView, RuntimeError> {
        self.load(path, None, true).await
    }

    /// Load a factory. `strict` refuses it when a name in an alias key cannot
    /// be looked up; ofrd reloading its factories at start only warns, and
    /// those triggers never match.
    pub(crate) async fn load(
        &self,
        path: &str,
        added_at: Option<Timestamp>,
        strict: bool,
    ) -> Result<FactoryView, RuntimeError> {
        let root = std::path::absolute(path).map_err(|e| RuntimeError::Invalid(format!("{path}: {e}")))?;
        self.load_from(&root, Origin::Folder, added_at, strict, |name, existing| match existing
            .filter(|f| std::path::Path::new(&f.path) != root)
        {
            Some(f) => Err(RuntimeError::Conflict(format!(
                "a factory named `{name}` is already added from {}",
                f.path
            ))),
            None => Ok(()),
        })
        .await
    }

    /// Load the factory at `root`, unless `allow` refuses its name beside the
    /// factory that has it now.
    pub(crate) async fn load_from(
        &self,
        root: &std::path::Path,
        origin: Origin,
        added_at: Option<Timestamp>,
        strict: bool,
        allow: impl FnOnce(&str, Option<&FactoryView>) -> Result<(), RuntimeError>,
    ) -> Result<FactoryView, RuntimeError> {
        let shown = match &origin {
            Origin::Folder => root.to_path_buf(),
            Origin::GitHub { place, .. } => PathBuf::from(place.to_string()),
        };
        let (_, triggers) = self.check(root, &shown, strict).await?;
        let (commit, tree, github) = match origin {
            Origin::Folder => {
                let (commit, tree) = crate::journal::commit_of(root).await.unzip();
                (commit, tree, None)
            }
            Origin::GitHub { place, commit, tree } => {
                let github = ofr_types::GitHubFactory {
                    place,
                    checked_at: None,
                    new_commit: None,
                    problem: None,
                };
                (commit, tree, Some(github))
            }
        };
        // Tasks run from a copy of the factory as it was added, so an edit on
        // disk reaches only tasks started after the factory is added again,
        // and a task ofrd recovers after a restart runs the factory it started with.
        let _copies = self.inner.copies.lock().unwrap();
        let copy = self.inner.copies_dir().join(uuid::Uuid::new_v4().simple().to_string());
        let factory = crate::journal::copy_factory(root, &copy)
            .map_err(|e| anyhow::anyhow!("copying the factory to {}: {e}", copy.display()))
            .and_then(|()| ofr_ofs::load(&copy).map_err(|e| anyhow::anyhow!("{e}")))
            .ok()
            .and_then(|r| (r.errors() == 0).then_some(r.factory).flatten())
            .ok_or_else(|| {
                let _ = std::fs::remove_dir_all(&copy);
                RuntimeError::Invalid(format!(
                    "the factory at {} changed while it was being added; add it again",
                    shown.display()
                ))
            })?;
        let manifest = factory.manifest();
        let root_str = root.to_string_lossy().into_owned();
        let mut factories = self.inner.factories.write().unwrap();
        if let Err(e) = allow(&manifest.name, factories.get(&manifest.name).map(|f| &f.view)) {
            drop(factories);
            let _ = std::fs::remove_dir_all(&copy);
            return Err(e);
        }
        let conflicts = slack_conflicts(&manifest.name, &factory, &triggers, &factories);
        if !conflicts.is_empty() {
            drop(factories);
            let _ = std::fs::remove_dir_all(&copy);
            return Err(RuntimeError::Refused {
                message: format!(
                    "the factory at {} listens in Slack where another factory already does; one Slack app serves every factory, so each channel's events go to one factory",
                    shown.display()
                ),
                diagnostics: conflicts,
            });
        }
        let added_at = added_at
            .or_else(|| factories.get(&manifest.name).map(|f| f.view.added_at))
            .unwrap_or_else(Timestamp::now);
        let view = FactoryView {
            commit,
            tree,
            github,
            ..view_of(&factory, root_str, added_at)
        };
        self.inner.adapters.store.put_factory(&view)?;
        let mut loaded = LoadedFactory::new(view.clone(), factory);
        loaded.triggers = triggers;
        factories.insert(view.name.clone(), Arc::new(loaded));
        drop(factories);
        drop(_copies);
        self.inner.prune_copies();
        self.inner.schedule_wake.notify_one();
        Ok(view)
    }

    /// Check the factory tree at `dir` against the spec and ofr's event
    /// sources, and look up the names in its alias keys. `shown` is the path
    /// messages name (a change is checked in a scratch copy).
    pub(crate) async fn check(
        &self,
        dir: &std::path::Path,
        shown: &std::path::Path,
        strict: bool,
    ) -> Result<(ofr_ofs::Factory, HashMap<String, Vec<ofr_ofs::model::Trigger>>), RuntimeError> {
        let report = ofr_ofs::load(dir).map_err(|e| RuntimeError::Invalid(e.to_string()))?;
        if report.errors() > 0 || report.factory.is_none() {
            let diagnostics: Vec<String> = report.diagnostics.iter().map(|d| d.to_string()).collect();
            return Err(RuntimeError::Refused {
                message: format!(
                    "the factory at {} has {} error(s); run `ofr validate` to see them",
                    shown.display(),
                    report.errors()
                ),
                diagnostics,
            });
        }
        let factory = report.factory.unwrap();
        // ofr's event catalogs and signature schemes, on top of the spec's rules (§5.4, §5.6).
        let catalog = crate::triggers::check(&factory);
        if !catalog.is_empty() {
            return Err(RuntimeError::Refused {
                message: format!(
                    "the factory at {} has {} error(s) against ofr's event sources",
                    shown.display(),
                    catalog.len()
                ),
                diagnostics: catalog.iter().map(|d| d.to_string()).collect(),
            });
        }
        let triggers = self
            .look_up_aliases(&factory, strict)
            .await
            .map_err(|d| RuntimeError::Refused {
                message: format!(
                    "the factory at {} has {} name(s) ofr could not look up",
                    shown.display(),
                    d.len()
                ),
                diagnostics: d.iter().map(|d| d.to_string()).collect(),
            })?;
        Ok((factory, triggers))
    }

    pub fn factories(&self) -> Vec<FactoryView> {
        let mut v: Vec<_> = self
            .inner
            .factories
            .read()
            .unwrap()
            .values()
            .map(|f| crate::github::with_seen(&self.inner, f.view.clone()))
            .collect();
        v.sort_by(|a, b| a.name.cmp(&b.name));
        v
    }

    pub fn factory(&self, name: &str) -> Result<FactoryView, RuntimeError> {
        self.loaded(name)
            .map(|f| crate::github::with_seen(&self.inner, f.view.clone()))
    }

    pub(crate) fn loaded(&self, name: &str) -> Result<Arc<LoadedFactory>, RuntimeError> {
        self.inner
            .factories
            .read()
            .unwrap()
            .get(name)
            .cloned()
            .ok_or_else(|| RuntimeError::NotFound(format!("no factory named `{name}`; add it with `ofr factory add`")))
    }

    /// A manual trigger (§5.4): a target and a prompt start a task.
    ///
    /// With a `key`, a request sent again returns the task the first one
    /// started, and the key with another request is a conflict.
    pub fn submit(&self, factory: &str, request: SubmitTask, key: Option<&str>) -> Result<TaskView, RuntimeError> {
        let loaded = self.loaded(factory)?;
        if request.prompt.trim().is_empty() {
            return Err(RuntimeError::Invalid("the prompt is empty".into()));
        }
        check_labels(&request.labels).map_err(RuntimeError::Invalid)?;
        crate::limits::check(request.limit_usd)?;
        let _submitting;
        let submission = match key {
            None => None,
            Some(k) => {
                if k.is_empty() || k.len() > MAX_KEY {
                    return Err(RuntimeError::Invalid(format!(
                        "an Idempotency-Key is 1 to {MAX_KEY} characters"
                    )));
                }
                let asked = serde_json::to_string(&request).map_err(anyhow::Error::from)?;
                _submitting = self.inner.submissions.lock().unwrap();
                if let Some((task, before)) = self.inner.adapters.store.submission(factory, k)? {
                    if before != asked {
                        return Err(RuntimeError::Conflict(format!(
                            "the Idempotency-Key `{k}` already started task {} with another request",
                            task.short()
                        )));
                    }
                    return self.task(&task.to_string());
                }
                Some((k.to_string(), asked))
            }
        };
        let launch_repos = launch_repos(&loaded.factory, &request.repos)?;
        self.start_task(
            &loaded,
            Start {
                target: request.target,
                prompt: request.prompt,
                launch_repos,
                root_spec: None,
                trigger: None,
                payload: None,
                trial: None,
                sealed: None,
                labels: request.labels,
                limit_usd: request.limit_usd,
                submission,
            },
        )
    }

    /// Start a task: check its target, record it and run it.
    pub(crate) fn start_task(&self, loaded: &Arc<LoadedFactory>, request: Start) -> Result<TaskView, RuntimeError> {
        let (worker, entry) = plan(loaded, &request.target, &request.prompt)?;
        let now = Timestamp::now();
        let task_id = TaskId::new();
        let root = new_run(task_id, None, &worker, None);
        let store = &self.inner.adapters.store;
        let task = TaskView {
            id: task_id,
            factory: loaded.view.name.clone(),
            target: request.target.clone(),
            prompt: request.prompt.clone(),
            state: RunState::Queued,
            created_at: now,
            finished_at: None,
            runs: vec![root.clone()],
            stage: None,
            stage_display: None,
            questions: vec![],
            trigger: request.trigger.clone(),
            trial: request.trial.as_ref().map(|t| t.r.clone()),
            sealed: request.sealed.is_some(),
            is_try: request.sealed.as_ref().is_some_and(|s| s.is_try),
            labels: request.labels.clone(),
            repos: repos_of(loaded, &worker, &request),
            factory_commit: loaded.view.commit.clone(),
            cost_usd: None,
            limit_usd: match request.limit_usd {
                Some(usd) => Some(usd),
                // A round's test runs have one limit together.
                None if request.trial.as_ref().is_some_and(|t| t.r.round.is_some()) => None,
                None => store.factory_settings(&loaded.view.name)?.task_limit_usd,
            },
            deliverables: vec![],
        };
        if let Some((key, asked)) = &request.submission {
            store.put_submission(&task.factory, key, task_id, asked)?;
        }
        store.put_task(&task)?;
        store.put_run(&root)?;
        let recovery = Recovery {
            factory: loaded.factory.root.clone(),
            launch_repos: request.launch_repos.clone(),
            payload: request.payload.clone(),
            trial: request.trial.clone(),
            sealed: request.sealed.clone(),
        };
        store.put_recovery(task_id, &serde_json::to_value(&recovery).map_err(anyhow::Error::from)?)?;

        let thread = request.trigger.as_ref().and_then(|t| t.thread.clone());
        let conversation = request.trial.is_none() && is_conversation(loaded, &worker, request.trigger.as_ref());
        let trial_ref = request.trial.as_ref().map(|t| Box::new(t.r.clone()));
        let projects = projects(
            &request.launch_repos,
            request.trigger.as_ref(),
            request.payload.as_ref(),
        );
        let ctx = new_ctx(
            &self.inner,
            task_id,
            loaded.clone(),
            projects,
            request.launch_repos,
            request.root_spec,
            request.payload,
            thread,
            conversation,
        );
        let ctx = as_test(ctx, request.trial, request.sealed);
        self.inner.tasks.lock().unwrap().insert(task_id, ctx.clone());
        emit(
            &self.inner,
            &ctx,
            None,
            ActivityKind::TaskSubmitted {
                target: request.target,
                prompt: request.prompt.clone(),
                trigger: request.trigger.map(Box::new),
                trial: trial_ref,
            },
        );
        emit_state(&self.inner, &ctx, &root);
        spawn_flow(&self.inner, ctx, root, entry, request.prompt);
        Ok(task)
    }

    /// Pick up a task an earlier ofrd left unfinished: replay its journal to
    /// where it was. A task that cannot be picked up ends as ERROR.
    fn recover(&self, id: TaskId) {
        if let Err(why) = self.try_recover(id) {
            tracing::warn!(task = %id, reason = %why, "could not recover a task");
            end_unrecoverable(&self.inner, id, &why);
        }
    }

    fn try_recover(&self, id: TaskId) -> Result<(), String> {
        let store = &self.inner.adapters.store;
        let task = store
            .task(id)
            .map_err(|e| format!("{e:#}"))?
            .ok_or("its row is missing")?;
        let recovery: Recovery = store
            .recovery(id)
            .map_err(|e| format!("{e:#}"))?
            .ok_or("it was started by an ofrd without restart recovery")
            .and_then(|v| serde_json::from_value(v).map_err(|_| "its recovery record is unreadable"))?;
        let factory = ofr_ofs::load(&recovery.factory)
            .ok()
            .and_then(|r| (r.errors() == 0).then_some(r.factory).flatten())
            .ok_or_else(|| {
                format!(
                    "its copy of the factory at {} is gone or unreadable",
                    recovery.factory.display()
                )
            })?;
        let view = match self.inner.factories.read().unwrap().get(&task.factory) {
            // Named as it is known here, with the workers of the version it runs.
            // A try has nothing to do with an added factory of its name.
            Some(f) if !task.is_try => FactoryView {
                name: task.factory.clone(),
                github: f.view.github.clone(),
                commit: task.factory_commit.clone(),
                ..view_of(&factory, f.view.path.clone(), f.view.added_at)
            },
            _ => view_of(
                &factory,
                recovery.factory.to_string_lossy().into_owned(),
                task.created_at,
            ),
        };
        let loaded = Arc::new(LoadedFactory::new(view, factory));
        let root_spec = task
            .trigger
            .as_ref()
            .and_then(|t| loaded.factory.automation_run_spec(&t.automation));
        let (worker, entry) = plan(&loaded, &task.target, &task.prompt).map_err(|e| e.to_string())?;
        let conversation = recovery.trial.is_none() && is_conversation(&loaded, &worker, task.trigger.as_ref());
        let root = task
            .runs
            .iter()
            .find(|r| r.parent.is_none())
            .cloned()
            .ok_or("it has no root run")?;
        let steps = journal(store.as_ref(), id).map_err(|e| format!("its journal is unreadable: {e:#}"))?;

        let thread = task.trigger.as_ref().and_then(|t| t.thread.clone());
        let ctx = new_ctx(
            &self.inner,
            id,
            loaded,
            projects(&recovery.launch_repos, task.trigger.as_ref(), recovery.payload.as_ref()),
            recovery.launch_repos,
            root_spec,
            recovery.payload,
            thread,
            conversation,
        );
        let ctx = as_test(ctx, recovery.trial, recovery.sealed);
        // Messages the foreman had not been given yet.
        let queued = store.queued_messages(id).map_err(|e| format!("{e:#}"))?;
        if !queued.is_empty() {
            *ctx.inbox.lock().unwrap() = queued;
            ctx.inbox_ready.notify_one();
        }
        *ctx.journal_sandboxes.lock().unwrap() = crate::journal::sandboxes(steps.iter().map(|(_, s)| s));
        for q in task.questions.iter().filter(|q| q.is_open()) {
            let (tx, rx) = tokio::sync::oneshot::channel();
            ctx.waiters.lock().unwrap().insert(q.id, tx);
            ctx.early.lock().unwrap().insert(q.id, rx);
        }
        self.inner.tasks.lock().unwrap().insert(id, ctx.clone());
        emit(&self.inner, &ctx, None, ActivityKind::TaskRecovered);
        *ctx.replay.lock().unwrap() = Some(Replay::new(steps));
        spawn_flow(&self.inner, ctx, root, entry, task.prompt);
        Ok(())
    }

    /// A person answers a gate (`gate` set) or a run's question when no edge
    /// held (`gate` absent) at `stage` of a task.
    pub fn answer(
        &self,
        id: &str,
        stage: &str,
        gate: Option<&str>,
        answer: Answer,
    ) -> Result<QuestionView, RuntimeError> {
        let id = self.resolve_task(id)?;
        let task = self.task(&id.to_string())?;
        let what = match gate {
            Some(g) => format!("gate `{g}` of stage `{stage}`"),
            None => format!("a question at stage `{stage}`"),
        };
        let open = task
            .questions
            .iter()
            .find(|q| {
                q.is_open()
                    && matches!(q.kind, QuestionKind::Gate | QuestionKind::Decision)
                    && q.stage == stage
                    && q.gate.as_deref() == gate
            })
            .cloned();
        let Some(q) = open else {
            // 404 for what the blueprint lacks, 409 for what is not waiting.
            if let Ok(loaded) = self.loaded(&task.factory)
                && let Some(bp) = loaded.factory.manifest().blueprint.as_ref()
            {
                let scope = crate::blueprint::Scope::root(bp).containing(stage);
                let found = scope.and_then(|s| s.get(stage));
                match (found, gate) {
                    (None, _) => {
                        return Err(RuntimeError::NotFound(format!("the blueprint has no stage `{stage}`")));
                    }
                    (Some(s), Some(g)) if !s.gates.contains_key(g) => {
                        return Err(RuntimeError::NotFound(format!("stage `{stage}` has no gate `{g}`")));
                    }
                    _ => {}
                }
            }
            return Err(RuntimeError::Conflict(format!(
                "task {} is not waiting for an answer to {what}",
                id.short()
            )));
        };
        self.settle(id, q, answer, &what)
    }

    /// A person answers one of a task's questions by its id.
    pub fn answer_question(&self, id: &str, question: &str, answer: Answer) -> Result<QuestionView, RuntimeError> {
        let id = self.resolve_task(id)?;
        let task = self.task(&id.to_string())?;
        let what = format!("the question {question}");
        let q = task
            .questions
            .iter()
            .find(|q| q.id.to_string() == question)
            .ok_or_else(|| RuntimeError::NotFound(format!("task {} has no question {question}", id.short())))?;
        if q.kind == QuestionKind::Reply {
            return Err(RuntimeError::Invalid(
                "it is your turn in a conversation: send a message, or end the task".into(),
            ));
        }
        if !q.is_open() {
            return Err(RuntimeError::Conflict(format!("{what} is already answered")));
        }
        self.settle(id, q.clone(), answer, &what)
    }

    /// Record a person's answer to the open question `q` and let its run go on.
    fn settle(&self, id: TaskId, q: QuestionView, answer: Answer, what: &str) -> Result<QuestionView, RuntimeError> {
        // An answer that is not one is refused as such, whatever the task does.
        chosen(&q, &answer).map_err(RuntimeError::Invalid)?;
        let ctx = self.inner.task_ctx(id).ok_or_else(|| ended(id, what))?;
        let answer = match q.kind {
            QuestionKind::Limit => self.raise(&ctx, &q, answer)?,
            _ => answer,
        };
        let answered = self.inner.settle(&ctx, &q, answer, what)?;
        self.after_raise(&answered);
        Ok(answered)
    }

    /// A person's message to the foreman of a conversation: the answer to
    /// "your turn", or, while the foreman works, its next turn.
    pub fn message(&self, id: &str, message: SendMessage) -> Result<TaskView, RuntimeError> {
        let id = self.resolve_task(id)?;
        let text = message.text.trim().to_string();
        if text.is_empty() {
            return Err(RuntimeError::Invalid("the message is empty".into()));
        }
        let by = message.by.filter(|b| !b.trim().is_empty());
        let ctx = self.conversation(id)?;
        if ctx.end_requested.lock().unwrap().is_some() {
            return Err(RuntimeError::Conflict(format!("task {} is ending", id.short())));
        }
        let root = self
            .task(&id.to_string())?
            .runs
            .into_iter()
            .find(|r| r.parent.is_none());
        let open = self.open_reply(id)?;
        let waiter = open.as_ref().and_then(|q| ctx.waiters.lock().unwrap().remove(&q.id));
        match (open, waiter) {
            (Some(mut q), Some(waiter)) => {
                q.answer = Some(text.clone());
                q.answered_by = by.clone();
                q.answered_at = Some(Timestamp::now());
                // A failed save leaves the conversation waiting, not cancelled.
                if let Err(e) = self.inner.adapters.store.put_question(&q) {
                    ctx.waiters.lock().unwrap().insert(q.id, waiter);
                    return Err(e.into());
                }
                emit(
                    &self.inner,
                    &ctx,
                    Some(q.run),
                    ActivityKind::UserMessage {
                        text,
                        by,
                        queued: false,
                    },
                );
                let _ = waiter.send(q);
            }
            _ => {
                self.inner.queue(
                    &ctx,
                    SendMessage {
                        text: text.clone(),
                        by: by.clone(),
                    },
                    |m| self.inner.adapters.store.queue_message(id, m).map(|()| true),
                )?;
                emit(
                    &self.inner,
                    &ctx,
                    root.map(|r| r.id),
                    ActivityKind::UserMessage { text, by, queued: true },
                );
            }
        }
        self.task(&id.to_string())
    }

    /// End a conversation: now if it waits for your turn, else when the
    /// foreman's turn ends. The task ends SUCCEEDED.
    pub fn end(&self, id: &str, end: EndTask) -> Result<TaskView, RuntimeError> {
        let id = self.resolve_task(id)?;
        let by = end
            .by
            .filter(|b| !b.trim().is_empty())
            .unwrap_or_else(|| "a person".into());
        let ctx = self.conversation(id)?;
        // Ending a task that asks whether to go on is the answer to that.
        let asked = self.task(&id.to_string())?.questions.into_iter();
        if let Some(q) = asked.rev().find(|q| q.is_open() && q.kind.asks_to_go_on()) {
            let stop = Answer {
                answer: String::new(),
                choice: Some(STOP.into()),
                limit_usd: None,
                by: Some(by),
            };
            self.settle(id, q, stop, "whether to go on")?;
            return self.task(&id.to_string());
        }
        let open = self.open_reply(id)?;
        let waiter = open.as_ref().and_then(|q| ctx.waiters.lock().unwrap().remove(&q.id));
        match (open, waiter) {
            (Some(mut q), Some(waiter)) => {
                // Marks the task as ending, so no message is taken meanwhile.
                *ctx.end_requested.lock().unwrap() = Some(Some(by.clone()));
                q.answer = Some(String::new());
                q.answered_by = Some(by);
                q.answered_at = Some(Timestamp::now());
                // A failed save leaves the conversation waiting, not cancelled.
                if let Err(e) = self.inner.adapters.store.put_question(&q) {
                    *ctx.end_requested.lock().unwrap() = None;
                    ctx.waiters.lock().unwrap().insert(q.id, waiter);
                    return Err(e.into());
                }
                let _ = waiter.send(q);
            }
            _ => {
                *ctx.end_requested.lock().unwrap() = Some(Some(by));
                ctx.inbox_ready.notify_one();
            }
        }
        self.task(&id.to_string())
    }

    /// A live conversation task.
    fn conversation(&self, id: TaskId) -> Result<Arc<TaskCtx>, RuntimeError> {
        let task = self.task(&id.to_string())?;
        let root_ended = task.runs.iter().any(|r| r.parent.is_none() && r.state.is_final());
        if task.state.is_final() || root_ended {
            return Err(RuntimeError::Conflict(format!(
                "task {} already ended {}",
                id.short(),
                task.state
            )));
        }
        match self.inner.task_ctx(id) {
            Some(ctx) if ctx.conversation => Ok(ctx),
            Some(_) => Err(RuntimeError::Conflict(format!(
                "task {} is not a conversation: only tasks the foreman runs, started by hand or in a thread, are",
                id.short()
            ))),
            None => Err(RuntimeError::Conflict(format!(
                "task {} is not running in this ofrd yet; try again in a moment",
                id.short()
            ))),
        }
    }

    /// The task's open "your turn", if it waits for one.
    fn open_reply(&self, id: TaskId) -> Result<Option<QuestionView>, RuntimeError> {
        Ok(self
            .task(&id.to_string())?
            .questions
            .into_iter()
            .find(|q| q.is_open() && q.kind == QuestionKind::Reply))
    }

    /// A task by id, or by a unique prefix of its hex form.
    pub fn task(&self, id: &str) -> Result<TaskView, RuntimeError> {
        let id = self.resolve_task(id)?;
        self.inner
            .adapters
            .store
            .task(id)?
            .ok_or_else(|| RuntimeError::NotFound(format!("no task {id}")))
    }

    /// Tasks that match `filter`, newest first, with their runs and questions.
    /// Every sandbox of this ofrd, with the disk each holds, largest first.
    pub async fn sandboxes(&self) -> Result<Vec<ofr_types::SandboxView>, RuntimeError> {
        let mut list = self
            .inner
            .adapters
            .runner
            .sandboxes()
            .await
            .map_err(RuntimeError::Internal)?;
        list.sort_by_key(|s| std::cmp::Reverse(s.size_bytes));
        Ok(list)
    }

    pub fn tasks(&self, filter: &TaskFilter) -> Result<Vec<TaskView>, RuntimeError> {
        if let Some(f) = &filter.factory {
            self.factory(f)?;
        }
        Ok(self.inner.adapters.store.tasks(filter)?)
    }

    /// The full id of a task given its id or a unique prefix of its hex form.
    pub fn resolve_task(&self, id: &str) -> Result<TaskId, RuntimeError> {
        if let Ok(id) = id.parse::<TaskId>() {
            return Ok(id);
        }
        let prefix: String = id
            .chars()
            .filter(|c| *c != '-')
            .collect::<String>()
            .to_ascii_lowercase();
        if prefix.is_empty() || !prefix.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(RuntimeError::Invalid(format!("`{id}` is not a task id")));
        }
        let ids = self.inner.adapters.store.task_ids_with_prefix(&prefix)?;
        match ids.as_slice() {
            [one] => Ok(*one),
            [] => Err(RuntimeError::NotFound(format!("no task {id}"))),
            _ => Err(RuntimeError::Invalid(format!(
                "`{id}` matches {} tasks; give more of the id",
                ids.len()
            ))),
        }
    }

    /// Cancel a task and every run in it.
    pub fn cancel(&self, id: &str) -> Result<TaskView, RuntimeError> {
        let id = self.resolve_task(id)?;
        let ctx = self.inner.tasks.lock().unwrap().get(&id).cloned();
        match ctx {
            Some(ctx) => ctx.cancel.cancel(),
            None => {
                let task = self.task(&id.to_string())?;
                if task.state.is_final() {
                    return Err(RuntimeError::Conflict(format!(
                        "task {} already ended {}",
                        id.short(),
                        task.state
                    )));
                }
            }
        }
        self.task(&id.to_string())
    }

    /// Recorded activity after `after`, then live activity, for items matching `filter`.
    pub fn subscribe(&self, filter: ActivityFilter, after: u64) -> impl Stream<Item = Activity> + Send + use<> {
        let mut live = self.inner.bus.subscribe();
        let store = self.inner.adapters.store.clone();
        let shutdown = self.inner.shutdown.clone();
        async_stream(move |tx| async move {
            let mut last = after;
            loop {
                let page = match store.activity(&filter, last, 500) {
                    Ok(p) => p,
                    Err(e) => {
                        tracing::error!(error = %format!("{e:#}"), "could not read activity");
                        return;
                    }
                };
                if page.is_empty() {
                    break;
                }
                for a in page {
                    last = a.seq;
                    if tx.send(a).await.is_err() {
                        return;
                    }
                }
            }
            loop {
                let next = tokio::select! {
                    n = live.recv() => n,
                    _ = shutdown.cancelled() => return,
                };
                match next {
                    Ok(a) => {
                        if a.seq <= last || !filter.matches(&a) {
                            continue;
                        }
                        last = a.seq;
                        if tx.send(a).await.is_err() {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        // Catch up from the store, then carry on live.
                        loop {
                            let Ok(page) = store.activity(&filter, last, 500) else {
                                return;
                            };
                            if page.is_empty() {
                                break;
                            }
                            for a in page {
                                last = a.seq;
                                if tx.send(a).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            }
        })
    }
}

/// The root run's worker and where a blueprint is entered, for a target (§5.4).
pub(crate) fn plan(
    loaded: &LoadedFactory,
    target: &ofr_types::Target,
    prompt: &str,
) -> Result<(String, Option<Entry>), RuntimeError> {
    let f = &loaded.factory;
    let factory = loaded.view.name.as_str();
    let blueprint = f.manifest().blueprint.is_some();
    Ok(match (&target.worker, &target.stage) {
        (Some(_), Some(_)) => {
            return Err(RuntimeError::Invalid(
                "a target is a worker or a stage, not both (§5.4)".into(),
            ));
        }
        (_, Some(stage)) => {
            let Some(bp) = f.manifest().blueprint.as_ref() else {
                return Err(RuntimeError::Invalid(format!(
                    "stage `{stage}`: factory `{factory}` has no blueprint, so it has no stages (§5.4)"
                )));
            };
            // The worker driving the stage's scope enters it at that stage (ofr's choice).
            let Some(scope) = crate::blueprint::Scope::root(bp).containing(stage) else {
                return Err(RuntimeError::NotFound(format!(
                    "factory `{factory}` has no blueprint stage `{stage}`"
                )));
            };
            (
                scope.worker.to_string(),
                Some(Entry::At {
                    stage: stage.clone(),
                    inputs: prompt.to_string(),
                }),
            )
        }
        (Some(w), None) => {
            if !f.workers.contains_key(w) {
                return Err(RuntimeError::NotFound(format!(
                    "factory `{factory}` has no worker `{w}`; it has {}",
                    loaded.view.workers.join(", ")
                )));
            }
            // With a blueprint, the foreman's task is the blueprint (§5.3).
            let entry = (blueprint && *w == loaded.view.foreman).then(|| Entry::Start(prompt.to_string()));
            (w.clone(), entry)
        }
        (None, None) => (
            loaded.view.foreman.clone(),
            blueprint.then(|| Entry::Start(prompt.to_string())),
        ),
    })
}

#[allow(clippy::too_many_arguments)]
fn new_ctx(
    inner: &Inner,
    id: TaskId,
    factory: Arc<LoadedFactory>,
    projects: Vec<String>,
    launch_repos: Vec<ofr_ofs::ResolvedRepo>,
    root_spec: Option<RunSpec>,
    payload: Option<Value>,
    thread: Option<ofr_types::ThreadRef>,
    conversation: bool,
) -> Arc<TaskCtx> {
    let outbox = thread.and_then(|t| {
        let forges = factory.factory.manifest().code_forges.iter();
        let delivered = crate::follow::Delivered {
            task: id,
            factory: factory.view.name.clone(),
            projects: projects.clone(),
            forges: forges
                .filter_map(|name| inner.adapters.forges.get(&name.to_ascii_lowercase()).cloned())
                .collect(),
        };
        crate::conversation::Outbox::open(
            &inner.adapters.integrations,
            inner.secrets.clone(),
            inner.adapters.store.clone(),
            delivered,
            t,
        )
    });
    if let Some(o) = &outbox {
        let key = (o.thread.channel.clone(), o.thread.thread.clone());
        inner.threads.lock().unwrap().entry(key).or_default().push(id);
    }
    Arc::new(TaskCtx {
        outbox,
        id,
        factory,
        projects,
        cancel: CancellationToken::new(),
        sandboxes: Mutex::new(vec![]),
        secret_values: RwLock::new(HashSet::new()),
        waiters: Mutex::new(HashMap::new()),
        early: Mutex::new(HashMap::new()),
        position: Mutex::new((None, None)),
        launch_repos,
        root_spec,
        payload,
        replay: Mutex::new(None),
        journal_sandboxes: Mutex::new(vec![]),
        finished_sandboxes: Mutex::new(vec![]),
        asleep: tokio::sync::Mutex::new(HashSet::new()),
        opening: Mutex::new(HashMap::new()),
        active: AtomicUsize::new(0),
        places: Default::default(),
        spawned: Mutex::new(HashMap::new()),
        flow: Mutex::new(None),
        conversation,
        inbox: Mutex::new(vec![]),
        inbox_ready: tokio::sync::Notify::new(),
        last_active: Mutex::new(tokio::time::Instant::now()),
        unprompted: Mutex::new(vec![]),
        unprompted_ready: tokio::sync::Notify::new(),
        end_requested: Mutex::new(None),
        judge: None,
        files: vec![],
        trial: None,
        sealed: None,
        check: None,
        copying: Default::default(),
    })
}

/// A new context, as a benchmark trial when `trial` is set, and sealed when
/// `sealed` is.
fn as_test(
    ctx: Arc<TaskCtx>,
    trial: Option<crate::benchmarks::Trial>,
    sealed: Option<crate::sealed::Seal>,
) -> Arc<TaskCtx> {
    let mut ctx = Arc::into_inner(ctx).expect("a new context has one owner");
    ctx.trial = trial;
    ctx.sealed = sealed;
    Arc::new(ctx)
}

/// The context of a scorer's judge run for `id`: its own sandboxes, secrets
/// and cancellation, no journal, no thread, and the evidence in `files`.
pub(crate) fn judge_ctx(
    inner: &Inner,
    id: TaskId,
    factory: Arc<LoadedFactory>,
    projects: Vec<String>,
    labels: Vec<String>,
    files: Vec<(String, crate::deliverables::Evidence)>,
    check: Option<crate::sealed::Check>,
) -> Arc<TaskCtx> {
    let ctx = new_ctx(inner, id, factory, projects, vec![], None, None, None, false);
    let mut ctx = Arc::into_inner(ctx).expect("a new context has one owner");
    ctx.judge = Some(labels);
    ctx.sealed = crate::sealed::of_task(inner, id);
    ctx.files = files;
    ctx.check = check;
    Arc::new(ctx)
}

/// Whether a task is a conversation with the foreman: the foreman runs it, and
/// a person can reply, because it was started by hand or in a chat thread.
/// Tasks from schedules, webhooks and forge events end after their turn (ofr's choice).
fn is_conversation(loaded: &LoadedFactory, worker: &str, trigger: Option<&ofr_types::TriggerView>) -> bool {
    worker == loaded.view.foreman && trigger.is_none_or(|t| t.thread.is_some())
}

/// Run a task to its end, then record that and release its sandboxes.
fn spawn_flow(inner: &Arc<Inner>, ctx: Arc<TaskCtx>, root: RunView, entry: Option<Entry>, prompt: String) {
    let inner = inner.clone();
    let task = ctx.clone();
    let handle = tokio::spawn(async move {
        let finished = match entry {
            Some(entry) => crate::scope::run_task(&inner, &ctx, root, entry).await,
            None => {
                let spec = ctx.run_spec(&root.worker);
                if ctx.conversation {
                    match open_run(&inner, &ctx, root, &spec).await {
                        Err(run) => *run,
                        Ok(mut live) => {
                            let r = match send(&inner, &ctx, &mut live, &prompt).await {
                                Ok(_) => crate::chat::converse(&inner, &ctx, &mut live, None).await.map(|_| ()),
                                Err(stop) => Err(stop),
                            };
                            close_run(&inner, &ctx, live, r).await
                        }
                    }
                } else {
                    execute_run(&inner, &ctx, root, spec, &prompt).await
                }
            }
        };
        ctx.go_live();
        // Runs the flow did not reach, such as children a cut-off turn had
        // spawned, end with the task.
        if let Ok(Some(task)) = inner.adapters.store.task(ctx.id) {
            for mut run in task
                .runs
                .into_iter()
                .filter(|r| !r.state.is_final() && r.scorer.is_none())
            {
                run.state = RunState::Error;
                run.reason = Some(INTERRUPTED.into());
                run.finished_at = Some(Timestamp::now());
                put_state(&inner, &ctx, &run);
            }
        }
        if let Ok(Some(mut task)) = inner.adapters.store.task(ctx.id) {
            task.state = finished.state;
            task.finished_at = finished.finished_at;
            let _ = inner.adapters.store.put_task(&task);
        }
        let _ = inner.adapters.store.clear_messages(ctx.id);
        let _ = inner.adapters.store.unfollow_pull_requests(ctx.id);
        crate::scoring::task_ended(&inner, &ctx, &finished);
        ctx.cancel.cancel();
        if let Some(o) = &ctx.outbox {
            let key = (o.thread.channel.clone(), o.thread.thread.clone());
            let mut threads = inner.threads.lock().unwrap();
            if let Some(ids) = threads.get_mut(&key) {
                ids.retain(|id| *id != ctx.id);
                if ids.is_empty() {
                    threads.remove(&key);
                }
            }
        }
        release_sandboxes(&inner, &ctx).await;
        crate::sealed::finish(&inner, &ctx);
        inner.tasks.lock().unwrap().remove(&ctx.id);
        inner.lists_wake.notify_one();
        inner.prune_copies();
    });
    *task.flow.lock().unwrap() = Some(handle.abort_handle());
}

/// End a task that cannot be recovered, and every unfinished run in it, as ERROR.
fn end_unrecoverable(inner: &Arc<Inner>, id: TaskId, why: &str) {
    let store = &inner.adapters.store;
    let Ok(Some(mut task)) = store.task(id) else { return };
    let now = Timestamp::now();
    let reason = format!("could not continue after ofrd restarted: {why}");
    for mut run in task.runs.clone().into_iter().filter(|r| !r.state.is_final()) {
        run.state = RunState::Error;
        run.reason = Some(reason.clone());
        run.finished_at = Some(now);
        let _ = store.put_run(&run);
        let mut a = Activity {
            schema: ACTIVITY_SCHEMA,
            seq: 0,
            time: now,
            factory: task.factory.clone(),
            task: id,
            run: Some(run.id),
            kind: ActivityKind::RunState {
                worker: run.worker.clone(),
                state: run.state,
                parent: run.parent,
                reason: run.reason.clone(),
            },
        };
        let _lock = inner.activity_lock.lock().unwrap();
        if store.append_activity(&mut a).is_ok() {
            let _ = inner.bus.send(a);
        }
    }
    task.state = RunState::Error;
    task.finished_at = Some(now);
    let _ = store.put_task(&task);
    let _ = store.clear_messages(id);
    let _ = store.unfollow_pull_requests(id);
    if let Ok(steps) = journal(store.as_ref(), id) {
        let runner = inner.adapters.runner.clone();
        let ids = crate::journal::sandboxes(steps.iter().map(|(_, s)| s));
        tokio::spawn(async move {
            for sandbox in ids {
                let _ = runner.remove(&sandbox).await;
            }
        });
    }
}

/// How ofrd shows a factory.
/// Which of a question's answers a person chose, and the answer as the agent
/// reads it. Text that is one of the answers, such as a reply in Slack, chooses it.
fn chosen(q: &QuestionView, answer: &Answer) -> Result<(Option<String>, String), String> {
    let text = answer.answer.trim();
    let raises = q.kind == QuestionKind::Limit
        && (text.split_whitespace().next()).is_some_and(|w| w.eq_ignore_ascii_case(RAISE));
    let named = |c: &str| q.answers.iter().find(|a| a.to_lowercase() == c.trim().to_lowercase());
    match &answer.choice {
        Some(c) => {
            let choice = named(c).ok_or_else(|| match q.answers.as_slice() {
                [] => "this question takes free text, not a choice".to_string(),
                list => format!("`{c}` is not one of the answers: {}", list.join(", ")),
            })?;
            let full = match text {
                "" => choice.clone(),
                to if q.kind == QuestionKind::Limit => format!("{choice} {to}"),
                comment => format!("{choice}\n\n{comment}"),
            };
            Ok((Some(choice.clone()), full))
        }
        None if text.is_empty() => Err("the answer is empty".into()),
        // Whether to go on has no other answers.
        None if q.kind.asks_to_go_on() && !raises && named(text).is_none() => {
            Err(format!("`{text}` is not one of the answers: {}", q.answers.join(", ")))
        }
        None => Ok((named(text).cloned(), text.to_string())),
    }
}

fn ended(task: TaskId, what: &str) -> RuntimeError {
    RuntimeError::Conflict(format!(
        "task {} has ended, so {what} can no longer be answered",
        task.short()
    ))
}

/// The longest `Idempotency-Key` ofr keeps.
const MAX_KEY: usize = 200;

/// The caller's labels are kept with the task, so they stay small. A name
/// holds no `=`, which ends it in `GET /v1/tasks?label=name=value`.
fn check_labels(labels: &BTreeMap<String, String>) -> Result<(), String> {
    const COUNT: usize = 32;
    const NAME: usize = 64;
    const VALUE: usize = 512;
    if labels.len() > COUNT {
        return Err(format!("a task takes at most {COUNT} labels, not {}", labels.len()));
    }
    for (k, v) in labels {
        if k.trim().is_empty() || k.len() > NAME || k.contains('=') {
            return Err(format!(
                "`{k}` is not a label name: use 1 to {NAME} characters without `=`"
            ));
        }
        if v.len() > VALUE {
            return Err(format!("the label `{k}` is longer than {VALUE} characters"));
        }
    }
    Ok(())
}

/// Repositories requested at launch (§5.1): declared ones, or any on one of
/// the factory's codeForges.
pub(crate) fn launch_repos(
    f: &ofr_ofs::Factory,
    requested: &[RepoRequest],
) -> Result<Vec<ofr_ofs::ResolvedRepo>, RuntimeError> {
    let mut out = Vec::new();
    for r in requested {
        let repo = f
            .launch_repo(&r.owner, &r.name, r.code_forge.as_deref())
            .map_err(RuntimeError::Invalid)?;
        if !out.contains(&repo) {
            out.push(repo);
        }
    }
    Ok(out)
}

pub(crate) fn named(r: &ofr_ofs::ResolvedRepo) -> RepoRequest {
    RepoRequest {
        owner: r.owner.clone(),
        name: r.name.clone(),
        code_forge: Some(r.code_forge.clone().unwrap_or_else(|| DEFAULT_FORGE.into())),
    }
}

/// The repository of the GitHub event that started a task.
fn event_repo(trigger: Option<&ofr_types::TriggerView>, payload: Option<&Value>) -> Option<RepoRequest> {
    trigger.filter(|t| t.provider.as_deref() == Some("github"))?;
    let name = payload?["repository"]["full_name"].as_str()?;
    format!("github:{name}").parse().ok()
}

/// The projects a task is for: the repositories it was started with, and its
/// event's. Those its factory always works on are not: they are the same for
/// every task, so their secrets are the factory's.
pub(crate) fn projects(
    launch_repos: &[ofr_ofs::ResolvedRepo],
    trigger: Option<&ofr_types::TriggerView>,
    payload: Option<&Value>,
) -> Vec<String> {
    let all = launch_repos.iter().map(named).chain(event_repo(trigger, payload));
    let mut out: Vec<String> = all.map(|r| crate::secrets::project(&r)).collect();
    let mut seen = HashSet::new();
    out.retain(|p| seen.insert(p.clone()));
    out
}

/// The projects a recorded task is for, whose secrets its judges read too.
pub(crate) fn projects_of(inner: &Inner, task: &TaskView) -> Vec<String> {
    let recovery = inner.adapters.store.recovery(task.id).ok().flatten();
    let Some(r) = recovery.and_then(|v| serde_json::from_value::<Recovery>(v).ok()) else {
        return vec![];
    };
    projects(&r.launch_repos, task.trigger.as_ref(), r.payload.as_ref())
}

/// The repositories a new task works on, for `TaskView::repos`.
fn repos_of(loaded: &LoadedFactory, worker: &str, start: &Start) -> Vec<RepoRequest> {
    let from_event = event_repo(start.trigger.as_ref(), start.payload.as_ref());
    let own = match &start.root_spec {
        Some(s) => s.repositories.clone(),
        None => loaded.factory.worker_run_spec(worker).repositories,
    };
    let mut out: Vec<RepoRequest> = vec![];
    for r in start
        .launch_repos
        .iter()
        .map(named)
        .chain(from_event)
        .chain(own.iter().map(named))
    {
        let shown = |x: &RepoRequest| x.to_string().to_ascii_lowercase();
        if !out.iter().any(|x| shown(x) == shown(&r)) {
            out.push(r);
        }
    }
    out
}

pub(crate) fn view_of(factory: &ofr_ofs::Factory, path: String, added_at: Timestamp) -> FactoryView {
    let manifest = factory.manifest();
    FactoryView {
        name: manifest.name.clone(),
        path,
        description: manifest.description.clone(),
        workers: factory.workers.keys().cloned().collect(),
        foreman: factory.foreman().map(|w| w.name.clone()).unwrap_or_default(),
        has_blueprint: manifest.blueprint.is_some(),
        added_at,
        commit: None,
        tree: None,
        github: None,
    }
}

/// A task's journal, as steps.
fn journal(store: &dyn Store, task: TaskId) -> anyhow::Result<Vec<(RunId, Step)>> {
    store
        .steps(task)?
        .into_iter()
        .map(|(run, v)| Ok((run, serde_json::from_value(v)?)))
        .collect()
}

impl Inner {
    /// Where factory copies are kept.
    pub(crate) fn copies_dir(&self) -> PathBuf {
        self.adapters.store.blob_dir().join("factories")
    }

    /// Remove factory copies that no factory or task uses any more.
    pub(crate) fn prune_copies(&self) {
        if !self.recovered.load(Ordering::SeqCst) {
            return;
        }
        let _copies = self.copies.lock().unwrap();
        let mut used: HashSet<PathBuf> = self
            .factories
            .read()
            .unwrap()
            .values()
            .map(|f| f.factory.root.clone())
            .collect();
        used.extend(
            self.tasks
                .lock()
                .unwrap()
                .values()
                .map(|t| t.factory.factory.root.clone()),
        );
        // A task this ofrd no longer holds may still be unfinished in the
        // store, as when its last state could not be saved: the next start
        // recovers it from its copy. Unsure which are, nothing is removed.
        let Ok(unfinished) = self.adapters.store.unfinished_tasks() else {
            return;
        };
        for id in unfinished {
            match self.adapters.store.recovery(id) {
                Ok(Some(v)) => {
                    if let Ok(r) = serde_json::from_value::<crate::journal::Recovery>(v) {
                        used.insert(r.factory);
                    }
                }
                Ok(None) => {}
                Err(_) => return,
            }
        }
        let Ok(entries) = std::fs::read_dir(self.copies_dir()) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !used.contains(&path)
                && let Err(e) = std::fs::remove_dir_all(&path)
            {
                tracing::warn!(path = %path.display(), error = %e, "could not remove an unused factory copy");
            }
        }
    }
}

/// A stream fed by a task that sends into a channel.
fn async_stream<F, Fut>(f: F) -> impl Stream<Item = Activity> + Send + 'static
where
    F: FnOnce(tokio::sync::mpsc::Sender<Activity>) -> Fut,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let (tx, rx) = tokio::sync::mpsc::channel(256);
    tokio::spawn(f(tx));
    tokio_stream::wrappers::ReceiverStream::new(rx)
}

pub(crate) async fn release_sandboxes(inner: &Inner, ctx: &TaskCtx) {
    let sandboxes: Vec<_> = std::mem::take(&mut *ctx.sandboxes.lock().unwrap());
    let mut left: Vec<String> = std::mem::take(&mut *ctx.journal_sandboxes.lock().unwrap());
    for s in sandboxes {
        left.retain(|id| id != s.id());
        if let Err(e) = s.release().await {
            tracing::warn!(task = %ctx.id, error = %format!("{e:#}"), "could not release a sandbox");
        }
    }
    // Sandboxes from before a restart that this ofrd never attached.
    for id in left {
        if let Err(e) = inner.adapters.runner.remove(&id).await {
            tracing::warn!(task = %ctx.id, error = %format!("{e:#}"), "could not remove a sandbox");
        }
    }
}

/// Record an activity item, then broadcast it. Secret values are redacted.
pub(crate) fn emit(inner: &Inner, ctx: &TaskCtx, run: Option<RunId>, kind: ActivityKind) -> Option<u64> {
    // A replayed step was recorded and broadcast the first time.
    if ctx.replaying() {
        return None;
    }
    let kind = redact(kind, &ctx.secret_values.read().unwrap());
    let mut a = Activity {
        schema: ACTIVITY_SCHEMA,
        seq: 0,
        time: Timestamp::now(),
        factory: ctx.factory.view.name.clone(),
        task: ctx.id,
        run,
        kind,
    };
    let _guard = inner.activity_lock.lock().unwrap();
    if let Err(e) = inner.adapters.store.append_activity(&mut a) {
        tracing::error!(error = %format!("{e:#}"), "could not record activity");
        return None;
    }
    if let Some(o) = &ctx.outbox {
        o.on(&a.kind);
    }
    let seq = a.seq;
    let _ = inner.bus.send(a);
    Some(seq)
}

pub(crate) fn emit_state(inner: &Inner, ctx: &TaskCtx, run: &RunView) {
    emit(
        inner,
        ctx,
        Some(run.id),
        ActivityKind::RunState {
            worker: run.worker.clone(),
            state: run.state,
            parent: run.parent,
            reason: run.reason.clone(),
        },
    );
}

/// Replace every secret value in a text with `[redacted]`.
pub(crate) fn redact_text(text: &str, secrets: &HashSet<String>) -> String {
    // Very short values would redact ordinary text; they are not credentials.
    let secrets = secrets.iter().filter(|s| s.len() >= 6);
    secrets.fold(text.to_string(), |t, s| t.replace(s.as_str(), "[redacted]"))
}

/// Replace every secret value in an activity item's strings with `[redacted]`.
pub(crate) fn redact(kind: ActivityKind, secrets: &HashSet<String>) -> ActivityKind {
    // Very short values would redact ordinary text; they are not credentials.
    let secrets: Vec<&String> = secrets.iter().filter(|s| s.len() >= 6).collect();
    if secrets.is_empty() {
        return kind;
    }
    fn walk(v: &mut Value, secrets: &[&String]) {
        match v {
            Value::String(s) => {
                for secret in secrets {
                    if s.contains(secret.as_str()) {
                        *s = s.replace(secret.as_str(), "[redacted]");
                    }
                }
            }
            Value::Array(items) => items.iter_mut().for_each(|i| walk(i, secrets)),
            Value::Object(map) => map.values_mut().for_each(|i| walk(i, secrets)),
            _ => {}
        }
    }
    let Ok(mut value) = serde_json::to_value(&kind) else {
        return kind;
    };
    walk(&mut value, &secrets);
    serde_json::from_value(value).unwrap_or(kind)
}

/// Why a run did not succeed.
#[derive(Debug, Clone)]
pub(crate) struct Stop {
    pub state: RunState,
    pub reason: String,
    /// Trying again cannot help, so nobody is asked.
    pub last: bool,
}

impl Stop {
    pub fn error(reason: impl Into<String>) -> Self {
        Self {
            state: RunState::Error,
            reason: reason.into(),
            last: false,
        }
    }
    pub fn failed(reason: impl Into<String>) -> Self {
        Self {
            state: RunState::Failed,
            reason: reason.into(),
            last: false,
        }
    }
    pub fn cancelled() -> Self {
        Self {
            state: RunState::Cancelled,
            reason: "cancelled".into(),
            last: true,
        }
    }
}

/// A new run row of `task`, QUEUED.
pub(crate) fn new_run(task: TaskId, parent: Option<RunId>, worker: &str, stage: Option<&str>) -> RunView {
    RunView {
        id: RunId::new(),
        task,
        parent,
        worker: worker.to_string(),
        state: RunState::Queued,
        reason: None,
        created_at: Timestamp::now(),
        finished_at: None,
        result: None,
        cost_usd: None,
        stage: stage.map(String::from),
        scorer: None,
    }
}

/// Save a run's row, except while replaying, which leaves the rows as they are.
pub(crate) fn save_run(inner: &Inner, ctx: &TaskCtx, run: &RunView) {
    if !ctx.replaying() {
        let _ = inner.adapters.store.put_run(run);
    }
}

/// Save a run's row, say so on the activity stream, and keep the task's row in step.
pub(crate) fn put_state(inner: &Inner, ctx: &TaskCtx, run: &RunView) {
    // Replay leaves the rows as the earlier ofrd wrote them.
    if ctx.replaying() {
        return;
    }
    let _ = inner.adapters.store.put_run(run);
    emit_state(inner, ctx, run);
    refresh_task(inner, ctx);
}

/// The task's row shows its root run's state, BLOCKED while any of its runs
/// waits for a person, and its blueprint position.
pub(crate) fn refresh_task(inner: &Inner, ctx: &TaskCtx) {
    if ctx.replaying() || ctx.judge.is_some() {
        return;
    }
    let store = &inner.adapters.store;
    let Ok(Some(mut task)) = store.task(ctx.id) else { return };
    if task.state.is_final() {
        return;
    }
    let root = task.runs.iter().find(|r| r.parent.is_none()).map(|r| r.state);
    let waiting = task.runs.iter().any(|r| r.state == RunState::Blocked);
    task.state = match root {
        Some(s) if s.is_final() => s,
        _ if waiting => RunState::Blocked,
        Some(s) => s,
        None => task.state,
    };
    let (stage, display) = ctx.position.lock().unwrap().clone();
    task.stage = stage;
    task.stage_display = display;
    let _ = store.put_task(&task);
    if matches!(task.state, RunState::Blocked) || task.state.is_final() {
        inner.lists_wake.notify_one();
    }
}

/// Start a child run of the caller's task (`spawn_worker`, no blueprint) and wait for it.
pub(crate) async fn spawn_worker(
    inner: &Arc<Inner>,
    caller: &RunControl,
    worker: &str,
    prompt: &str,
) -> Result<RunView, String> {
    let ctx = inner
        .tasks
        .lock()
        .unwrap()
        .get(&caller.task)
        .cloned()
        .ok_or("the task has ended")?;
    let f = &ctx.factory.factory;
    let Some(target) = f.workers.get(worker) else {
        return Err(format!(
            "this factory has no worker `{worker}`; it has {}",
            ctx.factory.view.workers.join(", ")
        ));
    };
    // §5.2: omitted spawnableBy means only the foreman; [] means no one.
    let allowed = match &target.file.spawnable_by {
        None => caller.worker == ctx.factory.view.foreman,
        Some(list) => list.contains(&caller.worker),
    };
    if !allowed {
        let who = match &target.file.spawnable_by {
            None => format!("only the foreman `{}`", ctx.factory.view.foreman),
            Some(l) if l.is_empty() => "no worker".to_string(),
            Some(l) => l.join(", "),
        };
        return Err(format!(
            "`{}` may not spawn `{worker}`: its spawnableBy allows {who} (§5.2)",
            caller.worker
        ));
    }
    if prompt.trim().is_empty() {
        return Err("the prompt is empty".into());
    }
    let run = new_run(ctx.id, Some(caller.run), worker, None);
    inner.adapters.store.put_run(&run).map_err(|e| format!("{e:#}"))?;
    emit_state(inner, &ctx, &run);
    let spec = ctx.run_spec(worker);
    let _waiting = Spawned::new(&ctx, caller.run, run.id);
    let cut = ctx.cut_off(run.id);
    let lent = crate::places::Lent::new(&ctx, caller.run);
    let run = Box::pin(execute_run(inner, &ctx, run, spec, prompt)).await;
    lent.back(inner, &cut).await;
    Ok(run)
}

/// Notes a run an agent spawned, while its `spawn_worker` call waits for it.
struct Spawned<'a> {
    ctx: &'a TaskCtx,
    run: RunId,
}

impl<'a> Spawned<'a> {
    fn new(ctx: &'a TaskCtx, by: RunId, run: RunId) -> Self {
        // Cut off with the run that spawned the caller, too.
        let cut = ctx.cut_off(by).child_token();
        ctx.spawned.lock().unwrap().insert(run, (by, cut));
        Self { ctx, run }
    }
}

impl Drop for Spawned<'_> {
    fn drop(&mut self) {
        self.ctx.spawned.lock().unwrap().remove(&self.run);
        // The caller goes on from here, so its silence starts now.
        self.ctx.touch();
    }
}

/// Run one worker for one turn, to a final state. Never returns an error: failures are states.
pub(crate) async fn execute_run(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    run: RunView,
    spec: RunSpec,
    prompt: &str,
) -> RunView {
    match open_run(inner, ctx, run, &spec).await {
        Err(run) => *run,
        Ok(mut live) => {
            let r = send(inner, ctx, &mut live, prompt).await.map(|_| ());
            close_run(inner, ctx, live, r).await
        }
    }
}

/// A run whose harness session is open, or, after a restart, can be resumed.
pub(crate) struct Live {
    pub run: RunView,
    session: Option<Box<dyn Session>>,
    /// The sandbox and session to resume before the next turn.
    pub(crate) resume: Option<Resume>,
    /// Where the session lives, to resume it after its sandbox slept.
    pub(crate) home: Option<Resume>,
    pub point: Arc<Mutex<Point>>,
    /// What was said in the run so far, each message with the agent's reply,
    /// for a session that has to start over.
    said: Vec<(String, Option<String>)>,
    /// What the run's sessions before this one cost, and all of them so far.
    spent: Option<f64>,
    cost: Option<f64>,
    /// The session could not be resumed, so trying again starts over.
    lost: bool,
    /// What the harness was told it may spend, and `cost` when it was. The
    /// outer `None` before there was a session.
    budget: Option<(Option<f64>, f64)>,
    /// Its last turn ended because that was spent.
    over_budget: bool,
    /// The session has taken a message, so there is one to resume.
    used: bool,
}

impl Live {
    fn new(run: RunView) -> Self {
        Self {
            run,
            session: None,
            resume: None,
            home: None,
            point: Default::default(),
            said: vec![],
            spent: None,
            cost: None,
            lost: false,
            budget: None,
            over_budget: false,
            used: false,
        }
    }

    /// Note what a session that starts now may spend, and return it.
    fn start_budget(&mut self, inner: &Inner, ctx: &TaskCtx) -> Result<Option<f64>, Stop> {
        let budget = inner.budget(ctx)?;
        self.budget = Some((budget, self.cost.unwrap_or(0.0)));
        Ok(budget)
    }

    /// Whether the session may spend far more than the task has left, since
    /// other runs have spent or the limit was lowered: more than twice that.
    fn outdated_budget(&self, inner: &Inner, ctx: &TaskCtx) -> Result<bool, Stop> {
        let (Some(left), Some((given, at))) = (inner.budget(ctx)?, self.budget) else {
            return Ok(false);
        };
        Ok(given.is_none_or(|b| b - (self.cost.unwrap_or(0.0) - at) > 2.0 * left))
    }

    /// The run was cut off: end its session without waiting for it, and stop
    /// its sandbox, which ends whatever its agent still does there. Both stay
    /// to resume.
    async fn cut(&mut self, inner: &Inner, ctx: &TaskCtx) {
        self.session = None;
        close_endpoints(inner, self.run.id);
        let Some(home) = self.home.clone() else {
            // It never opened, so what it left is finished with.
            stop_finished_sandboxes(inner, ctx).await;
            return;
        };
        ctx.asleep.lock().await.remove(&home.sandbox);
        ctx.sandboxes.lock().unwrap().retain(|s| s.id() != home.sandbox);
        {
            let mut kept = ctx.journal_sandboxes.lock().unwrap();
            if !kept.contains(&home.sandbox) {
                kept.push(home.sandbox.clone());
            }
        }
        if let Err(e) = inner.adapters.runner.stop(&home.sandbox).await {
            tracing::warn!(task = %ctx.id, error = %format!("{e:#}"), "could not stop a sandbox");
        }
        self.resume = Some(home);
    }

    /// Take what the session says it has cost so far, on top of the ones before it.
    pub fn costs(&mut self, session: Option<f64>) {
        if let Some(cost) = session {
            self.cost = Some(self.spent.unwrap_or(0.0) + cost);
            self.run.cost_usd = self.cost;
        }
    }

    /// Whether the run's harness session is running.
    pub fn awake(&self) -> bool {
        self.session.is_some()
    }

    /// End the session and stop its sandbox, keeping both to resume on the
    /// next turn. Returns the sandbox's id.
    /// After a restart, before the session is resumed, its sandbox may still
    /// be running: it is stopped too.
    pub(crate) async fn sleep(&mut self, inner: &Inner, ctx: &TaskCtx) -> Option<String> {
        let home = self.park(inner, ctx).await?;
        if let Err(e) = inner.adapters.runner.stop(&home).await {
            tracing::warn!(task = %ctx.id, error = %format!("{e:#}"), "could not stop a sandbox");
        }
        Some(home)
    }

    /// End the session, keeping it to resume on the next turn, and treat the
    /// sandbox as one from the journal, so it is attached again (and started,
    /// if stopped) before it is used. Returns the sandbox's id, or `None`
    /// when the run has no session to resume.
    async fn park(&mut self, inner: &Inner, ctx: &TaskCtx) -> Option<String> {
        let home = self.home.clone()?;
        match self.session.take() {
            Some(session) => {
                session.close().await;
                close_endpoints(inner, self.run.id);
                ctx.sandboxes.lock().unwrap().retain(|s| s.id() != home.sandbox);
                // Removed with the task's other sandboxes if the task ends asleep.
                ctx.journal_sandboxes.lock().unwrap().push(home.sandbox.clone());
            }
            // Already among the journal's sandboxes, which the task removes when it ends.
            None if self.resume.is_some() => {}
            None => return None,
        }
        let id = home.sandbox.clone();
        self.resume = Some(home);
        Some(id)
    }

    /// If the task stopped this run's sandbox while it waited for a person,
    /// set the run up to resume: its next turn starts the sandbox again.
    pub(crate) async fn wake(&mut self, inner: &Inner, ctx: &TaskCtx) {
        let Some(home) = self.home.as_ref().map(|h| h.sandbox.clone()) else {
            return;
        };
        let mut asleep = ctx.asleep.lock().await;
        if asleep.remove(&home) {
            self.park(inner, ctx).await;
        }
    }
}

/// A run waiting for a person has been idle long enough: its sandbox
/// sleeps, with the sandboxes of the task's finished runs, and `notice` says
/// so. After a restart the session was never resumed: its sandbox stops, but
/// a sleep from before the restart is not announced again.
pub(crate) async fn sleep_idle(inner: &Inner, ctx: &TaskCtx, live: &mut Live, notice: &str) {
    let awake = live.awake();
    let own = live.sleep(inner, ctx).await;
    // The sandboxes of finished runs, such as a blueprint's stages, stop too.
    let finished = stop_finished_sandboxes(inner, ctx).await;
    // So do those of open runs between turns, such as the driver of the
    // blueprint whose stage waits, unless a turn somewhere is under way.
    let others = stop_waiting_sandboxes(inner, ctx).await;
    if own.is_some() || finished > 0 || others > 0 {
        tracing::info!(task = %ctx.id, sandbox = ?own, finished, others, "waiting for a person; its sandboxes sleep");
    }
    if awake {
        emit(
            inner,
            ctx,
            Some(live.run.id),
            ActivityKind::Notice {
                message: notice.to_string(),
            },
        );
    }
}

/// Stop the sandboxes of the task's other open runs, which are between
/// turns while the task waits for a person, and note them so each run's
/// next turn starts its own again. Nothing is stopped while any turn or
/// sandbox preparation is under way. Returns how many were stopped.
async fn stop_waiting_sandboxes(inner: &Inner, ctx: &TaskCtx) -> usize {
    let mut asleep = ctx.asleep.lock().await;
    if ctx.active.load(Ordering::SeqCst) > 0 {
        return 0;
    }
    let ids: Vec<String> = ctx
        .sandboxes
        .lock()
        .unwrap()
        .iter()
        .map(|s| s.id().to_string())
        .filter(|id| !asleep.contains(id))
        .collect();
    let stops = ids.iter().map(|id| inner.adapters.runner.stop(id));
    let results = futures::future::join_all(stops).await;
    let mut stopped = 0;
    for (id, r) in ids.into_iter().zip(results) {
        match r {
            Ok(()) => {
                asleep.insert(id);
                stopped += 1;
            }
            Err(e) => {
                tracing::warn!(task = %ctx.id, sandbox = %id, error = %format!("{e:#}"), "could not stop a waiting run's sandbox")
            }
        }
    }
    stopped
}

/// Stop the sandboxes of the task's runs that have finished, as when a
/// conversation sleeps, keeping them so the task removes them when it ends.
/// Nothing starts them again, so each is stopped once; one that could not
/// be is tried again the next time. Returns how many were stopped.
pub(crate) async fn stop_finished_sandboxes(inner: &Inner, ctx: &TaskCtx) -> usize {
    let ids = std::mem::take(&mut *ctx.finished_sandboxes.lock().unwrap());
    let stops = ids.iter().map(|id| inner.adapters.runner.stop(id));
    let results = futures::future::join_all(stops).await;
    let mut stopped = 0;
    for (id, r) in ids.into_iter().zip(results) {
        match r {
            Ok(()) => stopped += 1,
            Err(e) => {
                tracing::warn!(task = %ctx.id, sandbox = %id, error = %format!("{e:#}"), "could not stop a finished run's sandbox");
                finish_sandbox(ctx, id);
            }
        }
    }
    stopped
}

/// Note a finished run's sandbox, to stop when the conversation sleeps.
fn finish_sandbox(ctx: &TaskCtx, id: String) {
    let mut finished = ctx.finished_sandboxes.lock().unwrap();
    if !finished.contains(&id) {
        finished.push(id);
    }
}

/// Where a run's session lives, to resume it after a restart or a sleep.
#[derive(Clone)]
pub(crate) struct Resume {
    spec: RunSpec,
    sandbox: String,
    user: AgentUser,
    workdir: String,
}

/// A journal that does not match the task's course.
pub(crate) fn off_course(ctx: &TaskCtx, step: Option<Step>, expected: &str) -> Stop {
    ctx.go_live();
    Stop {
        last: true,
        ..Stop::error(format!(
            "could not continue after ofrd restarted: the journal has {step:?} where {expected} was expected"
        ))
    }
}

/// Prepare a run's sandbox and start its harness session. When that fails, a
/// person is asked whether to try again; if not, the run is in its final
/// state, which is returned.
pub(crate) async fn open_run(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    run: RunView,
    spec: &RunSpec,
) -> Result<Live, Box<RunView>> {
    let mut live = Live::new(run);
    let spec = match crate::sealed::spec(ctx, spec) {
        Ok((spec, left_out)) => {
            for kind in crate::sealed::notices(left_out) {
                emit(inner, ctx, Some(live.run.id), kind);
            }
            spec
        }
        Err(stop) => return Err(Box::new(close_run(inner, ctx, live, Err(stop)).await)),
    };
    let spec = &spec;
    loop {
        if let Err(stop) = crate::limits::may_spend(inner, ctx, &mut live).await {
            return Err(Box::new(close_run(inner, ctx, live, Err(stop)).await));
        }
        let Err(stop) = open(inner, ctx, &mut live, spec, true).await else {
            return Ok(live);
        };
        let stop = match try_again(inner, ctx, &mut live, &stop).await {
            Ok(Some(_)) => continue,
            Ok(None) => stop,
            Err(stop) => stop,
        };
        return Err(Box::new(close_run(inner, ctx, live, Err(stop)).await));
    }
}

/// Open a sandbox and session for the run, or, while replaying the journal,
/// take the one opened then, to resume before the next turn. `spend` is
/// whether a question about a spending limit may come first.
async fn open(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    live: &mut Live,
    spec: &RunSpec,
    spend: bool,
) -> Result<(), Stop> {
    // What an earlier session of the run cost stays; the new one counts from zero.
    live.spent = live.cost;
    let home = |sandbox: &str, user: &AgentUser, workdir: &str| Resume {
        spec: spec.clone(),
        sandbox: sandbox.to_string(),
        user: user.clone(),
        workdir: workdir.to_string(),
    };
    if ctx.replaying() {
        match ctx.next_step(live.run.id) {
            None => {}
            Some(Step::Opening) => {
                let stored = inner.adapters.store.task(ctx.id).ok().flatten();
                if let Some(run) = stored.and_then(|t| t.runs.into_iter().find(|r| r.id == live.run.id)) {
                    live.run = run;
                }
                return match ctx.next_step(live.run.id) {
                    Some(Step::Opened { sandbox, user, workdir }) => {
                        if !live.run.state.is_final() {
                            live.run.state = RunState::Inprogress;
                        }
                        let home = home(&sandbox, &user, &workdir);
                        live.resume = Some(home.clone());
                        live.home = Some(home);
                        Ok(())
                    }
                    Some(Step::OpenFailed { state, reason }) => Err(Stop {
                        state,
                        reason,
                        last: false,
                    }),
                    // Preparing the sandbox was cut off.
                    None => {
                        let stop = Stop::error(INTERRUPTED);
                        record_open_failed(inner, ctx, live.run.id, &stop);
                        Err(stop)
                    }
                    other => Err(off_course(ctx, other, "the sandbox")),
                };
            }
            other => return Err(off_course(ctx, other, "the run opening")),
        }
    }
    let _working = crate::places::work(inner, ctx, live, spend).await?;
    live.run.state = RunState::Inprogress;
    put_state(inner, ctx, &live.run);
    let id = live.run.id;
    let budget = live.start_budget(inner, ctx)?;
    record(inner, ctx, id, &Step::Opening);
    let cut_off = ctx.cut_off(id);
    let opened = {
        let _busy = Busy::new(ctx);
        tokio::select! {
            r = prepare(inner, ctx, &live.run, spec, live.point.clone(), budget) => r,
            _ = ctx.cancel.cancelled() => Err(Stop::cancelled()),
            _ = cut_off.cancelled() => Err(Stop::error(CUT_OFF)),
            _ = inner.interrupt.cancelled() => Err(Stop::error(INTERRUPTED)),
        }
    };
    // A sandbox created for a run that then failed to open is finished with
    // it. (After a restart it is not in the journal, and cleanup removes it.)
    let created = ctx.opening.lock().unwrap().remove(&id);
    match opened {
        Ok((session, opened)) => {
            record(inner, ctx, id, &opened);
            if let Step::Opened { sandbox, user, workdir } = &opened {
                live.home = Some(home(sandbox, user, workdir));
            }
            live.resume = None;
            live.session = Some(session);
            live.used = false;
            Ok(())
        }
        Err(stop) => {
            if let Some(id) = created {
                finish_sandbox(ctx, id);
            }
            record_open_failed(inner, ctx, id, &stop);
            Err(stop)
        }
    }
}

fn record_open_failed(inner: &Inner, ctx: &TaskCtx, run: RunId, stop: &Stop) {
    let step = Step::OpenFailed {
        state: stop.state,
        reason: stop.reason.clone(),
    };
    record(inner, ctx, run, &step);
}

/// Whether a run that was cut off or could not start asks a person whether to
/// try again. A run an agent spawned returns to that agent instead, and
/// judges and benchmark trials run without a person.
pub(crate) fn asks_again(ctx: &TaskCtx, run: &RunView) -> bool {
    ctx.judge.is_none() && ctx.trial.is_none() && (run.parent.is_none() || run.stage.is_some())
}

/// Ask a person whether a run stopped by `stop` tries again (ofr's choice: it
/// never does by itself). Returns the comment that came with "retry", or
/// `None` when the run ends as `stop` says.
async fn try_again(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    live: &mut Live,
    stop: &Stop,
) -> Result<Option<String>, Stop> {
    if stop.last || ctx.cancel.is_cancelled() {
        return Ok(None);
    }
    let id = live.run.id;
    let asked = ctx.next_step_is(id, |_| true);
    if !asked {
        ctx.go_live();
        // Nothing of the cut-off turn goes on while the person decides.
        end_spawned(inner, ctx, id).await;
        if asks_again(ctx, &live.run) {
            live.cut(inner, ctx).await;
        }
    }
    if !asks_again(ctx, &live.run) {
        return Ok(None);
    }
    let q = QuestionView {
        id: QuestionId::new(),
        task: ctx.id,
        run: id,
        kind: QuestionKind::Retry,
        stage: live.run.stage.clone().unwrap_or_default(),
        gate: None,
        prompt: stop.reason.clone(),
        outputs: None,
        note: None,
        opened_at: Timestamp::now(),
        answers: vec![RETRY.into(), STOP.into()],
        limit: None,
        proposal: None,
        answer: None,
        choice: None,
        answered_by: None,
        answered_at: None,
    };
    let answer = ask(inner, ctx, live, vec![q]).await?.remove(0);
    if answer.choice.as_deref() != Some(RETRY) {
        return Ok(None);
    }
    let text = answer.answer.unwrap_or_default();
    let comment = text.get(RETRY.len()..).unwrap_or_default().trim();
    Ok(Some(comment.to_string()))
}

/// End the runs that the agent of `run` spawned and still waits for, and
/// those they spawned: the turn that waited is over.
async fn end_spawned(inner: &Inner, ctx: &TaskCtx, run: RunId) {
    for (by, cut) in ctx.spawned.lock().unwrap().values() {
        if *by == run {
            cut.cancel();
        }
    }
    let running = || -> Vec<RunView> {
        let all = inner.adapters.store.task(ctx.id).ok().flatten().map(|t| t.runs);
        let all = all.unwrap_or_default();
        let mut from = vec![run];
        let mut found = vec![];
        while let Some(by) = from.pop() {
            for r in all.iter().filter(|r| r.parent == Some(by) && r.stage.is_none()) {
                from.push(r.id);
                if !r.state.is_final() {
                    found.push(r.clone());
                }
            }
        }
        found
    };
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    // Those this ofrd runs end by themselves; the rest ended with an earlier one.
    while tokio::time::Instant::now() < deadline {
        let left = running();
        let ours = |r: &RunView| ctx.spawned.lock().unwrap().contains_key(&r.id);
        if !left.iter().any(ours) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    for mut r in running() {
        r.state = RunState::Error;
        r.reason = Some(CUT_OFF.into());
        r.finished_at = Some(Timestamp::now());
        put_state(inner, ctx, &r);
    }
}

/// Send one message and wait for the turn to end. When the turn ends in an
/// error, its session dies or it is cut off, a person is asked whether to try
/// again: that is another turn in the same session, or, when the session or
/// its sandbox is gone, in a new one that starts over. If not, the run fails.
pub(crate) async fn send(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    live: &mut Live,
    message: &str,
) -> Result<HarnessOutcome, Stop> {
    let before = live.point.lock().unwrap().clone();
    let mut again: Option<Again> = None;
    loop {
        crate::limits::may_spend(inner, ctx, live).await?;
        let stop = match attempt(inner, ctx, live, message, again.as_ref()).await {
            Ok(outcome) => {
                live.said.push((message.to_string(), outcome.result.clone()));
                return Ok(outcome);
            }
            Err(stop) => stop,
        };
        // Nothing went wrong: it goes on once it may spend more.
        if std::mem::take(&mut live.over_budget) {
            if !ctx.replaying() {
                end_spawned(inner, ctx, live.run.id).await;
                live.park(inner, ctx).await;
            }
            *live.point.lock().unwrap() = before.clone();
            again = Some(Again {
                reason: "the spending limit was reached".into(),
                comment: String::new(),
            });
            continue;
        }
        // A person already said to try again, and there was nothing to resume.
        if let Some(a) = &mut again
            && (live.lost || ctx.next_step_is(live.run.id, |s| matches!(s, Step::Opening)))
        {
            a.reason = stop.reason;
            continue;
        }
        let Some(comment) = try_again(inner, ctx, live, &stop).await? else {
            return Err(stop);
        };
        // What the agent did through the control server in that turn does not
        // count: it does it again.
        *live.point.lock().unwrap() = before.clone();
        again = Some(Again {
            reason: stop.reason,
            comment,
        });
    }
}

/// A person said to try a turn again.
struct Again {
    /// Why it stopped.
    reason: String,
    /// What the person added, or nothing.
    comment: String,
}

impl Again {
    /// The message for the session that was cut off: it may have taken the
    /// message already, and done part of the work.
    fn resumed(&self, message: &str) -> String {
        format!(
            "Your last turn stopped before it ended ({}). Your files and what you did are as you left them. \
             Go on from there: check what is done, and finish the rest. Tools you called to end the turn, such \
             as `finish_stage`, do not count until you call them again.{}\n\nThe message you were working on:\n\n{message}",
            self.reason,
            self.added()
        )
    }

    /// The message for a session that starts over, with what was said before.
    /// `kept` is whether it does in the sandbox the earlier one worked in.
    fn anew(&self, said: &[(String, Option<String>)], message: &str, kept: bool) -> String {
        let mut text = match (kept, said.is_empty()) {
            (false, true) => return format!("{message}{}", self.added()),
            (false, false) => {
                "You are picking up work whose earlier session and files are lost: this is a new sandbox."
            }
            (true, _) => {
                "You are picking up work whose earlier session is lost. Its files are still here, so check what \
                 is done before you go on."
            }
        }
        .to_string();
        if !said.is_empty() {
            text.push_str(" This was said so far:\n");
        }
        for (message, reply) in said {
            let reply = reply.as_deref().unwrap_or("(no reply)");
            text.push_str(&format!("\n--- message ---\n{message}\n--- your reply ---\n{reply}\n"));
        }
        text.push_str(&format!("\n--- now ---{}\n{message}", self.added()));
        text
    }

    fn added(&self) -> String {
        match self.comment.as_str() {
            "" => String::new(),
            c => format!("\n\nThe person who told you to try again adds:\n{c}"),
        }
    }
}

/// One turn, or its replay. An error it ends with fails it.
async fn attempt(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    live: &mut Live,
    message: &str,
    again: Option<&Again>,
) -> Result<HarnessOutcome, Stop> {
    let mut text = match again {
        Some(a) => a.resumed(message),
        None => message.to_string(),
    };
    if let Some(a) = again {
        if ctx.next_step_is(live.run.id, |s| matches!(s, Step::Opening)) {
            // The journal shows a run that started over. Its message was sent
            // then, or the turn is still to come, in the sandbox it shows.
            let before = live.home.as_ref().map(|h| h.sandbox.clone());
            start_over(inner, ctx, live, false).await?;
            let kept = before == live.home.as_ref().map(|h| h.sandbox.clone());
            text = a.anew(&live.said, message, kept);
        } else if !ctx.next_step_is(live.run.id, |_| true) {
            ctx.go_live();
            let kept = match &live.home {
                Some(home) => inner
                    .adapters
                    .runner
                    .exists(&home.sandbox)
                    .await
                    .map_err(|e| Stop::error(format!("could not look for the run's sandbox: {e:#}")))?,
                None => false,
            };
            if !kept || live.lost {
                start_over(inner, ctx, live, kept).await?;
                text = a.anew(&live.said, message, kept);
            }
        }
    }
    let ended = if ctx.replaying() {
        match ctx.next_step(live.run.id) {
            None => None,
            Some(Step::TurnStarted) => match ctx.next_step(live.run.id) {
                Some(Step::TurnEnded {
                    result,
                    is_error,
                    cost_usd,
                    over_budget,
                    finished,
                    opened,
                    ended,
                }) => {
                    // What the agent did through the control server, again.
                    let mut p = live.point.lock().unwrap();
                    p.ended = ended;
                    for (gate, note) in opened {
                        p.answered.remove(&gate);
                        p.open.push(gate.clone());
                        p.opened.push((gate, note));
                    }
                    p.finished = finished;
                    Some(Ok(HarnessOutcome {
                        result,
                        is_error,
                        cost_usd,
                        over_budget,
                    }))
                }
                Some(Step::TurnFailed { state, reason }) => Some(Err(Stop {
                    state,
                    reason,
                    last: false,
                })),
                // The turn was cut off.
                None => {
                    let stop = Stop::error(INTERRUPTED);
                    record(
                        inner,
                        ctx,
                        live.run.id,
                        &Step::TurnFailed {
                            state: stop.state,
                            reason: stop.reason.clone(),
                        },
                    );
                    Some(Err(stop))
                }
                other => Some(Err(off_course(ctx, other, "the end of a turn"))),
            },
            other => Some(Err(off_course(ctx, other, "a turn"))),
        }
    } else {
        None
    };
    let outcome = match ended {
        Some(r) => r,
        None => {
            // A turn that is tried again was looked at before it started over.
            let _working = crate::places::work(inner, ctx, live, again.is_none()).await?;
            record(inner, ctx, live.run.id, &Step::TurnStarted);
            let cut_off = ctx.cut_off(live.run.id);
            let r = {
                let _busy = Busy::new(ctx);
                let id = live.run.id;
                tokio::select! {
                    r = turn(inner, ctx, live, &text) => r,
                    _ = ctx.cancel.cancelled() => Err(Stop::cancelled()),
                    _ = cut_off.cancelled() => Err(Stop::error(CUT_OFF)),
                    _ = inner.interrupt.cancelled() => Err(Stop::error(INTERRUPTED)),
                    silent = silence(inner, ctx, id) => Err(Stop::error(format!(
                        "no output from the agent for {}, so its turn was stopped",
                        period(silent)
                    ))),
                }
            };
            let step = match &r {
                Ok(o) => {
                    let p = live.point.lock().unwrap();
                    Step::TurnEnded {
                        result: o.result.clone(),
                        is_error: o.is_error,
                        cost_usd: o.cost_usd,
                        over_budget: o.over_budget,
                        finished: p.finished.clone(),
                        opened: p.opened.clone(),
                        ended: p.ended.clone(),
                    }
                }
                Err(stop) => Step::TurnFailed {
                    state: stop.state,
                    reason: stop.reason.clone(),
                },
            };
            record(inner, ctx, live.run.id, &step);
            r
        }
    }?;
    live.run.result = outcome.result.clone();
    live.costs(outcome.cost_usd);
    save_run(inner, ctx, &live.run);
    live.over_budget = outcome.over_budget;
    if outcome.is_error {
        let said = outcome.result.as_deref().map(str::trim).filter(|r| !r.is_empty());
        return Err(Stop::failed(match said {
            Some(r) => format!("the harness reported an error: {}", tail(r, 1000)),
            None => "the harness reported an error".into(),
        }));
    }
    Ok(outcome)
}

/// Open a new session for a run whose own is gone: in its sandbox when that is
/// `kept`, otherwise in a new one.
async fn start_over(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, live: &mut Live, kept: bool) -> Result<(), Stop> {
    let Some(home) = live.home.clone() else {
        return Err(Stop::failed("the run has no sandbox to start over from"));
    };
    // When this fails, the next attempt finds out again what is gone.
    live.lost = false;
    if !kept {
        return open(inner, ctx, live, &home.spec, false).await;
    }
    let _working = crate::places::work(inner, ctx, live, false).await?;
    live.spent = live.cost;
    live.resume = None;
    let budget = live.start_budget(inner, ctx)?;
    let id = live.run.id;
    record(inner, ctx, id, &Step::Opening);
    let session = {
        let _busy = Busy::new(ctx);
        tokio::select! {
            r = attach(inner, ctx, &live.run, home.clone(), live.point.clone(), budget, false) => r,
            _ = ctx.cancel.cancelled() => Err(Stop::cancelled()),
            _ = inner.interrupt.cancelled() => Err(Stop::error(INTERRUPTED)),
        }
    };
    match session {
        Ok(session) => {
            live.session = Some(session);
            live.used = false;
            let opened = Step::Opened {
                sandbox: home.sandbox,
                user: home.user,
                workdir: home.workdir,
            };
            record(inner, ctx, id, &opened);
            Ok(())
        }
        Err(stop) => {
            record_open_failed(inner, ctx, id, &stop);
            Err(stop)
        }
    }
}

/// Resolves once no agent of the task has written anything for
/// `turn_silence`, unless `run` waits for one it spawned.
async fn silence(inner: &Inner, ctx: &TaskCtx, run: RunId) -> std::time::Duration {
    let Some(limit) = inner.config.turn_silence else {
        return std::future::pending().await;
    };
    let mut since = tokio::time::Instant::now();
    loop {
        let at = ctx.idle_at(since, limit);
        if at > tokio::time::Instant::now() {
            tokio::time::sleep_until(at).await;
        } else if ctx.waits_for_spawned(run) {
            since = tokio::time::Instant::now();
        } else {
            return limit;
        }
    }
}

/// A period as a person says it.
fn period(d: std::time::Duration) -> String {
    let (n, unit) = match d.as_secs() {
        s if s >= 3600 && s % 3600 == 0 => (s / 3600, "hour"),
        s if s >= 60 && s % 60 == 0 => (s / 60, "minute"),
        s => (s, "second"),
    };
    format!("{n} {unit}{}", if n == 1 { "" } else { "s" })
}

/// One turn in the run's session, resuming the session first after a restart.
async fn turn(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, live: &mut Live, message: &str) -> Result<HarnessOutcome, Stop> {
    live.wake(inner, ctx).await;
    if live.session.is_some() && live.used && live.outdated_budget(inner, ctx)? {
        // The harness takes a new budget only when it starts.
        live.park(inner, ctx).await;
    }
    if live.session.is_none()
        && let Some(r) = live.resume.take()
    {
        let budget = live.start_budget(inner, ctx)?;
        live.session = Some(attach(inner, ctx, &live.run, r, live.point.clone(), budget, true).await?);
    }
    let Some(session) = live.session.as_mut() else {
        return Err(Stop::failed("the harness session is closed"));
    };
    // Turns the agent took by itself before this one are older than its
    // reply; their activity is already recorded.
    ctx.unprompted.lock().unwrap().retain(|(run, _)| *run != live.run.id);
    let outcome = session.send(message).await.map_err(|e| {
        live.lost = e.is::<SessionLost>();
        Stop::failed(format!("{e:#}"))
    })?;
    live.used = true;
    Ok(outcome)
}

/// End a run's session and set its final state.
pub(crate) async fn close_run(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    mut live: Live,
    outcome: Result<(), Stop>,
) -> RunView {
    // Stopped while the task waited: read as one from the journal.
    live.wake(inner, ctx).await;
    // Its sandbox is no longer needed until the task ends; an idle
    // conversation stops it. After a restart, so is a replayed run's.
    if let Some(home) = &live.home {
        finish_sandbox(ctx, home.sandbox.clone());
    }
    // A run that ended before the restart keeps the row it ended with.
    if ctx.replaying()
        && let Ok(Some(task)) = inner.adapters.store.task(ctx.id)
        && let Some(stored) = task
            .runs
            .into_iter()
            .find(|r| r.id == live.run.id && r.state.is_final())
    {
        return stored;
    }
    close_endpoints(inner, live.run.id);
    let interrupted = matches!(&outcome, Err(stop) if stop.reason == INTERRUPTED);
    if let Some(session) = live.session.take() {
        // A cut-off turn is not waited for: removing its sandbox ends it.
        if interrupted {
            drop(session);
        } else {
            session.close().await;
        }
    }
    // What the run changed in its repositories, for scorers to judge (§5.7).
    let judged = ctx.trial.is_some() || !ctx.factory.factory.scorers.is_empty();
    if !interrupted && ctx.judge.is_none() && judged {
        // Diffs kept when a stage finished stay when the sandbox can't be read.
        if let Some(diffs) = run_diffs(inner, ctx, live.diff_target()).await {
            crate::scoring::save_diffs(inner, live.run.id, &diffs);
        }
    }
    let run = &mut live.run;
    match outcome {
        Ok(()) => run.state = RunState::Succeeded,
        Err(stop) => {
            run.state = stop.state;
            run.reason = Some(stop.reason);
        }
    }
    if ctx.cancel.is_cancelled() && run.state != RunState::Succeeded {
        // A task cancelled while this run was finishing still reads as cancelled.
        run.state = RunState::Cancelled;
        run.reason = Some("cancelled".into());
    }
    run.finished_at = Some(Timestamp::now());
    put_state(inner, ctx, run);
    crate::scoring::run_ended(inner, ctx, &live.run);
    live.run
}

/// The diff of each repository checked out in a run's sandbox, from the
/// commit it was checked out at to what is there now, untracked files
/// included, as `(directory name, diff)`. `None` when the sandbox could not
/// be read, as when it is gone.
pub(crate) async fn run_diffs(
    inner: &Inner,
    ctx: &TaskCtx,
    target: Option<DiffTarget>,
) -> Option<Vec<(String, String)>> {
    let home = target?;
    let sandbox = ctx
        .sandboxes
        .lock()
        .unwrap()
        .iter()
        .find(|s| s.id() == home.sandbox)
        .cloned();
    let sandbox = match sandbox {
        Some(s) => s,
        // A sandbox from before a restart that no turn has resumed: attached
        // only to read the diff, so without the run's egress proxy. It stays
        // among the journal's sandboxes, which the task removes when it ends.
        None if ctx.journal_sandboxes.lock().unwrap().contains(&home.sandbox) => {
            let network = SandboxNetwork {
                egress: None,
                host_services: vec![],
            };
            match inner.adapters.runner.attach(&home.sandbox, network).await {
                Ok(s) => s,
                Err(e) => {
                    tracing::warn!(run = %home.run, error = %e, "could not attach a run's sandbox to read its diff");
                    return None;
                }
            }
        }
        None => return None,
    };
    let mut out = vec![];
    for (path, commit) in crate::scoring::checkouts(inner, ctx.id, home.run) {
        // A scratch index, so the agent's own index is left as it was.
        let script = format!(
            "export GIT_INDEX_FILE=\"$(mktemp -u)\"; git read-tree HEAD >/dev/null 2>&1 && git add -A . >/dev/null 2>&1 && \
             git diff --cached --no-color --no-ext-diff {commit} 2>/dev/null; rm -f \"$GIT_INDEX_FILE\"",
            commit = shell_word(&commit)
        );
        let options = ExecOptions {
            user: Some(home.user.clone()),
            workdir: Some(path.clone()),
            env: vec![],
        };
        match sandbox.exec(&["sh".into(), "-c".into(), script], &options).await {
            Ok(o) => {
                let name = path.rsplit('/').next().unwrap_or(&path).to_string();
                out.push((name, o.output));
            }
            Err(e) => {
                tracing::warn!(run = %home.run, error = %format!("{e:#}"), "could not read a run's diff");
                return None;
            }
        }
    }
    Some(out)
}

/// Where a run's repositories are, for `run_diffs`.
pub(crate) struct DiffTarget {
    run: RunId,
    sandbox: String,
    user: String,
}

impl Live {
    pub(crate) fn diff_target(&self) -> Option<DiffTarget> {
        self.home.as_ref().map(|h| DiffTarget {
            run: self.run.id,
            sandbox: h.sandbox.clone(),
            user: h.user.name.clone(),
        })
    }
}

/// `s` as one word for `sh`.
pub(crate) fn shell_word(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

/// Put questions to a person and wait until every one is answered. The run is
/// BLOCKED meanwhile.
pub(crate) async fn ask(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    live: &mut Live,
    questions: Vec<QuestionView>,
) -> Result<Vec<QuestionView>, Stop> {
    let mut questions = questions;
    let mut fresh = true;
    if ctx.replaying() {
        match ctx.next_step(live.run.id) {
            None => {}
            Some(Step::Asked { questions: asked }) => {
                // The questions as first asked, with any answer given since.
                let stored = inner.adapters.store.task(ctx.id).ok().flatten().map(|t| t.questions);
                questions = asked
                    .into_iter()
                    .map(|q| stored.iter().flatten().find(|s| s.id == q.id).cloned().unwrap_or(q))
                    .collect();
                fresh = false;
            }
            other => return Err(off_course(ctx, other, "questions")),
        }
    }
    if questions.iter().all(|q| q.answer.is_some()) && !fresh {
        live.run.state = RunState::Inprogress;
        save_run(inner, ctx, &live.run);
        return Ok(questions);
    }
    if fresh {
        record(
            inner,
            ctx,
            live.run.id,
            &Step::Asked {
                questions: questions.clone(),
            },
        );
    }
    let mut waiting = vec![];
    for q in questions.iter().filter(|q| q.answer.is_none()) {
        let early = ctx.early.lock().unwrap().remove(&q.id);
        let rx = early.unwrap_or_else(|| {
            let (tx, rx) = tokio::sync::oneshot::channel();
            ctx.waiters.lock().unwrap().insert(q.id, tx);
            rx
        });
        waiting.push(rx);
        if !fresh {
            continue;
        }
        inner
            .adapters
            .store
            .put_question(q)
            .map_err(|e| Stop::failed(format!("{e:#}")))?;
        let kind = match &q.gate {
            Some(gate) => ActivityKind::GateOpened {
                question: q.id,
                stage: q.stage.clone(),
                gate: gate.clone(),
                prompt: q.prompt.clone(),
                outputs: q.outputs.clone().unwrap_or_default(),
                note: q.note.clone(),
                answers: q.answers.clone().into(),
            },
            None if q.kind == QuestionKind::Retry => ActivityKind::RetryAsked {
                question: q.id,
                stage: q.stage.clone(),
                reason: q.prompt.clone(),
            },
            None if q.kind == QuestionKind::Limit && q.limit.is_some() => ActivityKind::LimitReached {
                question: q.id,
                stage: q.stage.clone(),
                reason: q.prompt.clone(),
                limit: q.limit.unwrap(),
            },
            None => ActivityKind::DecisionAsked {
                question: q.id,
                stage: q.stage.clone(),
                prompt: q.prompt.clone(),
            },
        };
        emit(inner, ctx, Some(live.run.id), kind);
    }
    live.run.state = RunState::Blocked;
    put_state(inner, ctx, &live.run);
    ctx.places.release();
    // Waiting for a person: whatever follows is live.
    ctx.go_live();
    // Like a conversation, a run waiting for answers sleeps when idle; the
    // turn that takes the answers wakes it.
    let mut waiting = futures::future::join_all(waiting);
    let since = tokio::time::Instant::now();
    let mut sleep_at = since + inner.config.conversation_sleep;
    let mut slept = false;
    // Nobody saying whether to go on ends the run after a while.
    let end = questions.iter().find(|q| q.kind.asks_to_go_on()).cloned();
    let end_at = tokio::time::Instant::now()
        + end.as_ref().map_or(inner.config.conversation_end, |q| {
            let waited = Timestamp::now().duration_since(q.opened_at).unsigned_abs();
            inner.config.conversation_end.saturating_sub(waited)
        });
    let mut ended = end.is_none();
    let answers = loop {
        tokio::select! {
            r = &mut waiting => break r,
            _ = tokio::time::sleep_until(end_at), if !ended => {
                ended = true;
                if let Some(q) = &end {
                    let stop = Answer {
                        answer: String::new(),
                        choice: Some(STOP.into()),
                        limit_usd: None,
                        by: Some(crate::chat::IDLE.into()),
                    };
                    // Unless an answer is already on its way.
                    if let Err(e) = inner.settle(ctx, q, stop, "whether to go on") {
                        tracing::debug!(task = %ctx.id, error = %e, "the question was answered just before");
                    }
                }
            }
            _ = ctx.cancel.cancelled() => {
                let mut w = ctx.waiters.lock().unwrap();
                for q in &questions {
                    w.remove(&q.id);
                }
                return Err(Stop::cancelled());
            }
            _ = tokio::time::sleep_until(sleep_at), if !slept => {
                // An agent that still works in the background keeps it awake.
                sleep_at = ctx.idle_at(since, inner.config.conversation_sleep);
                if sleep_at > tokio::time::Instant::now() {
                    continue;
                }
                slept = true;
                sleep_idle(
                    inner,
                    ctx,
                    live,
                    "nobody has answered or worked for a while, so the sandbox sleeps, with the finished runs' sandboxes; the answer wakes it",
                )
                .await;
            }
        }
    };
    let mut got: Vec<QuestionView> = answers.into_iter().filter_map(Result::ok).collect();
    if got.len() != questions.iter().filter(|q| q.answer.is_none()).count() {
        return Err(Stop::cancelled());
    }
    let answers = questions
        .into_iter()
        .map(|q| match got.iter().position(|a| a.id == q.id) {
            Some(i) => got.remove(i),
            None => q,
        })
        .collect();
    live.run.state = RunState::Inprogress;
    put_state(inner, ctx, &live.run);
    Ok(answers)
}

/// The run's credentials and MCP servers: what both starting and resuming a
/// session need.
/// A secret a run cannot start without.
async fn required_secret(inner: &Inner, ctx: &TaskCtx, name: &str, what: &str) -> Result<String, Stop> {
    let value = inner.secrets.get(ctx.reads(), name).await;
    value.map_err(|e| unreadable(name, e))?.ok_or_else(|| {
        Stop::error(format!(
            "{what} `{name}` has no value; set it with `ofr secret set {name}`, in the app, or where ofrd reads \
             secrets (its environment, or the secret store ofrd.toml names), and try again"
        ))
    })
}

fn unreadable(name: &str, e: anyhow::Error) -> Stop {
    Stop::error(format!("could not read the secret `{name}`: {e:#}"))
}

struct Creds {
    harness: Arc<dyn Harness>,
    /// The run's secrets, for the sandbox's environment.
    env: Vec<(String, String)>,
    auth: HarnessAuthValue,
    mcp_servers: Map<String, Value>,
}

async fn creds(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, run: &RunView, spec: &RunSpec) -> Result<Creds, Stop> {
    let a = &inner.adapters;
    let harness = a.harnesses.get(&spec.harness.kind).cloned().ok_or_else(|| {
        Stop::error(format!(
            "harness `{}` is not installed in ofrd; installed: {}",
            spec.harness.kind,
            {
                let mut k: Vec<_> = a.harnesses.keys().cloned().collect();
                k.sort();
                k.join(", ")
            }
        ))
    })?;
    // Secrets (§5.1): only the names the run spec lists reach the sandbox.
    let mut env = vec![];
    let mut values: HashMap<String, String> = HashMap::new();
    for name in &spec.secrets {
        let value = required_secret(inner, ctx, name, "secret").await?;
        values.insert(name.clone(), value.clone());
        env.push((name.clone(), value));
    }
    let auth = match &spec.harness.auth {
        Some(auth) if auth.source == AuthSource::Secret => {
            let name = auth.secret_name.clone().unwrap_or_default();
            let value = required_secret(inner, ctx, &name, "the harness's auth secret").await?;
            ctx.secret_values.write().unwrap().insert(value.clone());
            HarnessAuthValue::Secret(value)
        }
        _ => {
            // From one level: a project's token is not mixed with the API
            // key everyone uses, which claude would prefer.
            let mut login = inner
                .secrets
                .of_one_level(ctx.reads(), &harness.login_secrets(&spec.harness))
                .await
                .map_err(|e| unreadable(&e.name, e.why))?;
            for n in harness.login_settings() {
                let value = inner.secrets.get(ctx.reads(), &n).await;
                let value = value.map_err(|e| unreadable(&n, e))?;
                if let Some(v) = value {
                    login.push((n, v));
                }
            }
            ctx.secret_values
                .write()
                .unwrap()
                .extend(login.iter().map(|(_, v)| v.clone()));
            HarnessAuthValue::Environment(login)
        }
    };
    ctx.secret_values.write().unwrap().extend(values.values().cloned());
    let mcp_servers = expand_mcp(&spec.mcp_servers, &values).map_err(Stop::error)?;
    if mcp_servers.contains_key(CONTROL_SERVER_NAME) {
        emit(
            inner,
            ctx,
            Some(run.id),
            ActivityKind::Notice {
                message: format!(
                    "the MCP server `{CONTROL_SERVER_NAME}` is reserved for ofr's control server, which replaces it in this run"
                ),
            },
        );
    }
    Ok(Creds {
        harness,
        env,
        auth,
        mcp_servers,
    })
}

/// The run's network: its policy (§5.1), when it has one, and ofr's control server.
///
/// Platform egress (ofr's choice, after Warp's always-allowed list): the hosts
/// the harness declares, the hosts of the forges the run's repositories are on,
/// and the hosts of its URL MCP servers. ofr's control server is reached
/// directly, never through the policy.
fn sandbox_network(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, run: &RunView, spec: &RunSpec, c: &Creds) -> SandboxNetwork {
    let host_services = vec![inner.control.addr];
    let Some(policy) = &spec.network_policy else {
        return SandboxNetwork {
            egress: None,
            host_services,
        };
    };
    let mut platform = c.harness.hosts(&spec.harness, &c.auth);
    if let Some(p) = &spec.cloud_providers {
        platform.extend(crate::identity::run_identity(p, &run.id.short()).hosts);
    }
    let mut repos = spec.repositories.clone();
    repos.extend(ctx.launch_repos.iter().cloned());
    for r in &repos {
        let name = r.code_forge.as_deref().unwrap_or(DEFAULT_FORGE).to_ascii_lowercase();
        if let Some(forge) = inner.adapters.forges.get(&name) {
            platform.extend(forge.hosts());
        }
    }
    platform.extend(
        c.mcp_servers
            .values()
            .filter_map(|s| s.get("url").and_then(Value::as_str))
            .filter_map(crate::egress::url_host),
    );
    let weak = inner.me.clone();
    let task = ctx.clone();
    let run_id = run.id;
    let egress = Egress::new(EgressPolicy::new(policy, platform), move |host| {
        if let Some(inner) = weak.upgrade() {
            emit(
                &inner,
                &task,
                Some(run_id),
                ActivityKind::EgressBlocked { host: host.to_string() },
            );
        }
    });
    SandboxNetwork {
        egress: Some(egress),
        host_services,
    }
}

/// Close a run's control endpoint and stop refreshing its identity tokens.
fn close_endpoints(inner: &Inner, run: RunId) {
    inner.control.close(run);
    for helpers in [&inner.refreshers, &inner.answering] {
        if let Some(h) = helpers.lock().unwrap().remove(&run) {
            h.abort();
        }
    }
}

/// Write a run's cloud identity files and keep its tokens fresh until the
/// run's endpoints close (ofr's choice: refreshed at half their lifetime, as
/// Kubernetes refreshes projected service-account tokens).
async fn start_identity(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    run: &RunView,
    providers: &ofr_ofs::model::CloudProviders,
    sandbox: Arc<dyn Sandbox>,
    user: &AgentUser,
) -> Result<(), Stop> {
    let Some(issuer) = inner.issuer.clone() else {
        return Err(Stop::error(
            "this run asks for cloud identity, and ofrd has no OIDC issuer",
        ));
    };
    let id = crate::identity::run_identity(providers, &run.id.short());
    let claims = crate::identity::RunClaims {
        factory: ctx.factory.view.name.clone(),
        worker: run.worker.clone(),
        task: ctx.id.to_string(),
        run: run.id.to_string(),
    };
    let owner = user.name.clone();
    for (path, contents) in &id.files {
        sandbox
            .write_file(path, contents.as_bytes(), 0o600, Some(&owner))
            .await
            .map_err(|e| Stop::error(format!("could not write {path}: {e:#}")))?;
    }
    let write_tokens = {
        let sandbox = sandbox.clone();
        let tokens = id.tokens.clone();
        move || {
            let sandbox = sandbox.clone();
            let tokens = tokens.clone();
            let issuer = issuer.clone();
            let claims = claims.clone();
            let owner = owner.clone();
            async move {
                for t in &tokens {
                    let token = issuer.token(&claims, &t.audience)?;
                    sandbox
                        .write_file(&t.path, token.as_bytes(), 0o600, Some(&owner))
                        .await?;
                }
                anyhow::Ok(())
            }
        }
    };
    write_tokens()
        .await
        .map_err(|e| Stop::error(format!("could not write the run's identity token: {e:#}")))?;
    let run_id = run.id;
    let refresh = tokio::spawn(async move {
        loop {
            tokio::time::sleep(crate::identity::TOKEN_LIFETIME / 2).await;
            if let Err(e) = write_tokens().await {
                tracing::warn!(run = %run_id, error = %format!("{e:#}"), "could not refresh a run's identity token");
            }
        }
    });
    if let Some(old) = inner.refreshers.lock().unwrap().insert(run.id, refresh) {
        old.abort();
    }
    Ok(())
}

/// Reattach a run's sandbox, as after a restart, and `resume` its harness
/// session or start a new one there.
async fn attach(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    run: &RunView,
    r: Resume,
    point: Arc<Mutex<Point>>,
    budget: Option<f64>,
    resume: bool,
) -> Result<Box<dyn Session>, Stop> {
    let c = creds(inner, ctx, run, &r.spec).await?;
    let network = sandbox_network(inner, ctx, run, &r.spec, &c);
    let sandbox = inner
        .adapters
        .runner
        .attach(&r.sandbox, network)
        .await
        .map_err(|e| Stop::error(format!("could not resume the run's sandbox: {e}")))?;
    ctx.journal_sandboxes.lock().unwrap().retain(|id| id != sandbox.id());
    ctx.sandboxes.lock().unwrap().push(sandbox.clone());
    // The sandbox was created with the secrets as they were then.
    let env = c.env.clone();
    let sandbox = Arc::new(WithEnv { sandbox, env });
    start_session(
        inner, ctx, run, &r.spec, c, sandbox, r.user, r.workdir, point, budget, resume,
    )
    .await
}

/// The sandbox, setup commands and harness session of a run, and the journal
/// step that says where the session lives.
async fn prepare(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    run: &RunView,
    spec: &RunSpec,
    point: Arc<Mutex<Point>>,
    budget: Option<f64>,
) -> Result<(Box<dyn Session>, Step), Stop> {
    let a = &inner.adapters;
    let run_id = run.id;
    let say = |kind: ActivityKind| {
        emit(inner, ctx, Some(run_id), kind);
    };
    let notice = |message: String| say(ActivityKind::Notice { message });

    // What this phase cannot provide yet fails closed, or is said out loud.
    let c = creds(inner, ctx, run, spec).await?;
    if spec.cloud_providers.is_some() {
        let ok = inner
            .issuer
            .as_ref()
            .and_then(|i| i.url())
            .is_some_and(|u| u.starts_with("https://"));
        if !ok {
            return Err(Stop::error(
                "this run asks for cloud identity (cloudProviders), and ofrd has no HTTPS issuer URL: \
                 set ingress_listen and an https:// ingress_url in ofrd.toml (see docs/cloud-identity.md)",
            ));
        }
    }
    // The forge for each repository the run spec lists (§5.1).
    let mut checkouts: Vec<Checkout> = vec![];
    let mut repos = spec.repositories.clone();
    for r in &ctx.launch_repos {
        if !repos.contains(r) {
            repos.push(r.clone());
        }
    }
    for r in &repos {
        let forge_name = r.code_forge.as_deref().unwrap_or(DEFAULT_FORGE).to_ascii_lowercase();
        let forge = a.forges.get(&forge_name).cloned().ok_or_else(|| {
            Stop::error(format!(
                "repository `{}/{}` is on the code forge `{forge_name}`, which is not installed in ofrd; installed: {}",
                r.owner,
                r.name,
                {
                    let mut k: Vec<_> = a.forges.keys().cloned().collect();
                    k.sort();
                    k.join(", ")
                }
            ))
        })?;
        checkouts.push(Checkout {
            owner: r.owner.clone(),
            name: r.name.clone(),
            forge,
            commit: ctx.pin(r),
        });
    }

    let compares = crate::rounds::compares(ctx, &run.worker);

    // The sandbox.
    let (runner_name, runner_spec) = match &spec.runner {
        Some(r) => (r.name.clone(), r.spec.clone()),
        None => (
            "default".to_string(),
            RunnerFile {
                description: None,
                setup_commands: vec![],
                instance_shape: None,
                capabilities: None,
                platform: Some(Platform {
                    os: Some(Os::Linux),
                    arch: None,
                    linux: Some(LinuxPlatform {
                        docker_image: inner.config.default_image.clone(),
                        registry_credential_secret_name: None,
                    }),
                    mac: None,
                }),
            },
        ),
    };
    let request = SandboxRequest {
        task: ctx.id,
        run: run.id,
        runner: runner_name.clone(),
        shape: runner_spec
            .instance_shape
            .clone()
            .unwrap_or_else(|| inner.config.default_shape.clone()),
        spec: runner_spec.clone(),
        env: {
            let mut env = c.env.clone();
            if let Some(p) = &spec.cloud_providers {
                env.extend(crate::identity::run_identity(p, &run.id.short()).env);
            }
            if compares {
                env.extend(crate::rounds::patience());
            }
            env
        },
        mounts: {
            let mut m = c.harness.mounts();
            for Checkout { forge, .. } in &checkouts {
                for mount in forge.mounts() {
                    if !m.contains(&mount) {
                        m.push(mount);
                    }
                }
            }
            if ctx.sealed.is_some() && (ctx.judge.is_none() || ctx.check.is_some()) {
                let mount = crate::sealed::mount(inner, ctx);
                let mut mount =
                    mount.map_err(|e| Stop::error(format!("could not make a sealed task's folder: {e:#}")))?;
                mount.read_only = ctx.judge.is_some();
                m.push(mount);
            }
            m
        },
        network: sandbox_network(inner, ctx, run, spec, &c),
        registry_credentials: match runner_spec
            .platform
            .as_ref()
            .and_then(|p| p.linux.as_ref())
            .and_then(|l| l.registry_credential_secret_name.as_deref())
        {
            Some(name) => {
                let value = required_secret(inner, ctx, name, "the runner's registry credential").await?;
                ctx.secret_values.write().unwrap().insert(value.clone());
                Some(value)
            }
            None => None,
        },
    };
    let sandbox = a.runner.create(request, &notice).await.map_err(Stop::error)?;
    ctx.sandboxes.lock().unwrap().push(sandbox.clone());
    ctx.opening.lock().unwrap().insert(run_id, sandbox.id().to_string());
    say(ActivityKind::SandboxReady {
        runner: runner_name,
        image: sandbox.image().to_string(),
    });

    let user = sandbox
        .agent_user()
        .await
        .map_err(|e| Stop::error(format!("could not prepare the agent user: {e:#}")))?;

    // The event that started the task, for the agent to read (Warp's envelope).
    if let Some(payload) = &ctx.payload {
        let body = serde_json::to_vec_pretty(payload).unwrap_or_default();
        sandbox
            .write_file(EVENT_PAYLOAD, &body, 0o644, Some(&user.name))
            .await
            .map_err(|e| Stop::error(format!("could not write the event payload: {e:#}")))?;
    }
    for (path, body) in &ctx.files {
        let body = body.read().map_err(|e| Stop::error(format!("{e:#}")))?;
        sandbox
            .write_file(path, &body, 0o644, Some(&user.name))
            .await
            .map_err(|e| Stop::error(format!("could not write {path}: {e:#}")))?;
    }

    if ctx.sealed.is_some() && ctx.judge.is_none() {
        crate::sealed::install(sandbox.as_ref()).await?;
    }
    if let Some(check) = &ctx.check {
        check.run(sandbox.as_ref(), &user).await?;
    }
    crate::rounds::provide(inner, ctx, run, sandbox.as_ref(), &user).await?;
    // Repositories, before setup commands, so setup can use them (Warp's order).
    let paths = checkout(ctx, &inner.secrets, sandbox.as_ref(), &user, &checkouts, &say).await?;
    // Where setup commands and the agent start: inside the repository when the
    // run has exactly one, as Warp works from the repository root; otherwise
    // the workspace that holds them (ofr's choice; the spec is silent).
    let workdir = match paths.as_slice() {
        [only] => only.clone(),
        _ => sandbox.workspace().to_string(),
    };

    // Setup commands, in order, before the agent starts (§5.5).
    for command in runner_spec.setup_commands.iter().flatten() {
        let options = ExecOptions {
            workdir: Some(workdir.clone()),
            ..ExecOptions::default()
        };
        let out = sandbox
            .exec(&["sh".into(), "-c".into(), command.clone()], &options)
            .await
            .map_err(|e| Stop::error(format!("setup command `{command}` could not run: {e:#}")))?;
        say(ActivityKind::SetupCommand {
            command: command.clone(),
            exit_code: out.exit_code,
            output: tail(&out.output, 4000),
        });
        if out.exit_code != 0 {
            return Err(Stop::error(format!(
                "setup command `{command}` exited with {}",
                out.exit_code
            )));
        }
    }

    let opened = Step::Opened {
        sandbox: sandbox.id().to_string(),
        user: user.clone(),
        workdir: workdir.clone(),
    };
    let session = start_session(inner, ctx, run, spec, c, sandbox, user, workdir, point, budget, false).await?;
    Ok((session, opened))
}

/// Open the run's control endpoint and start, or resume, its harness session.
#[allow(clippy::too_many_arguments)]
async fn start_session(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    run: &RunView,
    spec: &RunSpec,
    c: Creds,
    sandbox: Arc<dyn Sandbox>,
    user: AgentUser,
    workdir: String,
    point: Arc<Mutex<Point>>,
    budget: Option<f64>,
    resume: bool,
) -> Result<Box<dyn Session>, Stop> {
    let run_id = run.id;
    if let Some(p) = &spec.cloud_providers {
        start_identity(inner, ctx, run, p, sandbox.clone(), &user).await?;
    }
    let mut mcp_servers = c.mcp_servers;
    // The control server, under its reserved name.
    let entry = inner.control.open(
        inner.me.clone(),
        RunControl {
            task: ctx.id,
            run: run.id,
            worker: run.worker.clone(),
            blueprint: ctx.factory.factory.manifest().blueprint.is_some(),
            conversation: ctx.conversation && run.parent.is_none(),
            // A sealed task's pull requests are on no forge.
            follows: ctx.sealed.is_none(),
            lists: crate::lists::repo_for(ctx).is_some(),
            proposes: (ctx.factory.factory.manifest().blueprint.as_ref()).is_some_and(|b| b.plans_tasks(&run.worker)),
            labels: ctx.judge.clone(),
            place: crate::deliverables::Place {
                sandbox: sandbox.clone(),
                user: user.name.clone(),
                workdir: workdir.clone(),
            },
            point,
        },
    );
    mcp_servers.insert(CONTROL_SERVER_NAME.into(), entry);

    if crate::rounds::compares(ctx, &run.worker) {
        let answering = crate::rounds::serve(inner.clone(), ctx.clone(), run.id, sandbox.clone(), user.name.clone());
        let old = inner.answering.lock().unwrap().insert(run.id, tokio::spawn(answering));
        if let Some(old) = old {
            old.abort();
        }
    }
    let blob = raw_log(&inner.adapters.store.blob_dir(), run.id);
    let task = ctx.clone();
    let raw = move |line: &str| {
        task.touch();
        if let Some(f) = &blob {
            let _ = writeln!(f.lock().unwrap(), "{line}");
        }
    };
    let weak = inner.me.clone();
    let task = ctx.clone();
    let emit_kind = move |kind: ActivityKind| {
        if let Some(inner) = weak.upgrade() {
            emit(&inner, &task, Some(run_id), kind);
        }
    };
    let task = ctx.clone();
    let unprompted = move |outcome: HarnessOutcome| {
        task.unprompted.lock().unwrap().push((run_id, outcome));
        task.unprompted_ready.notify_one();
    };
    let session = HarnessSession {
        run: run.id,
        spec: spec.clone(),
        factory_root: ctx.factory.factory.root.clone(),
        sandbox,
        user,
        workdir,
        mcp_servers,
        auth: c.auth,
        resume,
        budget_usd: budget,
        emit: Arc::new(emit_kind),
        unprompted: Arc::new(unprompted),
        raw: Arc::new(raw),
    };
    c.harness
        .start(session)
        .await
        .map_err(|e| Stop::failed(format!("{e:#}")))
}

fn raw_log(dir: &std::path::Path, run: RunId) -> Option<Mutex<std::fs::File>> {
    let dir: PathBuf = dir.join("runs").join(run.to_string());
    std::fs::create_dir_all(&dir).ok()?;
    let file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join("harness.jsonl"))
        .ok()?;
    Some(Mutex::new(file))
}

/// A repository to clone into a run's workspace, at `commit` when a
/// benchmark task pins one.
struct Checkout {
    owner: String,
    name: String,
    forge: Arc<dyn Forge>,
    commit: Option<String>,
}

/// The forge a repository is on when the factory names none (ofr's choice).
pub(crate) const DEFAULT_FORGE: &str = "github";

/// Clone each repository's default branch into the workspace, as the agent
/// user (§5.1), and return where each went. Nothing else: branches, pushes and
/// pull requests are the agents' business.
async fn checkout(
    ctx: &TaskCtx,
    secrets: &SecretValues,
    sandbox: &dyn Sandbox,
    user: &AgentUser,
    repos: &[Checkout],
    say: &impl Fn(ActivityKind),
) -> Result<Vec<String>, Stop> {
    if repos.is_empty() {
        return Ok(vec![]);
    }
    let workspace = sandbox.workspace().to_string();
    let as_agent = |env: Vec<(String, String)>| ExecOptions {
        user: Some(user.name.clone()),
        workdir: Some(workspace.clone()),
        env,
    };
    let names: Vec<String> = repos.iter().map(|c| format!("{}/{}", c.owner, c.name)).collect();
    let git = sandbox
        .exec(&["sh".into(), "-c".into(), "command -v git".into()], &as_agent(vec![]))
        .await
        .map_err(|e| Stop::error(format!("could not look for git in the sandbox: {e:#}")))?;
    if git.exit_code != 0 {
        return Err(Stop::error(format!(
            "the sandbox image has no git, which ofr needs to check out {}; use a runner image with git",
            names.join(", ")
        )));
    }
    let mut paths = Vec::new();
    for Checkout {
        owner,
        name,
        forge,
        commit,
    } in repos
    {
        let repo = format!("{owner}/{name}");
        // Two repositories with one name each get `<owner>-<name>`.
        let shared = repos.iter().filter(|c| c.name == *name).count() > 1;
        let dir = if shared {
            format!("{}-{name}", owner.replace('/', "-"))
        } else {
            name.clone()
        };
        let path = format!("{workspace}/{dir}");
        let token = match forge.token_secret() {
            Some(s) => secrets.get(ctx.reads(), s).await.map_err(|e| unreadable(s, e))?,
            None => None,
        };
        ctx.secret_values
            .write()
            .unwrap()
            .extend(forge.secret_values(token.as_deref()));
        let hidden = |why: &str| {
            // The run's reason is kept on its row too, so redact it here.
            let mut why = why.trim().to_string();
            for secret in ctx.secret_values.read().unwrap().iter().filter(|s| s.len() >= 6) {
                why = why.replace(secret.as_str(), "[redacted]");
            }
            Stop::error(format!("could not check out {repo}: {}", tail(&why, 2000)))
        };
        // A sealed task works on its own copy, which starts at the commit.
        let (url, env, commit) = if ctx.sealed.is_some() {
            let repo = (owner.as_str(), name.as_str());
            let token = token.as_deref();
            let copy = crate::sealed::copy(ctx, sandbox, user, forge.as_ref(), repo, commit.as_deref(), token);
            (copy.await.map_err(|why| hidden(&why))?, vec![], &None)
        } else {
            (forge.clone_url(owner, name), forge.clone_env(token.as_deref()), commit)
        };
        let argv: Vec<String> = ["git", "clone", "--quiet", "--", &url, &path]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let out = sandbox
            .exec(&argv, &as_agent(env))
            .await
            .map_err(|e| Stop::error(format!("could not check out {repo}: {e:#}")))?;
        if out.exit_code != 0 {
            return Err(hidden(&out.output));
        }
        // A benchmark task's pinned commit (§5.8), fetched when the default
        // branch does not reach it.
        if let Some(commit) = commit {
            let c = shell_word(commit);
            let script = format!(
                "git checkout --quiet {c} 2>/dev/null || {{ git fetch --quiet origin {c} && git checkout --quiet {c}; }}"
            );
            let options = ExecOptions {
                workdir: Some(path.clone()),
                ..as_agent(forge.clone_env(token.as_deref()))
            };
            let out = sandbox
                .exec(&["sh".into(), "-c".into(), script], &options)
                .await
                .map_err(|e| Stop::error(format!("could not check out {repo} at {commit}: {e:#}")))?;
            if out.exit_code != 0 {
                return Err(Stop::error(format!(
                    "could not check out {repo} at {commit}, the commit the benchmark task pins: {}",
                    tail(out.output.trim(), 2000)
                )));
            }
        }
        let head = sandbox
            .exec(
                &[
                    "git".into(),
                    "-C".into(),
                    path.clone(),
                    "rev-parse".into(),
                    "--short".into(),
                    "HEAD".into(),
                ],
                &as_agent(vec![]),
            )
            .await
            .map(|o| o.output.trim().to_string())
            .unwrap_or_default();
        say(ActivityKind::RepoCheckedOut {
            repo,
            path: path.clone(),
            commit: head,
        });
        paths.push(path);
    }
    Ok(paths)
}

pub(crate) fn tail(s: &str, max: usize) -> String {
    let s = s.trim_end();
    if s.len() <= max {
        return s.to_string();
    }
    let mut start = s.len() - max;
    while !s.is_char_boundary(start) {
        start += 1;
    }
    format!("…{}", &s[start..])
}

/// `${NAME}` expansion in MCP `env` and `headers`, limited to the run's declared
/// secrets (ofr's choice; Claude Code's .mcp.json expands the same way).
pub(crate) fn expand_mcp(
    servers: &Map<String, Value>,
    secrets: &HashMap<String, String>,
) -> Result<Map<String, Value>, String> {
    let mut out = servers.clone();
    for (server, entry) in out.iter_mut() {
        let Value::Object(entry) = entry else { continue };
        for field in ["env", "headers"] {
            let Some(Value::Object(map)) = entry.get_mut(field) else {
                continue;
            };
            for (key, value) in map.iter_mut() {
                let Value::String(s) = value else { continue };
                *s = expand(s, secrets).map_err(|name| {
                    format!(
                        "MCP server `{server}` uses ${{{name}}} in {field}.{key}, which is not one of this run's secrets"
                    )
                })?;
            }
        }
    }
    Ok(out)
}

fn expand(s: &str, secrets: &HashMap<String, String>) -> Result<String, String> {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find("${") {
        out.push_str(&rest[..i]);
        let after = &rest[i + 2..];
        let Some(end) = after.find('}') else {
            out.push_str(&rest[i..]);
            return Ok(out);
        };
        let name = &after[..end];
        match secrets.get(name) {
            Some(v) => out.push_str(v),
            None => return Err(name.to_string()),
        }
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Where a factory's enabled Slack triggers claim the same events as another
/// factory's, one message per clash. One Slack app serves every factory, so
/// an event in a channel must go to one factory only (ofr's choice).
fn slack_conflicts(
    name: &str,
    factory: &ofr_ofs::Factory,
    triggers: &HashMap<String, Vec<ofr_ofs::model::Trigger>>,
    others: &HashMap<String, Arc<LoadedFactory>>,
) -> Vec<String> {
    fn claims<'a>(
        f: &'a ofr_ofs::Factory,
        triggers: &'a HashMap<String, Vec<ofr_ofs::model::Trigger>>,
    ) -> impl Iterator<
        Item = (
            &'a String,
            &'a ofr_ofs::model::Trigger,
            (&'static str, crate::triggers::Channels),
        ),
    > {
        f.automations
            .iter()
            .filter(|(_, a)| a.file.enabled)
            .flat_map(move |(n, _)| triggers.get(n).into_iter().flatten().map(move |t| (n, t)))
            .filter_map(|(n, t)| crate::triggers::slack_claim(t).map(|c| (n, t, c)))
    }
    let where_ = |c: &crate::triggers::Channels| match c {
        crate::triggers::Channels::Every => "every channel".to_string(),
        crate::triggers::Channels::Only(ids) => ids.iter().cloned().collect::<Vec<_>>().join(", "),
    };
    let mut out = vec![];
    for (other_name, other) in others.iter().filter(|(n, _)| n.as_str() != name) {
        for (mine, _, c) in claims(factory, triggers) {
            for (theirs, _, d) in claims(&other.factory, &other.triggers) {
                if crate::triggers::claims_overlap(&c, &d) {
                    out.push(format!(
                        "automations/{mine}: Slack {} in {} clash with factory `{other_name}`'s automation `{theirs}` ({}); give each factory its own channels",
                        c.0,
                        where_(&c.1),
                        where_(&d.1),
                    ));
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use ofr_types::Target;
    use serde_json::json;

    #[test]
    fn expands_only_declared_secrets() {
        let secrets = HashMap::from([("TOKEN".to_string(), "s3cret".to_string())]);
        let servers = json!({
            "a": {"url": "https://x", "headers": {"Authorization": "Bearer ${TOKEN}"}},
            "b": {"command": "x", "env": {"K": "plain"}}
        });
        let Value::Object(servers) = servers else {
            unreachable!()
        };
        let out = expand_mcp(&servers, &secrets).unwrap();
        assert_eq!(out["a"]["headers"]["Authorization"], "Bearer s3cret");
        assert_eq!(out["b"]["env"]["K"], "plain");

        let bad = json!({"a": {"command": "x", "env": {"K": "${OTHER}"}}});
        let Value::Object(bad) = bad else { unreachable!() };
        assert!(expand_mcp(&bad, &secrets).unwrap_err().contains("${OTHER}"));
    }

    #[test]
    fn redacts_secret_values() {
        let secrets = HashSet::from(["hunter2-long".to_string()]);
        let kind = ActivityKind::Message {
            text: "the key is hunter2-long.".into(),
            agent: None,
        };
        assert_eq!(
            redact(kind, &secrets),
            ActivityKind::Message {
                text: "the key is [redacted].".into(),
                agent: None,
            }
        );
    }

    #[test]
    fn tails_long_output() {
        assert_eq!(tail("abc\n", 10), "abc");
        assert_eq!(tail("abcdef", 3), "…def");
    }

    #[test]
    fn target_display() {
        assert_eq!(Target::default().to_string(), "the foreman");
    }
}
