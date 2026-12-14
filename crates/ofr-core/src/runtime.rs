//! The Runtime: factories, manual triggers, tasks, runs and the activity stream.

use std::collections::{HashMap, HashSet};
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock, Weak};

use futures::Stream;
use jiff::Timestamp;
use ofr_ofs::RunSpec;
use ofr_ofs::model::{AuthSource, InstanceShape, LinuxPlatform, Os, Platform, RunnerFile};
use ofr_types::{
    ACTIVITY_SCHEMA, Activity, ActivityKind, Answer, FactoryView, QuestionId, QuestionView, RunId, RunState, RunView,
    SubmitTask, TaskId, TaskView,
};
use serde_json::{Map, Value};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use crate::adapters::*;
use crate::control::{CONTROL_SERVER_NAME, ControlServer, Point, RunControl};
use crate::scope::Entry;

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
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            default_shape: InstanceShape { vcpus: 2, memory_gb: 4 },
            default_image: "ubuntu:24.04".into(),
            control_listen: None,
            control_host: None,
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
}

/// One task in progress.
pub(crate) struct TaskCtx {
    pub id: TaskId,
    pub factory: Arc<LoadedFactory>,
    pub cancel: CancellationToken,
    sandboxes: Mutex<Vec<Arc<dyn Sandbox>>>,
    /// Secret values seen by any of its runs, redacted from activity.
    secret_values: RwLock<HashSet<String>>,
    /// Runs waiting for a person, by question.
    pub waiters: Mutex<HashMap<QuestionId, tokio::sync::oneshot::Sender<QuestionView>>>,
    /// The innermost blueprint stage, and its displayName.
    pub position: Mutex<(Option<String>, Option<String>)>,
    /// Repositories requested at launch, or by the automation that started
    /// the task, prepared for every run (§5.1, §4).
    pub launch_repos: Vec<ofr_ofs::ResolvedRepo>,
    /// The root run's spec, when an automation overrides its worker's (§4).
    pub root_spec: Option<RunSpec>,
    /// The event that started the task, written into every run's sandbox.
    pub payload: Option<Value>,
}

impl TaskCtx {
    /// The run spec for a run of `worker`: the automation's for the root
    /// worker, when an automation started the task, else the worker's own.
    pub fn run_spec(&self, worker: &str) -> RunSpec {
        match &self.root_spec {
            Some(s) if s.worker == worker => s.clone(),
            _ => self.factory.factory.worker_run_spec(worker),
        }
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
}

pub(crate) struct Inner {
    pub adapters: Adapters,
    config: RuntimeConfig,
    control: Arc<ControlServer>,
    pub factories: RwLock<HashMap<String, Arc<LoadedFactory>>>,
    /// Schedules by factory, automation and schedule name, with their next fire.
    pub schedules: Mutex<HashMap<crate::automations::ScheduleKey, crate::automations::ScheduleState>>,
    /// Wakes the scheduler when factories change.
    pub schedule_wake: tokio::sync::Notify,
    /// Serializes a delivery's duplicate check with its record.
    pub ingress_lock: Mutex<()>,
    tasks: Mutex<HashMap<TaskId, Arc<TaskCtx>>>,
    /// Serializes record-then-broadcast so sequence order is broadcast order.
    activity_lock: Mutex<()>,
    bus: broadcast::Sender<Activity>,
    pub shutdown: CancellationToken,
    /// Set before tasks are cancelled, so their runs read as stopped, not cancelled.
    stopping: std::sync::atomic::AtomicBool,
    me: Weak<Inner>,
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

        // Restart recovery is phase 3; for now an interrupted run has failed.
        for mut run in adapters.store.unfinished_runs()? {
            run.state = RunState::Failed;
            run.reason = Some("ofrd restarted while the run was in progress".into());
            run.finished_at = Some(Timestamp::now());
            adapters.store.put_run(&run)?;
            if run.parent.is_none()
                && let Some(mut task) = adapters.store.task(run.task)?
            {
                task.state = RunState::Failed;
                task.finished_at = run.finished_at;
                adapters.store.put_task(&task)?;
            }
        }
        if let Err(e) = adapters.runner.cleanup().await {
            tracing::warn!(error = %format!("{e:#}"), "could not clean up old sandboxes");
        }

        let (bus, _) = broadcast::channel(4096);
        let inner = Arc::new_cyclic(|me| Inner {
            adapters,
            config,
            control,
            factories: RwLock::new(HashMap::new()),
            schedules: Mutex::new(HashMap::new()),
            schedule_wake: tokio::sync::Notify::new(),
            ingress_lock: Mutex::new(()),
            tasks: Mutex::new(HashMap::new()),
            activity_lock: Mutex::new(()),
            bus,
            shutdown,
            stopping: Default::default(),
            me: me.clone(),
        });
        let rt = Self { inner };
        for view in rt.inner.adapters.store.factories()? {
            if let Err(e) = rt.load(&view.path, Some(view.added_at)) {
                tracing::warn!(factory = %view.name, error = %e, "factory not loaded");
            }
        }
        tokio::spawn(crate::automations::schedule_loop(rt.inner.clone()));
        Ok(rt)
    }

    /// Resolves once the runtime has been told to stop.
    pub fn stopped(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let token = self.inner.shutdown.clone();
        async move { token.cancelled().await }
    }

    /// Cancel every task and stop the control server.
    pub async fn shutdown(&self) {
        self.inner.stopping.store(true, std::sync::atomic::Ordering::SeqCst);
        let tasks: Vec<_> = self.inner.tasks.lock().unwrap().values().cloned().collect();
        for t in &tasks {
            t.cancel.cancel();
        }
        for t in tasks {
            release_sandboxes(&t).await;
        }
        self.inner.shutdown.cancel();
    }

    /// Add a factory from a path, or refresh it if that path is already added.
    pub fn add_factory(&self, path: &str) -> Result<FactoryView, RuntimeError> {
        self.load(path, None)
    }

    fn load(&self, path: &str, added_at: Option<Timestamp>) -> Result<FactoryView, RuntimeError> {
        let root = std::path::absolute(path).map_err(|e| RuntimeError::Invalid(format!("{path}: {e}")))?;
        let report = ofr_ofs::load(&root).map_err(|e| RuntimeError::Invalid(e.to_string()))?;
        if report.errors() > 0 || report.factory.is_none() {
            let diagnostics: Vec<String> = report.diagnostics.iter().map(|d| d.to_string()).collect();
            return Err(RuntimeError::Refused {
                message: format!(
                    "the factory at {} has {} error(s); run `ofr validate` to see them",
                    root.display(),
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
                    root.display(),
                    catalog.len()
                ),
                diagnostics: catalog.iter().map(|d| d.to_string()).collect(),
            });
        }
        let manifest = factory.manifest();
        let root_str = root.to_string_lossy().into_owned();
        let mut factories = self.inner.factories.write().unwrap();
        if let Some(existing) = factories.get(&manifest.name)
            && existing.view.path != root_str
        {
            return Err(RuntimeError::Conflict(format!(
                "a factory named `{}` is already added from {}",
                manifest.name, existing.view.path
            )));
        }
        let view = FactoryView {
            name: manifest.name.clone(),
            path: root_str,
            description: manifest.description.clone(),
            workers: factory.workers.keys().cloned().collect(),
            foreman: factory.foreman().map(|w| w.name.clone()).unwrap_or_default(),
            has_blueprint: manifest.blueprint.is_some(),
            added_at: added_at
                .or_else(|| factories.get(&manifest.name).map(|f| f.view.added_at))
                .unwrap_or_else(Timestamp::now),
        };
        self.inner.adapters.store.put_factory(&view)?;
        factories.insert(
            view.name.clone(),
            Arc::new(LoadedFactory {
                view: view.clone(),
                factory,
            }),
        );
        drop(factories);
        self.inner.schedule_wake.notify_one();
        Ok(view)
    }

    pub fn factories(&self) -> Vec<FactoryView> {
        let mut v: Vec<_> = self
            .inner
            .factories
            .read()
            .unwrap()
            .values()
            .map(|f| f.view.clone())
            .collect();
        v.sort_by(|a, b| a.name.cmp(&b.name));
        v
    }

    pub fn factory(&self, name: &str) -> Result<FactoryView, RuntimeError> {
        self.loaded(name).map(|f| f.view.clone())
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
    pub fn submit(&self, factory: &str, request: SubmitTask) -> Result<TaskView, RuntimeError> {
        let loaded = self.loaded(factory)?;
        let f = &loaded.factory;
        if request.prompt.trim().is_empty() {
            return Err(RuntimeError::Invalid("the prompt is empty".into()));
        }
        // Repositories requested at launch must be declared in factory.yaml (§5.1).
        let mut launch_repos = Vec::new();
        for r in &request.repos {
            let repo = f
                .launch_repo(&r.owner, &r.name, r.code_forge.as_deref())
                .map_err(RuntimeError::Invalid)?;
            if !launch_repos.contains(&repo) {
                launch_repos.push(repo);
            }
        }
        self.start_task(
            &loaded,
            Start {
                target: request.target,
                prompt: request.prompt,
                launch_repos,
                root_spec: None,
                trigger: None,
                payload: None,
            },
        )
    }

    /// Start a task: check its target, record it and run it.
    pub(crate) fn start_task(&self, loaded: &Arc<LoadedFactory>, request: Start) -> Result<TaskView, RuntimeError> {
        let f = &loaded.factory;
        let factory = loaded.view.name.as_str();
        let blueprint = f.manifest().blueprint.is_some();
        // The root run, and where a blueprint is entered.
        let (worker, entry) = match (&request.target.worker, &request.target.stage) {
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
                        inputs: request.prompt.clone(),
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
                let entry = (blueprint && *w == loaded.view.foreman).then(|| Entry::Start(request.prompt.clone()));
                (w.clone(), entry)
            }
            (None, None) => (
                loaded.view.foreman.clone(),
                blueprint.then(|| Entry::Start(request.prompt.clone())),
            ),
        };

        let now = Timestamp::now();
        let task_id = TaskId::new();
        let root = new_run(task_id, None, &worker, None);
        let task = TaskView {
            id: task_id,
            factory: factory.to_string(),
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
        };
        let store = &self.inner.adapters.store;
        store.put_task(&task)?;
        store.put_run(&root)?;

        let ctx = Arc::new(TaskCtx {
            id: task_id,
            factory: loaded.clone(),
            cancel: self.inner.shutdown.child_token(),
            sandboxes: Mutex::new(vec![]),
            secret_values: RwLock::new(HashSet::new()),
            waiters: Mutex::new(HashMap::new()),
            position: Mutex::new((None, None)),
            launch_repos: request.launch_repos,
            root_spec: request.root_spec,
            payload: request.payload,
        });
        self.inner.tasks.lock().unwrap().insert(task_id, ctx.clone());
        emit(
            &self.inner,
            &ctx,
            None,
            ActivityKind::TaskSubmitted {
                target: request.target,
                prompt: request.prompt.clone(),
                trigger: request.trigger.map(Box::new),
            },
        );
        emit_state(&self.inner, &ctx, &root);

        let inner = self.inner.clone();
        let prompt = request.prompt;
        tokio::spawn(async move {
            let finished = match entry {
                Some(entry) => crate::scope::run_task(&inner, &ctx, root, entry).await,
                None => {
                    let spec = ctx.run_spec(&root.worker);
                    execute_run(&inner, &ctx, root, spec, &prompt).await
                }
            };
            if let Ok(Some(mut task)) = inner.adapters.store.task(ctx.id) {
                task.state = finished.state;
                task.finished_at = finished.finished_at;
                let _ = inner.adapters.store.put_task(&task);
            }
            ctx.cancel.cancel();
            release_sandboxes(&ctx).await;
            inner.tasks.lock().unwrap().remove(&ctx.id);
        });
        Ok(task)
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
        if answer.answer.trim().is_empty() {
            return Err(RuntimeError::Invalid("the answer is empty".into()));
        }
        let what = match gate {
            Some(g) => format!("gate `{g}` of stage `{stage}`"),
            None => format!("a question at stage `{stage}`"),
        };
        let open = task
            .questions
            .iter()
            .find(|q| q.is_open() && q.stage == stage && q.gate.as_deref() == gate)
            .cloned();
        let Some(mut q) = open else {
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
        let ctx = self.inner.tasks.lock().unwrap().get(&id).cloned();
        let waiter = ctx.as_ref().and_then(|c| c.waiters.lock().unwrap().remove(&q.id));
        let (Some(ctx), Some(waiter)) = (ctx, waiter) else {
            return Err(RuntimeError::Conflict(format!(
                "task {} has ended, so {what} can no longer be answered",
                id.short()
            )));
        };
        q.answer = Some(answer.answer.trim().to_string());
        q.answered_by = answer.by.filter(|b| !b.trim().is_empty());
        q.answered_at = Some(Timestamp::now());
        self.inner.adapters.store.put_question(&q)?;
        emit(
            &self.inner,
            &ctx,
            Some(q.run),
            ActivityKind::Answered {
                question: q.id,
                stage: q.stage.clone(),
                gate: q.gate.clone(),
                answer: q.answer.clone().unwrap_or_default(),
                by: q.answered_by.clone(),
            },
        );
        let _ = waiter.send(q.clone());
        Ok(q)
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

async fn release_sandboxes(ctx: &TaskCtx) {
    let sandboxes: Vec<_> = std::mem::take(&mut *ctx.sandboxes.lock().unwrap());
    for s in sandboxes {
        if let Err(e) = s.release().await {
            tracing::warn!(task = %ctx.id, error = %format!("{e:#}"), "could not release a sandbox");
        }
    }
}

/// Record an activity item, then broadcast it. Secret values are redacted.
pub(crate) fn emit(inner: &Inner, ctx: &TaskCtx, run: Option<RunId>, kind: ActivityKind) {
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
        return;
    }
    let _ = inner.bus.send(a);
}

fn emit_state(inner: &Inner, ctx: &TaskCtx, run: &RunView) {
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
}

impl Stop {
    pub fn error(reason: impl Into<String>) -> Self {
        Self {
            state: RunState::Error,
            reason: reason.into(),
        }
    }
    pub fn failed(reason: impl Into<String>) -> Self {
        Self {
            state: RunState::Failed,
            reason: reason.into(),
        }
    }
    pub fn cancelled() -> Self {
        Self {
            state: RunState::Cancelled,
            reason: "cancelled".into(),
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
    }
}

/// Save a run's row, say so on the activity stream, and keep the task's row in step.
pub(crate) fn put_state(inner: &Inner, ctx: &TaskCtx, run: &RunView) {
    let _ = inner.adapters.store.put_run(run);
    emit_state(inner, ctx, run);
    refresh_task(inner, ctx);
}

/// The task's row shows its root run's state, BLOCKED while any of its runs
/// waits for a person, and its blueprint position.
pub(crate) fn refresh_task(inner: &Inner, ctx: &TaskCtx) {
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
    let spec = f.worker_run_spec(worker);
    Ok(Box::pin(execute_run(inner, &ctx, run, spec, prompt)).await)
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

/// A run whose harness session is open.
pub(crate) struct Live {
    pub run: RunView,
    session: Option<Box<dyn Session>>,
    pub point: Arc<Mutex<Point>>,
}

/// Prepare a run's sandbox and start its harness session. On failure the run
/// is already in its final state, which is returned.
pub(crate) async fn open_run(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    mut run: RunView,
    spec: &RunSpec,
) -> Result<Live, Box<RunView>> {
    run.state = RunState::Inprogress;
    put_state(inner, ctx, &run);
    let point = Arc::new(Mutex::new(Point::default()));
    let opened = tokio::select! {
        r = prepare(inner, ctx, &run, spec, point.clone()) => r,
        _ = ctx.cancel.cancelled() => Err(Stop::cancelled()),
    };
    let live = Live {
        run,
        session: None,
        point,
    };
    match opened {
        Ok(session) => Ok(Live {
            session: Some(session),
            ..live
        }),
        Err(stop) => Err(Box::new(close_run(inner, ctx, live, Err(stop)).await)),
    }
}

/// Send one message and wait for the turn to end. A turn that ends in an
/// error, or a session that dies, fails the run.
pub(crate) async fn send(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    live: &mut Live,
    message: &str,
) -> Result<HarnessOutcome, Stop> {
    let Some(session) = live.session.as_mut() else {
        return Err(Stop::failed("the harness session is closed"));
    };
    let outcome = tokio::select! {
        r = session.send(message) => r.map_err(|e| Stop::failed(format!("{e:#}"))),
        _ = ctx.cancel.cancelled() => Err(Stop::cancelled()),
    }?;
    live.run.result = outcome.result.clone();
    live.run.cost_usd = outcome.cost_usd.or(live.run.cost_usd);
    let _ = inner.adapters.store.put_run(&live.run);
    if outcome.is_error {
        return Err(Stop::failed("the harness reported an error"));
    }
    Ok(outcome)
}

/// End a run's session and set its final state.
pub(crate) async fn close_run(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    mut live: Live,
    outcome: Result<(), Stop>,
) -> RunView {
    inner.control.close(live.run.id);
    if let Some(session) = live.session.take() {
        session.close().await;
    }
    let run = &mut live.run;
    match outcome {
        Ok(()) => run.state = RunState::Succeeded,
        Err(stop) => {
            run.state = stop.state;
            run.reason = Some(stop.reason);
        }
    }
    if inner.stopping.load(std::sync::atomic::Ordering::SeqCst) && run.state != RunState::Succeeded {
        // ofrd stopping is not a person cancelling: the run failed, as after a restart.
        run.state = RunState::Failed;
        run.reason = Some("ofrd stopped while the run was in progress".into());
    } else if ctx.cancel.is_cancelled() && run.state != RunState::Succeeded {
        // A task cancelled while this run was finishing still reads as cancelled.
        run.state = RunState::Cancelled;
        run.reason = Some("cancelled".into());
    }
    run.finished_at = Some(Timestamp::now());
    put_state(inner, ctx, run);
    live.run
}

/// Put questions to a person and wait until every one is answered. The run is
/// BLOCKED meanwhile.
pub(crate) async fn ask(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    live: &mut Live,
    questions: Vec<QuestionView>,
) -> Result<Vec<QuestionView>, Stop> {
    let mut waiting = vec![];
    for q in &questions {
        let (tx, rx) = tokio::sync::oneshot::channel();
        ctx.waiters.lock().unwrap().insert(q.id, tx);
        waiting.push(rx);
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
    let answers = tokio::select! {
        r = futures::future::join_all(waiting) => r,
        _ = ctx.cancel.cancelled() => {
            let mut w = ctx.waiters.lock().unwrap();
            for q in &questions {
                w.remove(&q.id);
            }
            return Err(Stop::cancelled());
        }
    };
    let answers: Vec<QuestionView> = answers.into_iter().filter_map(Result::ok).collect();
    if answers.len() != questions.len() {
        return Err(Stop::cancelled());
    }
    live.run.state = RunState::Inprogress;
    put_state(inner, ctx, &live.run);
    Ok(answers)
}

/// The sandbox, setup commands and harness session of a run.
async fn prepare(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    run: &RunView,
    spec: &RunSpec,
    point: Arc<Mutex<Point>>,
) -> Result<Box<dyn Session>, Stop> {
    let a = &inner.adapters;
    let run_id = run.id;
    let say = |kind: ActivityKind| emit(inner, ctx, Some(run_id), kind);
    let notice = |message: String| say(ActivityKind::Notice { message });

    // What this phase cannot provide yet fails closed, or is said out loud.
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
    if spec.network_policy.is_some() {
        return Err(Stop::error(
            "this run has a networkPolicy, and ofr enforces network policies from phase 4; \
             it will not run with more network access than it asks for",
        ));
    }
    if spec.cloud_providers.is_some() {
        return Err(Stop::error(
            "this run asks for cloud identity (cloudProviders), which ofr provides from phase 4",
        ));
    }
    // The forge for each repository the run spec lists (§5.1).
    let mut checkouts: Vec<(String, String, Arc<dyn Forge>)> = vec![];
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
        checkouts.push((r.owner.clone(), r.name.clone(), forge));
    }

    // Secrets (§5.1): only the names the run spec lists reach the sandbox.
    let mut env = vec![];
    let mut values: HashMap<String, String> = HashMap::new();
    for name in &spec.secrets {
        let value = a.secrets.get(name).ok_or_else(|| {
            Stop::error(format!(
                "secret `{name}` has no value; set it in ofrd's environment and try again"
            ))
        })?;
        values.insert(name.clone(), value.clone());
        env.push((name.clone(), value));
    }
    let auth = match &spec.harness.auth {
        Some(auth) if auth.source == AuthSource::Secret => {
            let name = auth.secret_name.clone().unwrap_or_default();
            let value = a.secrets.get(&name).ok_or_else(|| {
                Stop::error(format!(
                    "the harness's auth secret `{name}` has no value; set it in ofrd's environment and try again"
                ))
            })?;
            ctx.secret_values.write().unwrap().insert(value.clone());
            HarnessAuthValue::Secret(value)
        }
        _ => HarnessAuthValue::Environment,
    };
    ctx.secret_values.write().unwrap().extend(values.values().cloned());
    let mut mcp_servers = expand_mcp(&spec.mcp_servers, &values).map_err(Stop::error)?;
    if mcp_servers.contains_key(CONTROL_SERVER_NAME) {
        notice(format!(
            "the MCP server `{CONTROL_SERVER_NAME}` is reserved for ofr's control server, which replaces it in this run"
        ));
    }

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
        env,
        mounts: {
            let mut m = harness.mounts();
            for (_, _, forge) in &checkouts {
                for mount in forge.mounts() {
                    if !m.contains(&mount) {
                        m.push(mount);
                    }
                }
            }
            m
        },
    };
    let sandbox = a.runner.create(request, &notice).await.map_err(Stop::error)?;
    ctx.sandboxes.lock().unwrap().push(sandbox.clone());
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

    // Repositories, before setup commands, so setup can use them (Warp's order).
    let paths = checkout(ctx, sandbox.as_ref(), &user, &checkouts, &say).await?;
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

    // The control server, under its reserved name.
    let entry = inner.control.open(
        inner.me.clone(),
        RunControl {
            task: ctx.id,
            run: run.id,
            worker: run.worker.clone(),
            blueprint: ctx.factory.factory.manifest().blueprint.is_some(),
            point,
        },
    );
    mcp_servers.insert(CONTROL_SERVER_NAME.into(), entry);

    let blob = raw_log(&a.store.blob_dir(), run.id);
    let raw = move |line: &str| {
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
    let session = HarnessSession {
        run: run.id,
        spec: spec.clone(),
        factory_root: ctx.factory.factory.root.clone(),
        sandbox,
        user,
        workdir,
        mcp_servers,
        auth,
        emit: Arc::new(emit_kind),
        raw: Arc::new(raw),
    };
    harness.start(session).await.map_err(|e| Stop::failed(format!("{e:#}")))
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

/// The forge a repository is on when the factory names none (ofr's choice).
const DEFAULT_FORGE: &str = "github";

/// Clone each repository's default branch into the workspace, as the agent
/// user (§5.1), and return where each went. Nothing else: branches, pushes and
/// pull requests are the agents' business.
async fn checkout(
    ctx: &TaskCtx,
    sandbox: &dyn Sandbox,
    user: &AgentUser,
    repos: &[(String, String, Arc<dyn Forge>)],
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
    let names: Vec<String> = repos.iter().map(|(o, n, _)| format!("{o}/{n}")).collect();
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
    for (owner, name, forge) in repos {
        let repo = format!("{owner}/{name}");
        // Two repositories with one name each get `<owner>-<name>`.
        let shared = repos.iter().filter(|(_, n, _)| n == name).count() > 1;
        let dir = if shared {
            format!("{}-{name}", owner.replace('/', "-"))
        } else {
            name.clone()
        };
        let path = format!("{workspace}/{dir}");
        ctx.secret_values.write().unwrap().extend(forge.secret_values());
        let argv: Vec<String> = ["git", "clone", "--quiet", "--", &forge.clone_url(owner, name), &path]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let out = sandbox
            .exec(&argv, &as_agent(forge.clone_env()))
            .await
            .map_err(|e| Stop::error(format!("could not check out {repo}: {e:#}")))?;
        if out.exit_code != 0 {
            // The run's reason is kept on its row too, so redact it here.
            let mut why = out.output.trim().to_string();
            for secret in ctx.secret_values.read().unwrap().iter().filter(|s| s.len() >= 6) {
                why = why.replace(secret.as_str(), "[redacted]");
            }
            return Err(Stop::error(format!("could not check out {repo}: {}", tail(&why, 2000))));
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

fn tail(s: &str, max: usize) -> String {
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
        };
        assert_eq!(
            redact(kind, &secrets),
            ActivityKind::Message {
                text: "the key is [redacted].".into()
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
