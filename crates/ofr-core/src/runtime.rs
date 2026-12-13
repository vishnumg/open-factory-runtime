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
    ACTIVITY_SCHEMA, Activity, ActivityKind, FactoryView, RunId, RunState, RunView, SubmitTask, TaskId, TaskView,
};
use serde_json::{Map, Value};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use crate::adapters::*;
use crate::control::{CONTROL_SERVER_NAME, ControlServer, RunControl};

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
struct TaskCtx {
    id: TaskId,
    factory: Arc<LoadedFactory>,
    cancel: CancellationToken,
    sandboxes: Mutex<Vec<Arc<dyn Sandbox>>>,
    /// Secret values seen by any of its runs, redacted from activity.
    secret_values: RwLock<HashSet<String>>,
}

pub(crate) struct Inner {
    adapters: Adapters,
    config: RuntimeConfig,
    control: Arc<ControlServer>,
    factories: RwLock<HashMap<String, Arc<LoadedFactory>>>,
    tasks: Mutex<HashMap<TaskId, Arc<TaskCtx>>>,
    /// Serializes record-then-broadcast so sequence order is broadcast order.
    activity_lock: Mutex<()>,
    bus: broadcast::Sender<Activity>,
    shutdown: CancellationToken,
    /// Set before tasks are cancelled, so their runs read as stopped, not cancelled.
    stopping: std::sync::atomic::AtomicBool,
    me: Weak<Inner>,
}

/// The ofr runtime. Cheap to clone.
#[derive(Clone)]
pub struct Runtime {
    inner: Arc<Inner>,
}

impl Runtime {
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
        Ok(rt)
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

    fn loaded(&self, name: &str) -> Result<Arc<LoadedFactory>, RuntimeError> {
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
        let blueprint = f.manifest().blueprint.is_some();
        if request.prompt.trim().is_empty() {
            return Err(RuntimeError::Invalid("the prompt is empty".into()));
        }
        let worker = match (&request.target.worker, &request.target.stage) {
            (Some(_), Some(_)) => {
                return Err(RuntimeError::Invalid(
                    "a target is a worker or a stage, not both (§5.4)".into(),
                ));
            }
            (_, Some(stage)) => {
                return Err(RuntimeError::Invalid(format!(
                    "stage `{stage}`: running blueprint stages arrives in the next part of phase 2; \
                     target a worker for now"
                )));
            }
            (Some(w), None) => {
                if !f.workers.contains_key(w) {
                    return Err(RuntimeError::NotFound(format!(
                        "factory `{factory}` has no worker `{w}`; it has {}",
                        loaded.view.workers.join(", ")
                    )));
                }
                w.clone()
            }
            (None, None) => loaded.view.foreman.clone(),
        };
        if blueprint && worker == loaded.view.foreman {
            return Err(RuntimeError::Invalid(format!(
                "with a blueprint, the foreman `{worker}` drives the blueprint, which arrives in the next part \
                 of phase 2; target another worker for now"
            )));
        }

        let now = Timestamp::now();
        let task_id = TaskId::new();
        let root = RunView {
            id: RunId::new(),
            task: task_id,
            parent: None,
            worker: worker.clone(),
            state: RunState::Queued,
            reason: None,
            created_at: now,
            finished_at: None,
            result: None,
            cost_usd: None,
        };
        let task = TaskView {
            id: task_id,
            factory: factory.to_string(),
            target: request.target.clone(),
            prompt: request.prompt.clone(),
            state: RunState::Queued,
            created_at: now,
            finished_at: None,
            runs: vec![root.clone()],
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
        });
        self.inner.tasks.lock().unwrap().insert(task_id, ctx.clone());
        emit(
            &self.inner,
            &ctx,
            None,
            ActivityKind::TaskSubmitted {
                target: request.target,
                prompt: request.prompt.clone(),
            },
        );
        emit_state(&self.inner, &ctx, &root);

        let inner = self.inner.clone();
        let prompt = request.prompt;
        tokio::spawn(async move {
            let spec = ctx.factory.factory.worker_run_spec(&root.worker);
            let finished = execute_run(&inner, &ctx, root, spec, &prompt).await;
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

    /// A task by id, or by a unique prefix of its hex form.
    pub fn task(&self, id: &str) -> Result<TaskView, RuntimeError> {
        let id = self.resolve_task(id)?;
        self.inner
            .adapters
            .store
            .task(id)?
            .ok_or_else(|| RuntimeError::NotFound(format!("no task {id}")))
    }

    pub fn tasks(&self, factory: Option<&str>, limit: usize) -> Result<Vec<TaskView>, RuntimeError> {
        Ok(self.inner.adapters.store.tasks(factory, limit)?)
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
fn emit(inner: &Inner, ctx: &TaskCtx, run: Option<RunId>, kind: ActivityKind) {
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
struct Stop {
    state: RunState,
    reason: String,
}

impl Stop {
    fn error(reason: impl Into<String>) -> Self {
        Self {
            state: RunState::Error,
            reason: reason.into(),
        }
    }
    fn failed(reason: impl Into<String>) -> Self {
        Self {
            state: RunState::Failed,
            reason: reason.into(),
        }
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
    let run = RunView {
        id: RunId::new(),
        task: ctx.id,
        parent: Some(caller.run),
        worker: worker.to_string(),
        state: RunState::Queued,
        reason: None,
        created_at: Timestamp::now(),
        finished_at: None,
        result: None,
        cost_usd: None,
    };
    inner.adapters.store.put_run(&run).map_err(|e| format!("{e:#}"))?;
    emit_state(inner, &ctx, &run);
    let spec = f.worker_run_spec(worker);
    Ok(Box::pin(execute_run(inner, &ctx, run, spec, prompt)).await)
}

/// Run one worker to a final state. Never returns an error: failures are states.
async fn execute_run(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, mut run: RunView, spec: RunSpec, prompt: &str) -> RunView {
    run.state = RunState::Inprogress;
    let _ = inner.adapters.store.put_run(&run);
    emit_state(inner, ctx, &run);

    let outcome = tokio::select! {
        r = prepare_and_run(inner, ctx, &run, &spec, prompt) => r,
        _ = ctx.cancel.cancelled() => Err(Stop { state: RunState::Cancelled, reason: "cancelled".into() }),
    };
    inner.control.close(run.id);
    match outcome {
        Ok(o) => {
            run.result = o.result;
            run.cost_usd = o.cost_usd;
            if o.is_error {
                run.state = RunState::Failed;
                run.reason = Some("the harness reported an error".into());
            } else {
                run.state = RunState::Succeeded;
            }
        }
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
    let _ = inner.adapters.store.put_run(&run);
    emit_state(inner, ctx, &run);
    run
}

async fn prepare_and_run(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    run: &RunView,
    spec: &RunSpec,
    prompt: &str,
) -> Result<HarnessOutcome, Stop> {
    let a = &inner.adapters;
    let say = |kind: ActivityKind| emit(inner, ctx, Some(run.id), kind);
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
    if !spec.repositories.is_empty() {
        let names: Vec<String> = spec
            .repositories
            .iter()
            .map(|r| format!("{}/{}", r.owner, r.name))
            .collect();
        notice(format!(
            "repositories are checked out from phase 3, with the forge adapter; this run starts in an empty \
             workspace without {}",
            names.join(", ")
        ));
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
        mounts: harness.mounts(),
    };
    let sandbox = a.runner.create(request, &notice).await.map_err(Stop::error)?;
    ctx.sandboxes.lock().unwrap().push(sandbox.clone());
    say(ActivityKind::SandboxReady {
        runner: runner_name,
        image: sandbox.image().to_string(),
    });

    // Setup commands, in order, before the agent starts (§5.5).
    for command in runner_spec.setup_commands.iter().flatten() {
        let out = sandbox
            .exec(&["sh".into(), "-c".into(), command.clone()], &ExecOptions::default())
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
    let user = sandbox
        .agent_user()
        .await
        .map_err(|e| Stop::error(format!("could not prepare the agent user: {e:#}")))?;

    // The control server, under its reserved name.
    let entry = inner.control.open(
        inner.me.clone(),
        RunControl {
            task: ctx.id,
            run: run.id,
            worker: run.worker.clone(),
            blueprint: ctx.factory.factory.manifest().blueprint.is_some(),
        },
    );
    mcp_servers.insert(CONTROL_SERVER_NAME.into(), entry);

    let blob = raw_log(&a.store.blob_dir(), run.id);
    let raw = |line: &str| {
        if let Some(f) = &blob {
            let _ = writeln!(f.lock().unwrap(), "{line}");
        }
    };
    let emit_kind = |kind: ActivityKind| say(kind);
    let session = HarnessSession {
        run: run.id,
        spec,
        factory_root: &ctx.factory.factory.root,
        sandbox: sandbox.as_ref(),
        user: &user,
        mcp_servers,
        auth,
        prompt,
        emit: &emit_kind,
        raw: &raw,
    };
    harness.run(session).await.map_err(|e| Stop::failed(format!("{e:#}")))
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
