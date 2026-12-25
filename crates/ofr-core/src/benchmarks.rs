//! Benchmarks (§5.8): a suite's tasks under each of its configurations.
//!
//! A benchmark run starts one trial per task and configuration. Each trial is
//! an ordinary task: the suite's target, the benchmark task's prompt, the
//! configuration's `model` or `harness` overrides on every run (§4, as an
//! automation's apply), and the task's `startingRepoRefs` checked out at
//! their commits. A stage suite's trial ends when that stage does. Trials are
//! judged like any task (see `scoring`): by a built-in correctness judge with
//! the task's `successCriteria` as its rubric and labels `pass` and `fail`,
//! and by every factory scorer whose target the trial covers, at 100%.
//!
//! The run keeps the suite's tasks and configurations as they were when it
//! started. At most `parallel` trials run at once (default 2, ofr's choice).
//! A trial that stops at a gate or question is judged as it stands and stays
//! BLOCKED (Warp's way).

use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use ofr_ofs::model::{Label, ScorerFile};
use ofr_types::{
    Answer, BenchmarkRunId, BenchmarkRunView, ConfigurationSummary, QuestionKind, RunState, ScoreStatus, ScoreUnit,
    ScorerAverage, StartBenchmark, Target, TaskId, TaskView, TrialRef, TrialView,
};
use serde::{Deserialize, Serialize};

use crate::adapters::ScoreFilter;
use crate::runtime::{DEFAULT_FORGE, Inner, LoadedFactory, Runtime, RuntimeError, Start};
use crate::scoring::{Judge, stage_units, task_activity};
use crate::sealed::Seal;

/// Trials at once, when the request names no number (ofr's choice, to fit a laptop).
pub const DEFAULT_PARALLEL: usize = 2;

/// What a trial's task carries: which trial it is, and what changes its runs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Trial {
    pub r: TrialRef,
    pub suite_slug: String,
    /// Repositories pinned to commits, as they resolve against the factory.
    pub pins: Vec<(ofr_ofs::ResolvedRepo, String)>,
    /// For a stage suite: the trial ends when this stage finishes.
    pub stage: Option<String>,
    /// The suite targets the whole task (`scopeMode: task`).
    pub task_scope: bool,
    /// The script that has to succeed on what a sealed trial made.
    #[serde(default)]
    pub check: Option<String>,
}

/// A benchmark task, as its trials do it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TestTask {
    pub task_slug: String,
    pub title: String,
    pub prompt: String,
    pub success_criteria: String,
    pub pins: Vec<ofr_ofs::model::RepoPin>,
    #[serde(default)]
    pub check: Option<String>,
    #[serde(default)]
    pub answer: Option<String>,
}

impl TestTask {
    pub fn of(slug: &str, file: &ofr_ofs::model::BenchmarkTaskFile) -> Self {
        Self {
            task_slug: slug.to_string(),
            title: file.title.clone(),
            prompt: file.prompt.clone(),
            success_criteria: file.success_criteria.clone(),
            pins: file.pins(),
            check: file.check().unwrap_or_default(),
            answer: file.answer().unwrap_or_default(),
        }
    }
}

/// What a trial does, and under what.
pub(crate) struct Assignment<'a> {
    pub r: TrialRef,
    pub suite_slug: &'a str,
    pub target: &'a Target,
    pub sealed: Option<Seal>,
    pub test: &'a TestTask,
}

/// A benchmark run as it is kept.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Record {
    id: BenchmarkRunId,
    factory: String,
    suite: String,
    suite_slug: String,
    target: Target,
    parallel: usize,
    /// What its trials may have, when they are sealed.
    #[serde(default)]
    sealed: Option<Seal>,
    state: RunState,
    created_at: Timestamp,
    #[serde(default)]
    finished_at: Option<Timestamp>,
    #[serde(default)]
    cancel: bool,
    /// The configurations' names, in the suite's order.
    configurations: Vec<String>,
    trials: Vec<TrialRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TrialRecord {
    configuration: String,
    #[serde(flatten)]
    test: TestTask,
    #[serde(default)]
    task: Option<TaskId>,
    /// Set once the trial ended and was never started (the run was cancelled).
    #[serde(default)]
    cancelled: bool,
    /// Set once its correctness judge started.
    #[serde(default)]
    judged: bool,
}

fn save(inner: &Inner, r: &Record) {
    let body = serde_json::to_value(r).unwrap_or_default();
    if let Err(e) = inner
        .adapters
        .store
        .put_benchmark(r.id, &r.factory, r.state.is_final(), &body)
    {
        tracing::error!(benchmark = %r.id, error = %format!("{e:#}"), "could not save a benchmark run");
    }
}

fn load(inner: &Inner, id: BenchmarkRunId) -> Option<Record> {
    let v = inner.adapters.store.benchmark(id).ok()??;
    serde_json::from_value(v).ok()
}

/// The built-in correctness judge for one benchmark task (§5.8).
fn correctness(factory: &LoadedFactory, suite: &str, criteria: &str) -> Judge {
    let label = |value: &str, score: f64| Label {
        value: value.into(),
        score,
        description: None,
    };
    let rubric = format!(
        "Decide whether the trial met the benchmark task's success criteria. `pass` only when it met all of them.\n\n\
         Success criteria:\n\n{}\n",
        criteria.trim()
    );
    Judge {
        scorer: ofr_ofs::Scorer {
            slug: ofr_ofs::CORRECTNESS.into(),
            file: ScorerFile {
                name: ofr_ofs::CORRECTNESS.into(),
                description: None,
                workers: None,
                stages: None,
                scope_mode: None,
                output: None,
                labels: vec![label("pass", 1.0), label("fail", 0.0)],
                passing_score: 1.0,
                sampling_rate: 100.0,
                model: None,
                runner: Default::default(),
                secrets: None,
                mcp_servers: None,
            },
            rubric: rubric.clone(),
        },
        spec: factory.factory.correctness_run_spec(suite, &rubric),
    }
}

impl Runtime {
    /// Start a benchmark run of a suite, by its directory or its `name`.
    pub fn start_benchmark(
        &self,
        factory: &str,
        suite: &str,
        request: StartBenchmark,
    ) -> Result<BenchmarkRunView, RuntimeError> {
        let loaded = self.loaded(factory)?;
        let f = &loaded.factory;
        let s = f
            .suites
            .get(suite)
            .or_else(|| f.suites.values().find(|s| s.file.name == suite))
            .ok_or_else(|| {
                RuntimeError::NotFound(format!(
                    "factory `{factory}` has no benchmark suite `{suite}`; it has {}",
                    list(f.suites.values().map(|s| s.slug.as_str()))
                ))
            })?;
        let target = target(s);
        let mut configurations = configurations(s);
        for c in &request.configurations {
            if !configurations.contains(c) {
                return Err(RuntimeError::NotFound(format!(
                    "suite `{}` has no configuration `{c}`; it has {}",
                    s.file.name,
                    list(configurations.iter().map(String::as_str))
                )));
            }
        }
        if !request.configurations.is_empty() {
            configurations.retain(|c| request.configurations.contains(c));
        }
        for t in &request.tasks {
            if !s.tasks.contains_key(t) {
                return Err(RuntimeError::NotFound(format!(
                    "suite `{}` has no task `{t}`; it has {}",
                    s.file.name,
                    list(s.tasks.keys().map(String::as_str))
                )));
            }
        }
        let parallel = request.parallel.unwrap_or(DEFAULT_PARALLEL);
        if parallel == 0 {
            return Err(RuntimeError::Invalid("parallel must be at least 1".into()));
        }
        let mut trials = vec![];
        for (slug, task) in &s.tasks {
            if !request.tasks.is_empty() && !request.tasks.contains(slug) {
                continue;
            }
            for c in &configurations {
                trials.push(TrialRecord {
                    configuration: c.clone(),
                    test: TestTask::of(slug, task),
                    task: None,
                    cancelled: false,
                    judged: false,
                });
            }
        }
        if trials.is_empty() {
            return Err(RuntimeError::Invalid(format!("suite `{}` has no tasks", s.file.name)));
        }
        if !request.sealed
            && let Some(t) = trials.iter().find(|t| t.test.check.is_some())
        {
            return Err(RuntimeError::Invalid(format!(
                "task `{}` of suite `{}` has an `x-check`, which looks at a sealed trial's own copy of its repository; \
                 run it with `--sealed`",
                t.test.task_slug, s.file.name
            )));
        }
        let record = Record {
            id: BenchmarkRunId::new(),
            factory: loaded.view.name.clone(),
            suite: s.file.name.clone(),
            suite_slug: s.slug.clone(),
            target,
            parallel,
            sealed: request
                .sealed
                .then(|| Seal::of(&loaded.factory, &self.inner.adapters.forges)),
            state: RunState::Queued,
            created_at: Timestamp::now(),
            finished_at: None,
            cancel: false,
            configurations,
            trials,
        };
        save(&self.inner, &record);
        let id = record.id;
        tokio::spawn(drive(self.inner.clone(), loaded.clone(), id));
        self.benchmark_run(&id.to_string())
    }

    /// A benchmark run by id, or a unique prefix of its hex form, with its
    /// trials' results.
    pub fn benchmark_run(&self, id: &str) -> Result<BenchmarkRunView, RuntimeError> {
        let id = self.resolve_benchmark(id)?;
        let r = load(&self.inner, id).ok_or_else(|| RuntimeError::NotFound(format!("no benchmark run {id}")))?;
        Ok(view(&self.inner, &r))
    }

    /// Benchmark runs, newest first.
    pub fn benchmark_runs(&self, factory: Option<&str>, limit: usize) -> Result<Vec<BenchmarkRunView>, RuntimeError> {
        if let Some(f) = factory {
            self.factory(f)?;
        }
        let list = self.inner.adapters.store.benchmarks(factory, false, limit)?;
        Ok(list
            .into_iter()
            .filter_map(|v| serde_json::from_value::<Record>(v).ok())
            .map(|r| view(&self.inner, &r))
            .collect())
    }

    /// Cancel a benchmark run: trials not started never start, and running
    /// ones are cancelled.
    pub fn cancel_benchmark(&self, id: &str) -> Result<BenchmarkRunView, RuntimeError> {
        let id = self.resolve_benchmark(id)?;
        let mut r = load(&self.inner, id).ok_or_else(|| RuntimeError::NotFound(format!("no benchmark run {id}")))?;
        if r.state.is_final() {
            return Err(RuntimeError::Conflict(format!(
                "benchmark run {} already ended {}",
                id.short(),
                r.state
            )));
        }
        r.cancel = true;
        save(&self.inner, &r);
        for t in r.trials.iter().filter_map(|t| t.task) {
            let _ = self.cancel(&t.to_string());
        }
        self.benchmark_run(&id.to_string())
    }

    fn resolve_benchmark(&self, id: &str) -> Result<BenchmarkRunId, RuntimeError> {
        if let Ok(id) = id.parse::<BenchmarkRunId>() {
            return Ok(id);
        }
        let prefix: String = id
            .chars()
            .filter(|c| *c != '-')
            .collect::<String>()
            .to_ascii_lowercase();
        if prefix.is_empty() || !prefix.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(RuntimeError::Invalid(format!("`{id}` is not a benchmark run id")));
        }
        let ids = self.inner.adapters.store.benchmark_ids_with_prefix(&prefix)?;
        match ids.as_slice() {
            [one] => Ok(*one),
            [] => Err(RuntimeError::NotFound(format!("no benchmark run {id}"))),
            _ => Err(RuntimeError::Invalid(format!(
                "`{id}` matches {} benchmark runs; give more of the id",
                ids.len()
            ))),
        }
    }

    /// Carry on with benchmark runs an earlier ofrd left unfinished.
    pub(crate) fn resume_benchmarks(&self) {
        let Ok(list) = self.inner.adapters.store.benchmarks(None, true, usize::MAX >> 1) else {
            return;
        };
        for r in list
            .into_iter()
            .filter_map(|v| serde_json::from_value::<Record>(v).ok())
        {
            match self.loaded(&r.factory) {
                Ok(loaded) => {
                    tokio::spawn(drive(self.inner.clone(), loaded, r.id));
                }
                Err(_) => {
                    let mut r = r;
                    r.state = RunState::Error;
                    r.finished_at = Some(Timestamp::now());
                    save(&self.inner, &r);
                }
            }
        }
    }
}

/// The configurations a suite runs: its own, or the factory as it is (ofr's choice).
pub(crate) fn configurations(suite: &ofr_ofs::Suite) -> Vec<String> {
    let own: Vec<String> = suite.file.configurations.iter().map(|c| c.name.clone()).collect();
    if own.is_empty() { vec!["factory".into()] } else { own }
}

pub(crate) fn target(suite: &ofr_ofs::Suite) -> Target {
    Target {
        worker: suite.file.worker.clone(),
        stage: suite.file.stage.clone(),
    }
}

fn list<'a>(items: impl Iterator<Item = &'a str>) -> String {
    let v: Vec<String> = items.map(|i| format!("`{i}`")).collect();
    if v.is_empty() { "none".into() } else { v.join(", ") }
}

/// Whether a trial's task is as far as it goes: ended, or waiting for a person.
fn settled(t: &TaskView) -> bool {
    t.state.is_final() || t.state == RunState::Blocked
}

/// Start trials, judge those that settle, and finish the run.
async fn drive(inner: Arc<Inner>, loaded: Arc<LoadedFactory>, id: BenchmarkRunId) {
    let rt = Runtime::from_inner(inner.clone());
    let shutdown = inner.shutdown.clone();
    loop {
        let Some(mut r) = load(&inner, id) else { return };
        if r.state.is_final() {
            return;
        }
        let store = &inner.adapters.store;
        let mut changed = false;
        if r.state == RunState::Queued {
            r.state = RunState::Inprogress;
            changed = true;
        }
        let task = |t: &TrialRecord| t.task.and_then(|id| store.task(id).ok().flatten());
        let mut running = 0;
        let mut done = true;
        for i in 0..r.trials.len() {
            let t = &r.trials[i];
            if t.cancelled {
                continue;
            }
            let Some(view) = task(t) else {
                if r.cancel {
                    r.trials[i].cancelled = true;
                    changed = true;
                } else {
                    done = false;
                }
                continue;
            };
            let answered = || answer_gates(&rt, &view, r.trials[i].test.answer.as_deref()?).then_some(());
            if !settled(&view) || view.state == RunState::Blocked && answered().is_some() {
                running += 1;
                done = false;
                continue;
            }
            if !t.judged {
                judge_trial(&inner, &loaded, &r.suite_slug, &r.target, &t.test, &view);
                r.trials[i].judged = true;
                changed = true;
            }
            let pending = store
                .scores(&ScoreFilter {
                    task: Some(view.id),
                    status: Some(ScoreStatus::Pending),
                    ..ScoreFilter::default()
                })
                .map(|s| !s.is_empty())
                .unwrap_or(false);
            if pending {
                done = false;
            }
        }
        if !r.cancel {
            for i in 0..r.trials.len() {
                if running >= r.parallel {
                    break;
                }
                if r.trials[i].task.is_some() || r.trials[i].cancelled {
                    continue;
                }
                let t = &r.trials[i];
                let assignment = Assignment {
                    r: TrialRef {
                        benchmark_run: Some(r.id),
                        round: None,
                        suite: r.suite.clone(),
                        configuration: t.configuration.clone(),
                        task: t.test.task_slug.clone(),
                    },
                    suite_slug: &r.suite_slug,
                    target: &r.target,
                    sealed: r.sealed.clone(),
                    test: &t.test,
                };
                match start_trial(&rt, &loaded, assignment) {
                    Ok(task) => {
                        r.trials[i].task = Some(task);
                        running += 1;
                        done = false;
                    }
                    Err(e) => {
                        tracing::warn!(benchmark = %id, error = %e, "could not start a benchmark trial");
                        r.trials[i].cancelled = true;
                    }
                }
                changed = true;
            }
        }
        if done {
            r.state = if r.cancel {
                RunState::Cancelled
            } else {
                RunState::Succeeded
            };
            r.finished_at = Some(Timestamp::now());
            changed = true;
            for t in r.trials.iter().filter(|t| t.test.check.is_some()) {
                if let Some(view) = task(t).filter(|v| v.state.is_final()) {
                    crate::sealed::forget(&inner, view.id);
                }
            }
        }
        if changed {
            // A cancel saved meanwhile wins.
            if let Some(latest) = load(&inner, id) {
                r.cancel |= latest.cancel;
            }
            save(&inner, &r);
        }
        if done {
            return;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            _ = shutdown.cancelled() => return,
        }
    }
}

/// Give the gates a trial stopped at the answer its benchmark task has for
/// them. Whether it goes on.
pub(crate) fn answer_gates(rt: &Runtime, task: &TaskView, text: &str) -> bool {
    let mut goes_on = false;
    for q in task.questions.iter().filter(|q| q.is_open()) {
        let answer = Answer {
            answer: text.to_string(),
            by: Some("the benchmark task".into()),
            ..Default::default()
        };
        if q.kind != QuestionKind::Gate {
            return false;
        }
        match rt.answer_question(&task.id.to_string(), &q.id.to_string(), answer) {
            Ok(_) => goes_on = true,
            Err(e) => tracing::warn!(task = %task.id, error = %e, "could not answer a trial's gate"),
        }
    }
    goes_on
}

/// Start one trial's task.
pub(crate) fn start_trial(rt: &Runtime, loaded: &Arc<LoadedFactory>, a: Assignment) -> Result<TaskId, RuntimeError> {
    let t = a.test;
    let f = &loaded.factory;
    let forges = &rt.inner.adapters.forges;
    let mut pins = vec![];
    let mut launch_repos = vec![];
    for p in &t.pins {
        // The shorthand form names a host, such as github.com.
        let host = p.forge.to_ascii_lowercase();
        let forge = if forges.contains_key(&host) {
            host
        } else {
            forges
                .iter()
                .find(|(_, forge)| forge.hosts().contains(&host))
                .map(|(n, _)| n.clone())
                .unwrap_or_else(|| host.split('.').next().unwrap_or(DEFAULT_FORGE).to_string())
        };
        let repo = f
            .launch_repo(&p.owner, &p.name, Some(&forge))
            .unwrap_or(ofr_ofs::ResolvedRepo {
                owner: p.owner.clone(),
                name: p.name.clone(),
                code_forge: Some(forge),
            });
        if !launch_repos.contains(&repo) {
            launch_repos.push(repo.clone());
        }
        pins.push((repo, p.commit.clone()));
    }
    let trial = Trial {
        r: a.r,
        suite_slug: a.suite_slug.to_string(),
        pins,
        stage: a.target.stage.clone(),
        task_scope: a.target.worker.is_none() && a.target.stage.is_none(),
        check: a.sealed.as_ref().and(t.check.clone()),
    };
    let view = rt.start_task(
        loaded,
        Start {
            target: a.target.clone(),
            prompt: t.prompt.clone(),
            launch_repos,
            root_spec: None,
            trigger: None,
            payload: None,
            trial: Some(trial),
            sealed: a.sealed,
            labels: Default::default(),
            limit_usd: None,
            submission: None,
        },
    )?;
    Ok(view.id)
}

/// Start a settled trial's correctness judge, on the trial's target. The judge
/// is `loaded`'s.
pub(crate) fn judge_trial(
    inner: &Arc<Inner>,
    loaded: &Arc<LoadedFactory>,
    suite_slug: &str,
    target: &Target,
    test: &TestTask,
    task: &TaskView,
) {
    // A trial that ended in error or was cancelled did not finish its work.
    if matches!(task.state, RunState::Error | RunState::Cancelled) {
        return;
    }
    let Some(root) = task.runs.iter().find(|x| x.parent.is_none()) else {
        return;
    };
    let unit = match (&target.worker, &target.stage) {
        (_, Some(stage)) => {
            let history = task_activity(inner, task.id).unwrap_or_default();
            stage_units(task, &history, |s| s == stage)
                .pop()
                .unwrap_or(ScoreUnit::Task)
        }
        (Some(_), None) => ScoreUnit::Run { run: root.id },
        (None, None) => ScoreUnit::Task,
    };
    let mut judge = correctness(loaded, suite_slug, &test.success_criteria);
    if test.check.is_some() && judge.spec.runner.is_none() {
        // The check looks at the work with the tools it was made with.
        judge.spec.runner = loaded.factory.worker_run_spec(&loaded.view.foreman).runner;
    }
    crate::scoring::start(inner, loaded, task.id, judge, unit, None);
}

/// A run as the API shows it, with each trial's results and a summary per
/// configuration.
fn view(inner: &Inner, r: &Record) -> BenchmarkRunView {
    let store = &inner.adapters.store;
    let mut trials = vec![];
    for t in &r.trials {
        let task = t.task.and_then(|id| store.task(id).ok().flatten());
        let scores = t
            .task
            .and_then(|id| {
                store
                    .scores(&ScoreFilter {
                        task: Some(id),
                        limit: 1000,
                        ..ScoreFilter::default()
                    })
                    .ok()
            })
            .unwrap_or_default();
        let correct = scores
            .iter()
            .find(|s| s.scorer == ofr_ofs::CORRECTNESS && s.status == ScoreStatus::Done)
            .and_then(|s| s.passed);
        let (work, judging) = match &task {
            Some(task) => {
                let sum = |judge: bool| -> Option<f64> {
                    let costs: Vec<f64> = task
                        .runs
                        .iter()
                        .filter(|x| x.scorer.is_some() == judge)
                        .filter_map(|x| x.cost_usd)
                        .collect();
                    (!costs.is_empty()).then(|| costs.iter().sum())
                };
                (sum(false), sum(true))
            }
            None => (None, None),
        };
        let duration_ms = task.as_ref().and_then(|t| {
            let end = t.finished_at?;
            Some(end.duration_since(t.created_at).as_millis().max(0) as u64)
        });
        trials.push(TrialView {
            configuration: t.configuration.clone(),
            task_slug: t.test.task_slug.clone(),
            title: t.test.title.clone(),
            task: t.task,
            state: match (&task, t.cancelled) {
                (Some(task), _) => task.state,
                (None, true) => RunState::Cancelled,
                (None, false) => RunState::Queued,
            },
            correct,
            scores,
            cost_usd: work,
            judge_cost_usd: judging,
            duration_ms,
        });
    }
    let summary = r
        .configurations
        .iter()
        .map(|c| summarize(c, trials.iter().filter(|t| t.configuration == *c).collect()))
        .collect();
    BenchmarkRunView {
        id: r.id,
        factory: r.factory.clone(),
        suite: r.suite.clone(),
        suite_slug: r.suite_slug.clone(),
        target: r.target.clone(),
        parallel: r.parallel,
        sealed: r.sealed.is_some(),
        state: r.state,
        created_at: r.created_at,
        finished_at: r.finished_at,
        trials,
        summary,
    }
}

/// One configuration's row (Warp's rules): averages over finished trials, a
/// missing score is not a zero, total cost includes failed trials and judging,
/// and a scoring error is counted apart from a fail. Cost and time average
/// only trials that succeeded: a trial that failed at once (a refused model,
/// say) would otherwise look cheapest and fastest.
fn summarize(configuration: &str, trials: Vec<&TrialView>) -> ConfigurationSummary {
    let finished: Vec<&&TrialView> = trials.iter().filter(|t| t.state.is_final()).collect();
    let judged: Vec<bool> = trials.iter().filter_map(|t| t.correct).collect();
    let scoring_errors = trials
        .iter()
        .filter(|t| {
            t.scores
                .iter()
                .any(|s| s.scorer == ofr_ofs::CORRECTNESS && s.status == ScoreStatus::Error)
        })
        .count();
    let mut scorers: Vec<ScorerAverage> = vec![];
    for t in &trials {
        for s in t
            .scores
            .iter()
            .filter(|s| s.scorer != ofr_ofs::CORRECTNESS && s.status == ScoreStatus::Done)
        {
            let Some(score) = s.score else { continue };
            match scorers.iter_mut().find(|a| a.scorer == s.scorer) {
                Some(a) => {
                    a.average = (a.average * a.count as f64 + score) / (a.count + 1) as f64;
                    a.count += 1;
                }
                None => scorers.push(ScorerAverage {
                    scorer: s.scorer.clone(),
                    average: score,
                    count: 1,
                }),
            }
        }
    }
    let succeeded: Vec<&&TrialView> = trials.iter().filter(|t| t.state == RunState::Succeeded).collect();
    let costs: Vec<f64> = succeeded.iter().filter_map(|t| t.cost_usd).collect();
    let times: Vec<u64> = succeeded.iter().filter_map(|t| t.duration_ms).collect();
    ConfigurationSummary {
        configuration: configuration.to_string(),
        trials: trials.len(),
        finished: finished.len(),
        succeeded: succeeded.len(),
        correct: judged.iter().filter(|c| **c).count(),
        judged: judged.len(),
        scoring_errors,
        scorers,
        avg_cost_usd: (!costs.is_empty()).then(|| costs.iter().sum::<f64>() / costs.len() as f64),
        avg_duration_ms: (!times.is_empty()).then(|| times.iter().sum::<u64>() / times.len() as u64),
        total_cost_usd: trials
            .iter()
            .map(|t| t.cost_usd.unwrap_or(0.0) + t.judge_cost_usd.unwrap_or(0.0))
            .sum(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trial(state: RunState, cost: f64, ms: u64) -> TrialView {
        TrialView {
            configuration: "c".into(),
            task_slug: "t".into(),
            title: "T".into(),
            task: None,
            state,
            correct: None,
            scores: vec![],
            cost_usd: Some(cost),
            judge_cost_usd: Some(0.01),
            duration_ms: Some(ms),
        }
    }

    #[test]
    fn a_failed_trial_counts_in_total_cost_but_not_in_averages() {
        let ok = trial(RunState::Succeeded, 0.02, 24_000);
        let refused = trial(RunState::Failed, 0.0, 1_000);
        let s = summarize("c", vec![&ok, &refused]);
        assert_eq!((s.finished, s.succeeded), (2, 1));
        assert_eq!(s.avg_cost_usd, Some(0.02));
        assert_eq!(s.avg_duration_ms, Some(24_000));
        assert!((s.total_cost_usd - 0.04).abs() < 1e-9);
        // Only failed trials: no averages, so it is never cheapest or fastest.
        let s = summarize("c", vec![&refused]);
        assert_eq!((s.avg_cost_usd, s.avg_duration_ms), (None, None));
    }
}
