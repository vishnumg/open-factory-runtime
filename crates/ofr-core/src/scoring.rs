//! Scorers (§5.7): judges that evaluate completed work.
//!
//! A scorer judges one unit of a task: a run of a worker its `workers` names,
//! one visit to a stage its `stages` names, or the whole task
//! (`scopeMode: task`). When a unit completes, each scorer that targets it
//! draws once against its `samplingRate`; the draw is a hash of the task, the
//! scorer and the unit, so it comes out the same however often it is made
//! (ofr's choice). A unit completes when a run ends SUCCEEDED or FAILED, when
//! a stage's worker names the edge out of it, or when the task ends SUCCEEDED
//! or FAILED. `ofr score` judges a task's units on demand, whatever the rate.
//!
//! The judge is an ordinary run of the task, under the run it judges, with
//! the scorer's run spec (`scorerDefaults` → scorer, §4). Its sandbox holds
//! the evidence under `/ofr/evidence`: the rubric, a transcript, the result
//! and the diff of each repository the judged runs checked out. Its only tool
//! is `submit_score`. A judge that returns no label is a scoring error, never
//! a failing verdict, and is not tried again.

use std::fmt::Write as _;
use std::sync::Arc;

use jiff::Timestamp;
use ofr_types::{
    Activity, ActivityKind, RunId, RunState, RunView, ScoreRequest, ScoreStatus, ScoreUnit, ScoreView, TaskId, TaskView,
};
use sha2::{Digest, Sha256};

use crate::adapters::{ActivityFilter, ScoreFilter};
use crate::deliverables::Evidence;
use crate::runtime::{
    DiffTarget, Inner, LoadedFactory, Runtime, RuntimeError, TaskCtx, close_run, emit, emit_state, judge_ctx, new_run,
    open_run, projects_of, release_sandboxes, run_diffs, send,
};

/// Where the judge finds the evidence.
pub const EVIDENCE: &str = "/ofr/evidence";
/// Tool output in a transcript is cut to this many bytes (ofr's choice).
const MAX_TOOL_OUTPUT: usize = 8 * 1024;
/// A diff is cut to this many bytes (ofr's choice).
const MAX_DIFF: usize = 200 * 1024;

/// A scorer and its judge's run spec.
#[derive(Clone)]
pub(crate) struct Judge {
    pub scorer: ofr_ofs::Scorer,
    pub spec: ofr_ofs::RunSpec,
}

impl Judge {
    /// A factory scorer, by slug.
    pub fn of(factory: &LoadedFactory, slug: &str) -> Self {
        Self {
            scorer: factory.factory.scorers[slug].clone(),
            spec: factory.factory.scorer_run_spec(slug),
        }
    }
}

/// Whether a unit is judged, for a scorer's `samplingRate` (a percentage).
pub(crate) fn sampled(rate: f64, task: TaskId, scorer: &str, unit: &ScoreUnit) -> bool {
    if rate >= 100.0 {
        return true;
    }
    if rate <= 0.0 {
        return false;
    }
    let mut h = Sha256::new();
    h.update(task.0.as_bytes());
    h.update(scorer.as_bytes());
    h.update([0]);
    h.update(unit.key().as_bytes());
    let n = u64::from_be_bytes(h.finalize()[..8].try_into().unwrap());
    ((n % 10_000) as f64) < rate * 100.0
}

/// Whether a run's or task's end makes it a unit to judge automatically.
fn eligible(state: RunState) -> bool {
    matches!(state, RunState::Succeeded | RunState::Failed)
}

/// Whether the factory's scorers leave a task alone: a judge's own, or a test
/// run of an improvement round, where only the known right outcome counts.
fn only_correctness(ctx: &TaskCtx) -> bool {
    ctx.judge.is_some() || ctx.trial.as_ref().is_some_and(|t| t.r.round.is_some())
}

/// A run ended: the scorers that target its worker judge it.
pub(crate) fn run_ended(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, run: &RunView) {
    if ctx.replaying() || only_correctness(ctx) || run.scorer.is_some() || !eligible(run.state) {
        return;
    }
    let unit = ScoreUnit::Run { run: run.id };
    for s in ctx.factory.factory.scorers.values() {
        let targets = s.file.workers.as_ref().is_some_and(|w| w.contains(&run.worker));
        if targets && (ctx.trial.is_some() || sampled(s.file.sampling_rate, ctx.id, &s.file.name, &unit)) {
            start(
                inner,
                &ctx.factory,
                ctx.id,
                Judge::of(&ctx.factory, &s.slug),
                unit.clone(),
                None,
            );
        }
    }
}

/// A stage's worker named the edge out of it: the scorers that target the
/// stage judge this visit. `run` is the run that did the stage's work, and
/// `seq` is where its `stage_finished` was recorded. The run's diffs are
/// kept too when a worker scorer targets its `worker`, while its sandbox is
/// surely there to read.
pub(crate) async fn stage_finished(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    stage: &str,
    run: RunId,
    worker: &str,
    target: Option<DiffTarget>,
    seq: Option<u64>,
) {
    let Some(seq) = seq else { return };
    if only_correctness(ctx) {
        return;
    }
    let unit = ScoreUnit::Stage {
        stage: stage.to_string(),
        run,
        finished: seq,
    };
    let scorers: Vec<_> = ctx
        .factory
        .factory
        .scorers
        .values()
        .filter(|s| s.file.stages.as_ref().is_some_and(|st| st.iter().any(|x| x == stage)))
        .filter(|s| ctx.trial.is_some() || sampled(s.file.sampling_rate, ctx.id, &s.file.name, &unit))
        .map(|s| s.slug.clone())
        .collect();
    let worker_scored = ctx
        .factory
        .factory
        .scorers
        .values()
        .any(|s| s.file.workers.as_ref().is_some_and(|w| w.iter().any(|x| x == worker)));
    if scorers.is_empty() && !worker_scored {
        return;
    }
    // The stage's run goes on, so its repositories are read now.
    let diffs = run_diffs(inner, ctx, target).await;
    if worker_scored && let Some(diffs) = &diffs {
        save_diffs(inner, run, diffs);
    }
    for slug in scorers {
        let judge = Judge::of(&ctx.factory, &slug);
        start(inner, &ctx.factory, ctx.id, judge, unit.clone(), diffs.clone());
    }
}

/// The task ended: task scorers judge the whole tree.
pub(crate) fn task_ended(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, root: &RunView) {
    if only_correctness(ctx) || !eligible(root.state) {
        return;
    }
    // A trial covers the whole task only in a suite with `scopeMode: task`.
    let sample = match &ctx.trial {
        Some(t) => t.task_scope,
        None => true,
    };
    for s in ctx.factory.factory.scorers.values() {
        let draw = || match &ctx.trial {
            Some(_) => sample,
            None => sampled(s.file.sampling_rate, ctx.id, &s.file.name, &ScoreUnit::Task),
        };
        if is_task_scorer(s) && draw() {
            let judge = Judge::of(&ctx.factory, &s.slug);
            start(inner, &ctx.factory, ctx.id, judge, ScoreUnit::Task, None);
        }
    }
}

fn is_task_scorer(s: &ofr_ofs::Scorer) -> bool {
    s.file.scope_mode.as_deref() == Some("task")
}

/// Record a pending score and start its judge. `diffs` are the repositories'
/// diffs as they were when the unit completed, when they were read then;
/// otherwise the judged runs' last diffs are used.
pub(crate) fn start(
    inner: &Arc<Inner>,
    factory: &Arc<LoadedFactory>,
    task: TaskId,
    judge: Judge,
    unit: ScoreUnit,
    diffs: Option<Vec<(String, String)>>,
) -> ScoreView {
    let scorer = &judge.scorer;
    let view = ScoreView {
        task,
        factory: factory.view.name.clone(),
        scorer: scorer.file.name.clone(),
        unit,
        status: ScoreStatus::Pending,
        label: None,
        score: None,
        passed: None,
        reasoning: None,
        error: None,
        scorer_run: None,
        cost_usd: None,
        created_at: Timestamp::now(),
        finished_at: None,
    };
    if let Err(e) = inner.adapters.store.put_score(&view) {
        tracing::error!(task = %task, error = %format!("{e:#}"), "could not record a score");
        return view;
    }
    let inner = inner.clone();
    let factory = factory.clone();
    let pending = view.clone();
    tokio::spawn(async move { run_judge(&inner, factory, judge, pending, diffs).await });
    view
}

/// Run the judge and record its verdict.
async fn run_judge(
    inner: &Arc<Inner>,
    factory: Arc<LoadedFactory>,
    judge: Judge,
    mut view: ScoreView,
    diffs: Option<Vec<(String, String)>>,
) {
    let store = &inner.adapters.store;
    let scorer = judge.scorer;
    let task = match store.task(view.task) {
        Ok(Some(t)) => t,
        _ => return,
    };
    let Some(root) = task.runs.iter().find(|r| r.parent.is_none()).map(|r| r.id) else {
        return;
    };
    let under = view.unit.run().unwrap_or(root);
    let labels: Vec<String> = scorer.file.labels.iter().map(|l| l.value.clone()).collect();
    let files = match evidence(inner, &task, &scorer, &view.unit, diffs) {
        Ok(f) => f,
        Err(e) => {
            tracing::error!(task = %view.task, error = %format!("{e:#}"), "could not gather a scorer's evidence");
            vec![]
        }
    };
    let check = match scorer.slug == ofr_ofs::CORRECTNESS && task.sealed {
        true => crate::sealed::Check::of(inner, task.id).unwrap_or_else(|e| {
            tracing::error!(task = %view.task, error = %format!("{e:#}"), "could not read a trial's check");
            None
        }),
        false => None,
    };
    let checked = check.is_some();
    let ctx = judge_ctx(
        inner,
        view.task,
        factory.clone(),
        projects_of(inner, &task),
        labels.clone(),
        files,
        check,
    );
    let mut run = new_run(view.task, Some(under), &scorer.file.name, None);
    run.scorer = Some(scorer.file.name.clone());
    view.scorer_run = Some(run.id);
    let _ = store.put_score(&view);
    let _ = store.put_run(&run);
    emit_state(inner, &ctx, &run);

    let spec = judge.spec;
    let mut prompt = prompt(&scorer, &view.unit, &task);
    if checked {
        let _ = write!(
            prompt,
            "\nA script checked the result and succeeded. {place}/project is the repository as the work left it, \
             {place}/check.txt is what the script printed, and files it made are in {place} too.\n",
            place = crate::sealed::CHECKED
        );
    }
    let (run, verdict) = match open_run(inner, &ctx, run, &spec).await {
        Err(run) => {
            let failed = ctx.check.as_ref().and_then(|c| c.failed.lock().unwrap().take());
            let verdict = failed.map(|said| {
                (
                    "fail".to_string(),
                    format!("The task's check did not succeed:\n\n{said}"),
                )
            });
            (*run, verdict)
        }
        Ok(mut live) => {
            let point = live.point.clone();
            let r = send(inner, &ctx, &mut live, &prompt).await.map(|_| ());
            let run = close_run(inner, &ctx, live, r).await;
            let verdict = point.lock().unwrap().score.take();
            (run, verdict)
        }
    };
    release_sandboxes(inner, &ctx).await;

    view.cost_usd = run.cost_usd;
    view.finished_at = Some(Timestamp::now());
    let label = verdict
        .as_ref()
        .and_then(|(l, _)| scorer.file.labels.iter().find(|x| &x.value == l));
    match (label, verdict) {
        (Some(label), Some((_, reasoning))) => {
            let passed = label.score >= scorer.file.passing_score;
            view.status = ScoreStatus::Done;
            view.label = Some(label.value.clone());
            view.score = Some(label.score);
            view.passed = Some(passed);
            view.reasoning = Some(reasoning.clone()).filter(|r| !r.is_empty());
            let _ = store.put_score(&view);
            emit(
                inner,
                &ctx,
                Some(under),
                ActivityKind::ScoreRecorded {
                    scorer: view.scorer.clone(),
                    unit: view.unit.clone(),
                    label: label.value.clone(),
                    score: label.score,
                    passed,
                    reasoning,
                },
            );
        }
        _ => {
            let error = match run.state {
                RunState::Succeeded => "the judge ended without calling submit_score".to_string(),
                state => format!(
                    "the judge's run ended {state}{}",
                    run.reason.map(|r| format!(": {r}")).unwrap_or_default()
                ),
            };
            view.status = ScoreStatus::Error;
            view.error = Some(error.clone());
            let _ = store.put_score(&view);
            emit(
                inner,
                &ctx,
                Some(under),
                ActivityKind::ScoringFailed {
                    scorer: view.scorer.clone(),
                    unit: view.unit.clone(),
                    error,
                },
            );
        }
    }
}

/// What the judge is asked.
fn prompt(scorer: &ofr_ofs::Scorer, unit: &ScoreUnit, task: &TaskView) -> String {
    let what = match unit {
        ScoreUnit::Run { run } => {
            let worker = task.runs.iter().find(|r| r.id == *run).map(|r| r.worker.as_str());
            format!("one run of the worker `{}`", worker.unwrap_or("?"))
        }
        ScoreUnit::Stage { stage, .. } => format!("one visit to the blueprint stage `{stage}`"),
        ScoreUnit::Task => "a whole task, every run in it".into(),
    };
    let mut p = format!(
        "You are the judge for the scorer \"{}\" of the factory `{}`. Judge {what} against the rubric.\n\n\
         The evidence is in {EVIDENCE}:\n\
         - rubric.md: the rubric and the labels you can give\n\
         - transcript.md: what the agents wrote and did, tool calls and results included\n\
         - result.md: the final result\n\
         - diffs/: what changed in each repository, from the commit it was checked out at (absent when nothing did)\n\
         - deliverables/: the files the agents handed over, and list.md, which names them and any links \
         (absent when they handed over nothing)\n\n\
         Read the evidence; change nothing. Then call the `submit_score` tool of the `ofr` MCP server once, \
         with the `label` that fits and your `reasoning` in a few sentences that point at the evidence, \
         and end your turn.\n\nLabels:\n",
        scorer.file.name, task.factory
    );
    for l in &scorer.file.labels {
        let _ = write!(p, "- `{}` (score {})", l.value, l.score);
        if let Some(d) = &l.description {
            let _ = write!(p, ": {d}");
        }
        p.push('\n');
    }
    let _ = write!(p, "\nRubric:\n\n{}\n", scorer.rubric.trim());
    p
}

/// The evidence files for a judge, by their path in its sandbox.
fn evidence(
    inner: &Inner,
    task: &TaskView,
    scorer: &ofr_ofs::Scorer,
    unit: &ScoreUnit,
    diffs: Option<Vec<(String, String)>>,
) -> anyhow::Result<Vec<(String, Evidence)>> {
    let history = task_activity(inner, task.id)?;
    let judges: Vec<RunId> = task.runs.iter().filter(|r| r.scorer.is_some()).map(|r| r.id).collect();
    let mut files = vec![];

    let mut rubric = format!("# {}\n\n{}\n\n## Labels\n\n", scorer.file.name, scorer.rubric.trim());
    for l in &scorer.file.labels {
        let _ = write!(rubric, "- `{}`: score {}", l.value, l.score);
        if let Some(d) = &l.description {
            let _ = write!(rubric, ", {d}");
        }
        rubric.push('\n');
    }
    let _ = writeln!(rubric, "\nPassing score: {}", scorer.file.passing_score);
    files.push((format!("{EVIDENCE}/rubric.md"), Evidence::Text(rubric)));

    let (items, result, diffs): (Vec<&Activity>, String, Vec<(String, String)>) = match unit {
        ScoreUnit::Run { run } => (
            history.iter().filter(|a| a.run == Some(*run)).collect(),
            task.runs
                .iter()
                .find(|r| r.id == *run)
                .and_then(|r| r.result.clone())
                .unwrap_or_default(),
            diffs.unwrap_or_else(|| stored_diffs(inner, *run)),
        ),
        ScoreUnit::Stage { stage, run, finished } => {
            let started = history
                .iter()
                .filter(|a| a.seq < *finished)
                .rfind(|a| matches!(&a.kind, ActivityKind::StageStarted { stage: s, .. } if s == stage))
                .map(|a| a.seq)
                .unwrap_or(0);
            let outputs = history.iter().find_map(|a| match &a.kind {
                ActivityKind::StageFinished { outputs, .. } if a.seq == *finished => outputs.clone(),
                _ => None,
            });
            (
                history
                    .iter()
                    .filter(|a| a.seq >= started && a.seq <= *finished)
                    .filter(|a| !a.run.is_some_and(|r| judges.contains(&r)))
                    .collect(),
                outputs.unwrap_or_default(),
                diffs.unwrap_or_else(|| stored_diffs(inner, *run)),
            )
        }
        ScoreUnit::Task => {
            let mut all = vec![];
            for r in task.runs.iter().filter(|r| r.scorer.is_none()) {
                for (name, diff) in stored_diffs(inner, r.id) {
                    all.push((format!("{}-{name}", r.id.short()), diff));
                }
            }
            (
                history
                    .iter()
                    .filter(|a| !a.run.is_some_and(|r| judges.contains(&r)))
                    .filter(|a| {
                        !matches!(
                            a.kind,
                            ActivityKind::ScoreRecorded { .. } | ActivityKind::ScoringFailed { .. }
                        )
                    })
                    .collect(),
                task.runs
                    .iter()
                    .find(|r| r.parent.is_none())
                    .and_then(|r| r.result.clone())
                    .unwrap_or_default(),
                all,
            )
        }
    };
    files.push((
        format!("{EVIDENCE}/transcript.md"),
        Evidence::Text(transcript(task, &items)),
    ));
    let result = if result.trim().is_empty() {
        "(no result)\n".to_string()
    } else {
        format!("{}\n", result.trim_end())
    };
    files.push((format!("{EVIDENCE}/result.md"), Evidence::Text(result)));
    for (name, diff) in diffs.into_iter().filter(|(_, d)| !d.trim().is_empty()) {
        files.push((format!("{EVIDENCE}/diffs/{name}.diff"), Evidence::Text(diff)));
    }
    if task.sealed {
        // Its forge knows nothing of them.
        let pulls = serde_json::to_string_pretty(&crate::sealed::pulls(inner, task.id)?)?;
        files.push((format!("{EVIDENCE}/pull-requests.json"), Evidence::Text(pulls)));
    }
    let delivered: Vec<_> = items
        .iter()
        .filter_map(|a| match &a.kind {
            ActivityKind::Delivered { deliverable } => Some(deliverable.as_ref()),
            _ => None,
        })
        .collect();
    for (name, body) in crate::deliverables::evidence(inner, task.id, &delivered) {
        files.push((format!("{EVIDENCE}/deliverables/{name}"), body));
    }
    Ok(files)
}

/// Each finished visit to a stage `wanted` accepts, as a unit.
pub(crate) fn stage_units(task: &TaskView, history: &[Activity], wanted: impl Fn(&str) -> bool) -> Vec<ScoreUnit> {
    let mut out = vec![];
    for a in history {
        let ActivityKind::StageFinished { stage, .. } = &a.kind else {
            continue;
        };
        let (Some(driver), true) = (a.run, wanted(stage)) else {
            continue;
        };
        // The stage's run: a child run of the driver at that stage, or the driver itself.
        let run = task
            .runs
            .iter()
            .find(|r| r.scorer.is_none() && r.parent == Some(driver) && r.stage.as_deref() == Some(stage))
            .map(|r| r.id)
            .unwrap_or(driver);
        out.push(ScoreUnit::Stage {
            stage: stage.clone(),
            run,
            finished: a.seq,
        });
    }
    out
}

/// A transcript, in Markdown, of activity items.
pub(crate) fn transcript(task: &TaskView, items: &[&Activity]) -> String {
    let worker = |run: Option<RunId>| {
        run.and_then(|id| task.runs.iter().find(|r| r.id == id))
            .map(|r| format!("{} ({})", r.worker, r.id.short()))
            .unwrap_or_else(|| "ofr".into())
    };
    let mut out = format!("# Transcript\n\nTask {}: {}\n", task.id.short(), task.prompt.trim());
    let mut current: Option<Option<RunId>> = None;
    for a in items {
        if current != Some(a.run) {
            let _ = write!(out, "\n## {}\n\n", worker(a.run));
            current = Some(a.run);
        }
        let line = match &a.kind {
            ActivityKind::Message { text, .. } => format!("**Agent:** {}\n", text.trim()),
            ActivityKind::ToolCall { name, input, .. } => {
                let input = serde_json::to_string(input).unwrap_or_default();
                format!("**Tool call** `{name}`: `{}`\n", cut(&input, MAX_TOOL_OUTPUT))
            }
            ActivityKind::ToolResult { output, is_error, .. } => format!(
                "**Tool result**{}:\n\n```\n{}\n```\n",
                if *is_error { " (error)" } else { "" },
                cut(output.trim_end(), MAX_TOOL_OUTPUT)
            ),
            ActivityKind::StageStarted { stage, worker, .. } => format!("*Stage `{stage}` started ({worker}).*\n"),
            ActivityKind::StageFinished { stage, to, outputs } => format!(
                "*Stage `{stage}` finished, to `{to}`.*{}\n",
                outputs
                    .as_ref()
                    .map(|o| format!(" Outputs: {}", o.trim()))
                    .unwrap_or_default()
            ),
            ActivityKind::GateOpened { gate, stage, note, .. } => format!(
                "*Gate `{gate}` of `{stage}` opened.*{}\n",
                note.as_ref().map(|n| format!(" Note: {n}")).unwrap_or_default()
            ),
            ActivityKind::RetryAsked { reason, .. } => {
                format!(
                    "*The work was cut off, and a person was asked whether to try again:* {}\n",
                    reason.trim()
                )
            }
            ActivityKind::LimitReached { reason, .. } => {
                format!(
                    "*A spending limit was reached, and a person was asked:* {}\n",
                    reason.trim()
                )
            }
            ActivityKind::Delivered { deliverable } => format!("*Delivered: {}*\n", deliverable.title.trim()),
            ActivityKind::DecisionAsked { prompt, .. } => format!("*A person was asked:* {}\n", prompt.trim()),
            ActivityKind::Answered { answer, .. } => format!("*A person answered:* {}\n", answer.trim()),
            ActivityKind::UserMessage { text, .. } => format!("**Person:** {}\n", text.trim()),
            ActivityKind::RepoCheckedOut { repo, commit, .. } => format!("*Checked out {repo} at {commit}.*\n"),
            ActivityKind::SetupCommand { command, exit_code, .. } => {
                format!("*Setup command `{command}` exited {exit_code}.*\n")
            }
            ActivityKind::RunState {
                state, reason: Some(r), ..
            } => format!("*Run {state}: {r}.*\n"),
            ActivityKind::RunState { state, .. } if state.is_final() => format!("*Run {state}.*\n"),
            ActivityKind::Result { text: Some(t), .. } => format!("**Result:** {}\n", t.trim()),
            _ => continue,
        };
        out.push_str(&line);
        out.push('\n');
    }
    out
}

fn cut(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}… [cut at {max} bytes]", &s[..end])
}

/// A task's activity, oldest first.
pub(crate) fn task_activity(inner: &Inner, task: TaskId) -> anyhow::Result<Vec<Activity>> {
    let filter = ActivityFilter {
        task: Some(task),
        ..Default::default()
    };
    let mut all: Vec<Activity> = vec![];
    loop {
        let after = all.last().map(|a| a.seq).unwrap_or(0);
        let page = inner.adapters.store.activity(&filter, after, 1000)?;
        if page.is_empty() {
            return Ok(all);
        }
        all.extend(page);
    }
}

/// The repositories a run checked out: where, and at which commit.
pub(crate) fn checkouts(inner: &Inner, task: TaskId, run: RunId) -> Vec<(String, String)> {
    let Ok(history) = task_activity(inner, task) else {
        return vec![];
    };
    let mut out: Vec<(String, String)> = vec![];
    for a in history.iter().filter(|a| a.run == Some(run)) {
        if let ActivityKind::RepoCheckedOut { path, commit, .. } = &a.kind {
            out.retain(|(p, _)| p != path);
            out.push((path.clone(), commit.clone()));
        }
    }
    out
}

fn diffs_dir(inner: &Inner, run: RunId) -> std::path::PathBuf {
    inner
        .adapters
        .store
        .blob_dir()
        .join("runs")
        .join(run.to_string())
        .join("diffs")
}

/// Keep a run's diffs, replacing the ones kept before: a sandbox read with
/// nothing changed clears them. Callers that could not read the sandbox
/// leave them as they are.
pub(crate) fn save_diffs(inner: &Inner, run: RunId, diffs: &[(String, String)]) {
    let dir = diffs_dir(inner, run);
    let _ = std::fs::remove_dir_all(&dir);
    if diffs.iter().all(|(_, d)| d.trim().is_empty()) {
        return;
    }
    if let Err(e) = std::fs::create_dir_all(&dir) {
        tracing::warn!(run = %run, error = %e, "could not keep a run's diffs");
        return;
    }
    for (name, diff) in diffs.iter().filter(|(_, d)| !d.trim().is_empty()) {
        let body = cut(diff, MAX_DIFF);
        if let Err(e) = std::fs::write(dir.join(format!("{name}.diff")), body) {
            tracing::warn!(run = %run, error = %e, "could not keep a run's diff");
        }
    }
}

fn stored_diffs(inner: &Inner, run: RunId) -> Vec<(String, String)> {
    let Ok(entries) = std::fs::read_dir(diffs_dir(inner, run)) else {
        return vec![];
    };
    let mut out: Vec<(String, String)> = entries
        .flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().strip_suffix(".diff")?.to_string();
            Some((name, std::fs::read_to_string(e.path()).ok()?))
        })
        .collect();
    out.sort();
    out
}

/// Judges an earlier ofrd left working end as scoring errors: a judge is
/// never resumed (ofr's choice; scores are not retried).
pub(crate) fn sweep(inner: &Inner) {
    let store = &inner.adapters.store;
    let filter = ScoreFilter {
        status: Some(ScoreStatus::Pending),
        limit: usize::MAX >> 1,
        ..ScoreFilter::default()
    };
    let Ok(pending) = store.scores(&filter) else { return };
    let now = Timestamp::now();
    for mut score in pending {
        let why = "ofrd stopped before the judge finished";
        if let (Some(id), Ok(Some(task))) = (score.scorer_run, store.task(score.task))
            && let Some(mut run) = task.runs.into_iter().find(|r| r.id == id && !r.state.is_final())
        {
            run.state = RunState::Error;
            run.reason = Some(why.into());
            run.finished_at = Some(now);
            let _ = store.put_run(&run);
        }
        score.status = ScoreStatus::Error;
        score.error = Some(why.into());
        score.finished_at = Some(now);
        let _ = store.put_score(&score);
    }
}

impl Runtime {
    /// Judge a task now, whatever the scorers' sampling rates (`ofr score`).
    /// The factory as it is added now provides the scorers. Each unit gets a
    /// pending score, which replaces any earlier score of it.
    pub fn score(&self, id: &str, request: ScoreRequest) -> Result<Vec<ScoreView>, RuntimeError> {
        let task = self.task(id)?;
        if task.is_try {
            return Err(RuntimeError::Conflict(
                "a try is judged by its own factory's scorers when it ends, not on demand".into(),
            ));
        }
        let loaded = self.loaded(&task.factory)?;
        let f = &loaded.factory;
        if f.scorers.is_empty() {
            return Err(RuntimeError::Invalid(format!(
                "factory `{}` has no scorers (§5.7)",
                task.factory
            )));
        }
        let scorers: Vec<&ofr_ofs::Scorer> = match &request.scorer {
            Some(name) => vec![f.scorers.values().find(|s| s.file.name == *name).ok_or_else(|| {
                RuntimeError::NotFound(format!(
                    "factory `{}` has no scorer named `{name}`; it has {}",
                    task.factory,
                    f.scorers
                        .values()
                        .map(|s| format!("`{}`", s.file.name))
                        .collect::<Vec<_>>()
                        .join(", ")
                ))
            })?],
            None => f.scorers.values().collect(),
        };
        let runs: Vec<&RunView> = task.runs.iter().filter(|r| r.scorer.is_none()).collect();
        let only = match &request.run {
            Some(r) => {
                let r = r.to_ascii_lowercase();
                let found: Vec<&&RunView> = runs
                    .iter()
                    .filter(|x| x.id.to_string() == r || x.id.0.simple().to_string().starts_with(&r))
                    .collect();
                match found.as_slice() {
                    [one] => Some(**one),
                    [] => {
                        return Err(RuntimeError::NotFound(format!(
                            "task {} has no run {r}",
                            task.id.short()
                        )));
                    }
                    _ => return Err(RuntimeError::Invalid(format!("`{r}` matches more than one run"))),
                }
            }
            None => None,
        };
        let history = task_activity(&self.inner, task.id)?;
        let mut units: Vec<(String, ScoreUnit)> = vec![];
        for s in &scorers {
            if let Some(workers) = &s.file.workers {
                for r in runs
                    .iter()
                    .filter(|r| r.state.is_final() && workers.contains(&r.worker))
                {
                    if only.is_none_or(|o| o.id == r.id) {
                        units.push((s.slug.clone(), ScoreUnit::Run { run: r.id }));
                    }
                }
            }
            if let Some(stages) = &s.file.stages {
                for unit in stage_units(&task, &history, |st| stages.iter().any(|x| x == st)) {
                    if only.is_none_or(|o| unit.run() == Some(o.id)) {
                        units.push((s.slug.clone(), unit));
                    }
                }
            }
            if is_task_scorer(s) && only.is_none() && task.state.is_final() {
                units.push((s.slug.clone(), ScoreUnit::Task));
            }
        }
        if units.is_empty() {
            let what = match only {
                Some(r) => format!("run {} (worker `{}`)", r.id.short(), r.worker),
                None => format!("task {}", task.id.short()),
            };
            return Err(RuntimeError::Invalid(format!(
                "no {} judges {what} yet: scorers judge runs of their `workers` once they end, visits to their \
                 `stages` once they finish, and, with `scopeMode: task`, the task once it ends",
                match &request.scorer {
                    Some(n) => format!("scorer `{n}`"),
                    None => "scorer".into(),
                },
            )));
        }
        Ok(units
            .into_iter()
            .map(|(slug, unit)| start(&self.inner, &loaded, task.id, Judge::of(&loaded, &slug), unit, None))
            .collect())
    }

    /// Scores that match `filter`, newest first.
    pub fn scores(&self, filter: &ScoreFilter) -> Result<Vec<ScoreView>, RuntimeError> {
        if let Some(f) = &filter.factory {
            self.factory(f)?;
        }
        Ok(self.inner.adapters.store.scores(filter)?)
    }

    /// A task's scores, newest first.
    pub fn task_scores(&self, id: &str) -> Result<Vec<ScoreView>, RuntimeError> {
        let task = self.task(id)?;
        Ok(self.inner.adapters.store.scores(&ScoreFilter {
            task: Some(task.id),
            limit: 1000,
            ..ScoreFilter::default()
        })?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sampling_is_stable_and_follows_the_rate() {
        let unit = |i: usize| ScoreUnit::Stage {
            stage: "s".into(),
            run: RunId::new(),
            finished: i as u64,
        };
        let task = TaskId::new();
        assert!(sampled(100.0, task, "x", &ScoreUnit::Task));
        assert!(!sampled(0.0, task, "x", &ScoreUnit::Task));
        let u = unit(1);
        assert_eq!(sampled(50.0, task, "x", &u), sampled(50.0, task, "x", &u));
        let hits = (0..2000).filter(|i| sampled(25.0, task, "x", &unit(*i))).count();
        assert!((400..600).contains(&hits), "{hits}");
    }

    #[test]
    fn cuts_on_a_char_boundary() {
        assert_eq!(cut("abc", 5), "abc");
        assert!(cut("ééé", 3).starts_with("é…"));
    }
}
