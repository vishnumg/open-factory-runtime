//! Driving a blueprint scope (§5.3).
//!
//! Core holds the position and starts every run. The scope's worker decides:
//! it names each edge with `finish_stage`, and the stage's worker opens gates
//! with `open_gate`. Inline stages are messages in the scope worker's session;
//! other stages are child runs, and a later visit continues the same worker's
//! child run, as Warp does ("the coordinator continues that worker's existing
//! conversation").

use std::collections::HashMap;
use std::sync::Arc;

use jiff::Timestamp;
use ofr_types::{ActivityKind, QuestionId, QuestionView, RunState};

use crate::blueprint::{self, END, Kind, START, Scope};
use crate::control::{Drive, Finish};
use crate::journal::Step;
use crate::runtime::{
    Inner, Live, Stop, TaskCtx, ask, close_run, emit, new_run, open_run, record, refresh_task, save_run, send,
};

/// Where a scope is entered.
pub(crate) enum Entry {
    /// At `start`, with the request: the trigger's prompt, or the inputs of a nested scope.
    Start(String),
    /// At a stage, with its inputs, for a stage-targeted trigger (§5.4).
    At { stage: String, inputs: String },
}

/// The child runs of a scope, by worker, kept for later visits.
type Children = HashMap<String, Live>;

/// Drive a nested `scope` in `driver`'s session until it reaches `end`; returns
/// the outputs named on the edge to `end`, the scope's result.
async fn drive(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    driver: &mut Live,
    scope: Scope<'_>,
    entry: Entry,
) -> Result<String, Stop> {
    let mut children = Children::new();
    let result = walk(inner, ctx, driver, scope, entry, &mut children).await;
    // Child runs live as long as their scope: a later visit continues them.
    close_children(inner, ctx, children, result.as_ref().err()).await;
    result
}

/// Close a scope's child runs, as cancelled when that is what stopped it.
async fn close_children(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, children: Children, stop: Option<&Stop>) {
    let outcome = match stop {
        Some(stop) if stop.state == RunState::Cancelled => Err(Stop::cancelled()),
        _ => Ok(()),
    };
    for (_, child) in children {
        close_run(inner, ctx, child, outcome.clone()).await;
    }
}

async fn walk(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    driver: &mut Live,
    scope: Scope<'_>,
    entry: Entry,
    children: &mut Children,
) -> Result<String, Stop> {
    let factory = &ctx.factory.factory;
    let (mut current, mut inputs, mut intro) = match entry {
        Entry::Start(request) => {
            let message = blueprint::start_message(&scope, &request);
            let finish = edge(inner, ctx, driver, &scope, START, false, vec![], message).await?;
            emit(
                inner,
                ctx,
                Some(driver.run.id),
                ActivityKind::StageFinished {
                    stage: START.into(),
                    to: finish.to.clone(),
                    outputs: None,
                },
            );
            (finish.to, finish.inputs, None)
        }
        Entry::At { stage, inputs } => (stage, Some(inputs), Some(blueprint::scope_intro(&scope))),
    };

    loop {
        let stage = scope
            .get(&current)
            .ok_or_else(|| Stop::failed(format!("the blueprint has no stage `{current}` in this scope")))?;
        let kind = scope.kind(stage);
        set_position(inner, ctx, &current, stage.display_name.as_deref());
        driver.run.stage = Some(current.clone());
        save_run(inner, ctx, &driver.run);
        emit(
            inner,
            ctx,
            Some(driver.run.id),
            ActivityKind::StageStarted {
                stage: current.clone(),
                worker: stage.worker.clone(),
                execution: kind.as_str().into(),
                inputs: inputs.clone(),
            },
        );
        let gates: Vec<_> = stage.gates.iter().map(|(n, g)| (n.clone(), g.clone())).collect();

        let (finish, outputs) = match kind {
            Kind::Inline => {
                let mut message = intro.take().map(|i| i + "\n").unwrap_or_default();
                message.push_str(&blueprint::inline_message(
                    &scope,
                    factory,
                    &current,
                    stage,
                    inputs.as_deref(),
                ));
                let finish = edge(inner, ctx, driver, &scope, &current, true, gates, message).await?;
                let outputs = finish.outputs.clone();
                (finish, outputs)
            }
            Kind::Child | Kind::Nested => {
                let child = match children.remove(&stage.worker) {
                    Some(c) => c,
                    None => {
                        let run = child_run(inner, ctx, driver, &stage.worker, &current)?;
                        let spec = ctx.run_spec(&stage.worker);
                        open_run(inner, ctx, run, &spec)
                            .await
                            .map_err(|run| stage_failed(&current, &run.worker, run.state, run.reason.clone()))?
                    }
                };
                let mut child = child;
                child.run.stage = Some(current.clone());
                save_run(inner, ctx, &child.run);
                let done = if kind == Kind::Child {
                    let message = blueprint::child_message(factory, &current, stage, scope.worker, inputs.as_deref());
                    child_stage(inner, ctx, &mut child, &current, scope.worker, gates.clone(), message).await
                } else {
                    let nested = Scope::nested(&current, stage)
                        .ok_or_else(|| Stop::failed(format!("stage `{current}` is not a nested scope")))?;
                    let request = inputs.clone().unwrap_or_default();
                    let done = Box::pin(drive(inner, ctx, &mut child, nested, Entry::Start(request))).await;
                    // The nested scope's driver returns the scope's result.
                    if let Ok(o) = &done {
                        child.run.result = Some(o.clone());
                        save_run(inner, ctx, &child.run);
                    }
                    done.map(|o| (o, vec![]))
                };
                let (outputs, answers) = match done {
                    Ok(d) => {
                        children.insert(stage.worker.clone(), child);
                        d
                    }
                    Err(stop) => {
                        let run = close_run(inner, ctx, child, Err(stop.clone())).await;
                        return Err(if stop.state == RunState::Cancelled {
                            stop
                        } else {
                            stage_failed(&current, &run.worker, run.state, run.reason)
                        });
                    }
                };
                set_position(inner, ctx, &current, stage.display_name.as_deref());
                let mut message = intro.take().map(|i| i + "\n").unwrap_or_default();
                message.push_str(&blueprint::after_message(&scope, &current, stage, &outputs, &answers));
                // A nested scope's gates are checked by this scope's worker, after the group returns (Warp).
                let own = if kind == Kind::Nested { gates } else { vec![] };
                let finish = edge(inner, ctx, driver, &scope, &current, false, own, message).await?;
                (finish, Some(outputs))
            }
        };

        let seq = emit(
            inner,
            ctx,
            Some(driver.run.id),
            ActivityKind::StageFinished {
                stage: current.clone(),
                to: finish.to.clone(),
                outputs: outputs.clone(),
            },
        );
        let did = match children.get(&stage.worker) {
            Some(child) if kind != Kind::Inline => child,
            _ => &*driver,
        };
        if let Some(outputs) = &outputs {
            crate::rounds::handed_on(inner, ctx, &did.run.worker, outputs);
        }
        let (worker, target) = (did.run.worker.clone(), did.diff_target());
        crate::scoring::stage_finished(inner, ctx, &current, did.run.id, &worker, target, seq).await;
        // A benchmark trial of a stage ends when the stage does (§5.8).
        if finish.to == END || ctx.trial.as_ref().and_then(|t| t.stage.as_deref()) == Some(current.as_str()) {
            return Ok(finish.outputs.or(outputs).unwrap_or_default());
        }
        current = finish.to;
        inputs = finish.inputs;
    }
}

/// A new child run of the scope's worker for a stage, or, while replaying the
/// journal after a restart, the one created before.
fn child_run(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    driver: &Live,
    worker: &str,
    stage: &str,
) -> Result<ofr_types::RunView, Stop> {
    if ctx.replaying() {
        match ctx.next_step(driver.run.id) {
            None => {}
            Some(Step::Child { run }) => {
                let stored = inner
                    .adapters
                    .store
                    .task(ctx.id)
                    .ok()
                    .flatten()
                    .and_then(|t| t.runs.into_iter().find(|r| r.id == run));
                return stored.ok_or_else(|| {
                    ctx.go_live();
                    Stop::error("could not continue after ofrd restarted: a child run in the journal is missing")
                });
            }
            other => {
                ctx.go_live();
                return Err(Stop::error(format!(
                    "could not continue after ofrd restarted: the journal has {other:?} where a child run was expected"
                )));
            }
        }
    }
    let run = new_run(ctx.id, Some(driver.run.id), worker, Some(stage));
    record(inner, ctx, driver.run.id, &Step::Child { run: run.id });
    Ok(run)
}

fn stage_failed(stage: &str, worker: &str, state: RunState, reason: Option<String>) -> Stop {
    Stop::failed(format!(
        "stage `{stage}` failed: worker `{worker}` ended {state}{}",
        reason.map(|r| format!(" ({r})")).unwrap_or_default()
    ))
}

fn set_position(inner: &Inner, ctx: &TaskCtx, stage: &str, display: Option<&str>) {
    *ctx.position.lock().unwrap() = (Some(stage.to_string()), display.map(String::from));
    refresh_task(inner, ctx);
}

/// Send `message` to the scope's worker until it names an edge out of `from`.
/// Gates it opens, and questions it ends a turn with, go to a person first.
#[allow(clippy::too_many_arguments)]
async fn edge(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    driver: &mut Live,
    scope: &Scope<'_>,
    from: &str,
    inline: bool,
    gates: Vec<(String, ofr_ofs::model::Gate)>,
    message: String,
) -> Result<Finish, Stop> {
    let edges: Vec<String> = scope
        .edges(from)
        .map(|e| e.targets().into_iter().map(String::from).collect())
        .unwrap_or_default();
    let drive = Drive {
        from: from.to_string(),
        edges,
        inline,
        child_targets: scope.child_targets(from),
    };
    let stage_gates = (!gates.is_empty()).then_some(from);
    driver.point.lock().unwrap().enter(stage_gates, gates, Some(drive));
    let mut message = message;
    loop {
        // What a person wrote while a stage ran goes in with its outputs.
        if ctx.conversation && driver.run.parent.is_none() && !ctx.replaying() {
            let _ = inner.take_queued(ctx, |text, _| {
                message = blueprint::with_messages(text, &message);
                Ok::<_, std::convert::Infallible>(())
            });
        }
        let outcome = send(inner, ctx, driver, &message).await?;
        let (finished, opened) = {
            let mut p = driver.point.lock().unwrap();
            (p.finished.take(), std::mem::take(&mut p.opened))
        };
        if !opened.is_empty() {
            let answers = gates_asked(inner, ctx, driver, from, opened).await?;
            let gates = driver.point.lock().unwrap().gates.clone();
            message = blueprint::answers_message(&answers, &gates, None);
            continue;
        }
        if let Some(finish) = finished {
            driver.point.lock().unwrap().enter(None, vec![], None);
            return Ok(finish);
        }
        // No edge's condition held: the worker asks a person (Warp).
        let prompt = outcome
            .result
            .map(|r| r.trim().to_string())
            .filter(|r| !r.is_empty())
            .unwrap_or_else(|| "The worker ended its turn without naming an edge or a question.".into());
        let q = question(ctx, driver, from, None, prompt, None, None);
        let answer = ask(inner, ctx, driver, vec![q]).await?.remove(0);
        message = blueprint::decision_message(&answer);
    }
}

/// Run a child-run stage's turns until its work is done with every gate answered;
/// returns its outputs (its final message) and the gate answers.
async fn child_stage(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    child: &mut Live,
    stage: &str,
    driver: &str,
    gates: Vec<(String, ofr_ofs::model::Gate)>,
    message: String,
) -> Result<(String, Vec<QuestionView>), Stop> {
    child.point.lock().unwrap().enter(Some(stage), gates.clone(), None);
    let mut message = message;
    let mut answers: Vec<QuestionView> = vec![];
    loop {
        let outcome = send(inner, ctx, child, &message).await?;
        let mut opened = std::mem::take(&mut child.point.lock().unwrap().opened);
        if opened.is_empty() {
            // A gate without a condition opens once the stage's work is done (§5.3).
            let mut p = child.point.lock().unwrap();
            for g in p.unconditional_pending() {
                p.open.push(g.clone());
                opened.push((g, None));
            }
        }
        if opened.is_empty() {
            child.point.lock().unwrap().enter(None, vec![], None);
            return Ok((outcome.result.unwrap_or_default(), answers));
        }
        let got = gates_asked(inner, ctx, child, stage, opened).await?;
        message = blueprint::answers_message(&got, &gates, Some(driver));
        for q in got {
            answers.retain(|a| a.gate != q.gate);
            answers.push(q);
        }
    }
}

/// Ask a person every gate opened, and wait for all the answers.
async fn gates_asked(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    live: &mut Live,
    stage: &str,
    opened: Vec<(String, Option<String>)>,
) -> Result<Vec<QuestionView>, Stop> {
    let gates = live.point.lock().unwrap().gates.clone();
    let questions = opened
        .into_iter()
        .map(|(name, note)| {
            let g = gates.iter().find(|(n, _)| *n == name).map(|(_, g)| g.clone());
            let answers = g.as_ref().and_then(|g| g.answers().ok()).unwrap_or_default();
            let approve = g.as_ref().and_then(|g| g.approves_tasks().ok().flatten());
            let (proposal, tasks) = approve.and_then(|a| inner.proposal(ctx, a)).unzip();
            let note = match (note, tasks) {
                (Some(note), Some(tasks)) => Some(format!("{note}\n\n{tasks}")),
                (note, tasks) => note.or(tasks),
            };
            let (prompt, outputs) = g.map(|g| (g.prompt, Some(g.outputs))).unwrap_or_default();
            QuestionView {
                answers,
                proposal,
                ..question(ctx, live, stage, Some(name), prompt, outputs, note)
            }
        })
        .collect();
    let answers = ask(inner, ctx, live, questions).await?;
    let mut p = live.point.lock().unwrap();
    for a in &answers {
        if let Some(g) = &a.gate {
            p.open.retain(|o| o != g);
            p.answered.insert(g.clone());
        }
    }
    Ok(answers)
}

fn question(
    ctx: &TaskCtx,
    live: &Live,
    stage: &str,
    gate: Option<String>,
    prompt: String,
    outputs: Option<String>,
    note: Option<String>,
) -> QuestionView {
    QuestionView {
        id: QuestionId::new(),
        task: ctx.id,
        run: live.run.id,
        kind: if gate.is_some() {
            ofr_types::QuestionKind::Gate
        } else {
            ofr_types::QuestionKind::Decision
        },
        stage: stage.to_string(),
        gate,
        prompt,
        outputs,
        note,
        limit: None,
        proposal: None,
        opened_at: Timestamp::now(),
        answers: vec![],
        answer: None,
        choice: None,
        answered_by: None,
        answered_at: None,
    }
}

/// Walk the blueprint to `end`, then, in a conversation, talk with a person.
/// A follow-up that needs work enters the stage the foreman names, and the
/// walk goes on from there (Warp: "A follow-up resumes the stage it concerns
/// rather than repeating intake").
async fn walk_and_talk(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    live: &mut Live,
    scope: Scope<'_>,
    entry: Entry,
    children: &mut Children,
) -> Result<(), Stop> {
    let mut entry = entry;
    loop {
        live.run.result = Some(walk(inner, ctx, live, scope, entry, children).await?);
        if !ctx.conversation || live.run.parent.is_some() {
            return Ok(());
        }
        let Some(next) = crate::chat::converse(inner, ctx, live, Some(&scope)).await? else {
            return Ok(());
        };
        entry = Entry::At {
            stage: next.to,
            inputs: next.inputs.unwrap_or_default(),
        };
    }
}

/// Run a whole blueprint task in its root run.
pub(crate) async fn run_task(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    root: ofr_types::RunView,
    entry: Entry,
) -> ofr_types::RunView {
    let factory = ctx.factory.clone();
    let f = &factory.factory;
    let Some(bp) = f.manifest().blueprint.as_ref() else {
        unreachable!("run_task is for factories with a blueprint")
    };
    let root_scope = Scope::root(bp);
    let scope = match &entry {
        Entry::Start(_) => Some(root_scope),
        Entry::At { stage, .. } => root_scope.containing(stage),
    };
    let spec = ctx.run_spec(&root.worker);
    let mut live = match open_run(inner, ctx, root, &spec).await {
        Ok(l) => l,
        Err(run) => return *run,
    };
    // A conversation's child runs stay open after `end`, so a follow-up
    // continues them, until the task ends.
    let mut children = Children::new();
    let outcome = match scope {
        Some(scope) => walk_and_talk(inner, ctx, &mut live, scope, entry, &mut children).await,
        None => Err(Stop::error("the target stage is not in the blueprint")),
    };
    close_children(inner, ctx, children, outcome.as_ref().err()).await;
    close_run(inner, ctx, live, outcome).await
}
