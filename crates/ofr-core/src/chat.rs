//! Conversations with the foreman (ofr's choice; the spec has no follow-ups).
//!
//! A task the foreman runs, started by hand or in a chat thread, stays open
//! after the foreman's turn: the task is BLOCKED on a `reply` question, "your
//! turn", holding the foreman's last message. Your message is the next turn in
//! the same session and sandbox. A message sent while the foreman works waits
//! for its turn to end. The task ends SUCCEEDED when the foreman calls
//! `end_task`, when a person ends it, or when nobody writes for a while. With
//! a blueprint, the conversation starts once the blueprint reaches `end`, and
//! the foreman may send a follow-up back to the stage it concerns: the work
//! goes on from there, and the conversation resumes at the next `end`.
//!
//! While it waits, the sandbox sleeps after a while with no message and no
//! output from its agents, background subagents included: its session ends and its
//! container stops, and the next message starts both again. The containers of
//! the task's runs that have finished, such as its blueprint's stages, stop
//! too; they stay stopped and are removed when the task ends.

use std::sync::Arc;

use jiff::Timestamp;
use ofr_types::{ActivityKind, QuestionId, QuestionKind, QuestionView, RunState};

use crate::blueprint::{self, END, Scope};
use crate::control::{Drive, Finish};
use crate::journal::Step;
use crate::runtime::{Inner, Live, Stop, TaskCtx, emit, off_course, put_state, record, save_run, send, sleep_idle};

/// Who ends a conversation that nobody wrote to for too long.
pub(crate) const IDLE: &str = "idle";

/// How a wait for the next message ended.
enum Turn {
    /// Answered by a person, or ended with an empty answer.
    Yours(Box<QuestionView>),
    /// The foreman, in a turn it took by itself, ended the task or sent the
    /// work to a stage.
    Foreman,
}

/// Talk with a person after the foreman's first turn, or after its blueprint
/// (`scope`), until the conversation ends or the foreman sends the work to a
/// stage. Returns that stage, or `None` when the conversation ended, which
/// the run does SUCCEEDED, with the foreman's summary or last message as its
/// result.
pub(crate) async fn converse(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    live: &mut Live,
    scope: Option<&Scope<'_>>,
) -> Result<Option<Finish>, Stop> {
    {
        let mut p = live.point.lock().unwrap();
        p.chat = true;
        if let Some(scope) = scope {
            let drive = Drive {
                from: END.into(),
                edges: scope.stages.keys().cloned().collect(),
                inline: false,
                child_targets: scope.all_child_targets(),
            };
            p.enter(None, vec![], Some(drive));
        }
    }
    let mut told = scope.is_none();
    loop {
        let (ended, finished) = {
            let mut p = live.point.lock().unwrap();
            (p.ended.take(), p.finished.take())
        };
        if let Some(summary) = ended {
            emit(
                inner,
                ctx,
                Some(live.run.id),
                ActivityKind::ConversationEnded {
                    by: "foreman".into(),
                    summary: Some(summary.clone()),
                },
            );
            live.run.result = Some(summary);
            save_run(inner, ctx, &live.run);
            return Ok(None);
        }
        if let Some(finish) = finished {
            let mut p = live.point.lock().unwrap();
            p.chat = false;
            p.enter(None, vec![], None);
            return Ok(Some(finish));
        }
        if scope.is_some() && crate::lists::settled(inner, ctx, &live.run).await {
            return Ok(None);
        }
        let q = match your_turn(inner, ctx, live).await? {
            Turn::Yours(q) => q,
            Turn::Foreman => continue,
        };
        let text = q.answer.clone().unwrap_or_default();
        if text.trim().is_empty() {
            // Ended by a person, or for being idle.
            let by = q.answered_by.clone().unwrap_or_else(|| IDLE.into());
            emit(
                inner,
                ctx,
                Some(live.run.id),
                ActivityKind::ConversationEnded { by, summary: None },
            );
            return Ok(None);
        }
        match scope {
            Some(scope) if !told => {
                told = true;
                send(inner, ctx, live, &blueprint::follow_up_message(scope, &text)).await?;
            }
            _ => {
                send(inner, ctx, live, &text).await?;
            }
        }
    }
}

/// The next message for the foreman: what waited while it worked, or what a
/// person writes now. An empty answer means the conversation ended.
async fn your_turn(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, live: &mut Live) -> Result<Turn, Stop> {
    let mut q = QuestionView {
        id: QuestionId::new(),
        task: ctx.id,
        run: live.run.id,
        kind: QuestionKind::Reply,
        stage: String::new(),
        gate: None,
        prompt: live.run.result.clone().unwrap_or_default(),
        outputs: None,
        note: None,
        limit: None,
        proposal: None,
        opened_at: Timestamp::now(),
        answers: vec![],
        answer: None,
        choice: None,
        answered_by: None,
        answered_at: None,
    };
    let mut fresh = true;
    if ctx.replaying() {
        match ctx.next_step(live.run.id) {
            None => {}
            Some(Step::Asked { questions }) => {
                let asked = questions
                    .into_iter()
                    .next()
                    .ok_or_else(|| off_course(ctx, None, "a reply"))?;
                let stored = inner.adapters.store.task(ctx.id).ok().flatten().map(|t| t.questions);
                q = stored.into_iter().flatten().find(|s| s.id == asked.id).unwrap_or(asked);
                fresh = false;
            }
            other => return Err(off_course(ctx, other, "a reply")),
        }
    }
    // The foreman moved on by itself while this question was open.
    if !fresh && ctx.next_step_is(live.run.id, |s| matches!(s, Step::ActedAlone { .. })) {
        if let Some(Step::ActedAlone { finished, ended }) = ctx.next_step(live.run.id) {
            let mut p = live.point.lock().unwrap();
            p.finished = finished;
            p.ended = ended;
        }
        if q.is_open() {
            ctx.waiters.lock().unwrap().remove(&q.id);
            ctx.early.lock().unwrap().remove(&q.id);
            close_question(inner, &mut q);
        }
        return Ok(Turn::Foreman);
    }
    if fresh {
        // What arrived while the foreman worked, or End pressed meanwhile.
        if !take_waiting(inner, ctx, &mut q).map_err(|e| Stop::failed(format!("{e:#}")))? {
            inner
                .adapters
                .store
                .put_question(&q)
                .map_err(|e| Stop::failed(format!("{e:#}")))?;
        }
        record(
            inner,
            ctx,
            live.run.id,
            &Step::Asked {
                questions: vec![q.clone()],
            },
        );
    }
    if q.answer.is_some() {
        return Ok(Turn::Yours(Box::new(q)));
    }
    let early = ctx.early.lock().unwrap().remove(&q.id);
    let mut rx = early.unwrap_or_else(|| {
        let (tx, rx) = tokio::sync::oneshot::channel();
        ctx.waiters.lock().unwrap().insert(q.id, tx);
        rx
    });
    if fresh {
        emit(
            inner,
            ctx,
            Some(live.run.id),
            ActivityKind::YourTurn {
                question: q.id,
                message: q.prompt.clone(),
            },
        );
    }
    live.run.state = RunState::Blocked;
    put_state(inner, ctx, &live.run);
    // Waiting for a person: whatever follows is live.
    ctx.go_live();

    let since = tokio::time::Instant::now();
    let mut sleep_at = since + inner.config.conversation_sleep;
    let mut end_at = tokio::time::Instant::now() + inner.config.conversation_end;
    let mut slept = false;
    let answered = loop {
        tokio::select! {
            r = &mut rx => match r {
                Ok(a) => break a,
                Err(_) => return Err(Stop::cancelled()),
            },
            _ = ctx.cancel.cancelled() => {
                ctx.waiters.lock().unwrap().remove(&q.id);
                return Err(Stop::cancelled());
            }
            _ = ctx.inbox_ready.notified() => {
                // A message or End that just missed this question being asked.
                // Unless an answer is already on its way, it is the answer.
                let Some(waiter) = ctx.waiters.lock().unwrap().remove(&q.id) else {
                    continue;
                };
                match take_waiting(inner, ctx, &mut q) {
                    Ok(true) => break q,
                    Ok(false) => {}
                    Err(e) => tracing::warn!(task = %ctx.id, error = %format!("{e:#}"), "could not take a waiting message"),
                }
                ctx.waiters.lock().unwrap().insert(q.id, waiter);
            }
            _ = ctx.unprompted_ready.notified() => {
                // It may have ended the task, or sent the work to a stage.
                let (finished, ended) = {
                    let p = live.point.lock().unwrap();
                    (p.finished.clone(), p.ended.clone())
                };
                if (finished.is_some() || ended.is_some()) && ctx.waiters.lock().unwrap().remove(&q.id).is_some() {
                    unprompted_reply(ctx, live);
                    record(inner, ctx, live.run.id, &Step::ActedAlone { finished, ended });
                    close_question(inner, &mut q);
                    live.run.state = RunState::Inprogress;
                    put_state(inner, ctx, &live.run);
                    return Ok(Turn::Foreman);
                }
                // The foreman wrote again by itself, such as when a background
                // subagent finished: that is now its last message.
                if let Some(text) = unprompted_reply(ctx, live) {
                    save_run(inner, ctx, &live.run);
                    q.prompt = text.clone();
                    let _ = inner.adapters.store.put_question(&q);
                    emit(
                        inner,
                        ctx,
                        Some(live.run.id),
                        ActivityKind::YourTurn {
                            question: q.id,
                            message: text,
                        },
                    );
                }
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
                    "nobody has written or worked for a while, so the sandbox sleeps, with the finished runs' sandboxes; your next message wakes it",
                )
                .await;
            }
            _ = tokio::time::sleep_until(end_at) => {
                // Unless an answer is already on its way, the conversation ends.
                let waiter = ctx.waiters.lock().unwrap().remove(&q.id);
                if waiter.is_none() {
                    end_at += inner.config.conversation_end;
                    continue;
                }
                q.answer = Some(String::new());
                q.answered_at = Some(Timestamp::now());
                let _ = inner.adapters.store.put_question(&q);
                break q;
            }
        }
    };
    live.run.state = RunState::Inprogress;
    put_state(inner, ctx, &live.run);
    Ok(Turn::Yours(Box::new(answered)))
}

/// Answer `q` with what waits for the foreman, End first, and save it.
/// Returns whether anything did.
fn take_waiting(inner: &Inner, ctx: &TaskCtx, q: &mut QuestionView) -> anyhow::Result<bool> {
    let end = ctx.end_requested.lock().unwrap().take();
    if let Some(by) = end {
        q.answer = Some(String::new());
        q.answered_by = by;
        q.answered_at = Some(Timestamp::now());
        inner.adapters.store.put_question(q)?;
        return Ok(true);
    }
    inner.take_queued(ctx, |text, by| {
        let mut answered = q.clone();
        answered.answer = Some(text.to_string());
        answered.answered_by = by;
        answered.answered_at = Some(Timestamp::now());
        inner.adapters.store.answer_with_messages(&answered)?;
        *q = answered;
        Ok(())
    })
}

/// Close a question nobody answered, since the foreman moved on.
fn close_question(inner: &Inner, q: &mut QuestionView) {
    q.answer = Some(String::new());
    q.answered_by = Some("foreman".into());
    q.answered_at = Some(Timestamp::now());
    let _ = inner.adapters.store.put_question(q);
}

/// The last of the turns the run's agent took by itself since it was last
/// asked, which becomes the run's result; the rest stay recorded as activity.
fn unprompted_reply(ctx: &Arc<TaskCtx>, live: &mut Live) -> Option<String> {
    let mine: Vec<_> = {
        let mut all = ctx.unprompted.lock().unwrap();
        let (mine, rest) = std::mem::take(&mut *all)
            .into_iter()
            .partition(|(run, _)| *run == live.run.id);
        *all = rest;
        mine
    };
    let mut text = None;
    for (_, o) in mine {
        live.costs(o.cost_usd);
        if let Some(t) = o.result.filter(|t| !o.is_error && !t.trim().is_empty()) {
            text = Some(t);
        }
    }
    if text.is_some() {
        live.run.result = text.clone();
    }
    text
}
