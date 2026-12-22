//! Conversations with the foreman (ofr's choice; the spec has no follow-ups).
//!
//! A task the foreman runs, started by hand or in a chat thread, stays open
//! after the foreman's turn: the task is BLOCKED on a `reply` question, "your
//! turn", holding the foreman's last message. Your message is the next turn in
//! the same session and sandbox. A message sent while the foreman works waits
//! for its turn to end. The task ends SUCCEEDED when the foreman calls
//! `end_task`, when a person ends it, or when nobody writes for a while. With
//! a blueprint, the conversation starts once the blueprint reaches `end`.
//!
//! While it waits, the sandbox sleeps after a while: its session ends and its
//! container stops, and the next message starts both again. The containers of
//! the task's runs that have finished, such as its blueprint's stages, stop
//! too; they stay stopped and are removed when the task ends.

use std::sync::Arc;

use jiff::Timestamp;
use ofr_types::{ActivityKind, QuestionId, QuestionKind, QuestionView, RunState};

use crate::journal::Step;
use crate::runtime::{Inner, Live, Stop, TaskCtx, emit, off_course, put_state, record, save_run, send, sleep_idle};

/// Who ends a conversation that nobody wrote to for too long.
pub(crate) const IDLE: &str = "idle";

/// Talk with a person after the foreman's first turn, or after its blueprint,
/// until the conversation ends. Returns `Ok` when it ended, which the run
/// does SUCCEEDED, with the foreman's summary or last message as its result.
pub(crate) async fn converse(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, live: &mut Live) -> Result<(), Stop> {
    live.point.lock().unwrap().chat = true;
    loop {
        let ended = live.point.lock().unwrap().ended.take();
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
            return Ok(());
        }
        let q = your_turn(inner, ctx, live).await?;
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
            return Ok(());
        }
        send(inner, ctx, live, &text).await?;
    }
}

/// The next message for the foreman: what waited while it worked, or what a
/// person writes now. An empty answer means the conversation ended.
async fn your_turn(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, live: &mut Live) -> Result<QuestionView, Stop> {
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
        opened_at: Timestamp::now(),
        answer: None,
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
    if fresh {
        // What arrived while the foreman worked, or End pressed meanwhile.
        let queued: Vec<_> = std::mem::take(&mut *ctx.inbox.lock().unwrap());
        let end = ctx.end_requested.lock().unwrap().take();
        if let Some(by) = end {
            q.answer = Some(String::new());
            q.answered_by = by;
            q.answered_at = Some(Timestamp::now());
        } else if !queued.is_empty() {
            q.answer = Some(queued.iter().map(|(t, _)| t.as_str()).collect::<Vec<_>>().join("\n\n"));
            q.answered_by = queued.iter().rev().find_map(|(_, by)| by.clone());
            q.answered_at = Some(Timestamp::now());
        }
        inner
            .adapters
            .store
            .put_question(&q)
            .map_err(|e| Stop::failed(format!("{e:#}")))?;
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
        return Ok(q);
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

    let sleep_at = tokio::time::Instant::now() + inner.config.conversation_sleep;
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
            _ = ctx.unprompted_ready.notified() => {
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
                slept = true;
                sleep_idle(
                    inner,
                    ctx,
                    live,
                    "nobody has written for a while, so the sandbox sleeps, with the finished runs' sandboxes; your next message wakes it",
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
    Ok(answered)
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
        live.run.cost_usd = o.cost_usd.or(live.run.cost_usd);
        if let Some(t) = o.result.filter(|t| !o.is_error && !t.trim().is_empty()) {
            text = Some(t);
        }
    }
    if text.is_some() {
        live.run.result = text.clone();
    }
    text
}
