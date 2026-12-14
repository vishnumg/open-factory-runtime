//! Talking back in the conversation a task started in, such as a Slack
//! thread (ofr's choice, after Warp: the factory acknowledges, asks and
//! reports "in the originating thread").
//!
//! A task whose trigger carries a thread gets an outbox. Its activity becomes
//! posts and reactions there, in order: 👀 when it starts, each gate and
//! question, answers given elsewhere, and the result or the reason it ended.
//! Replies in the thread answer its open questions through the same path as
//! `ofr answer`. Tasks started anywhere else post nothing.

use std::collections::HashMap;
use std::sync::Arc;

use ofr_types::{ActivityKind, Answer, RunState, TaskId, ThreadRef};
use tokio::sync::mpsc;

use crate::adapters::{Integration, Secrets, Store};
use crate::runtime::Runtime;
use crate::triggers::{self, Reply};

/// Slack's longest message is 40,000 characters; results are cut well before.
const MAX_POST: usize = 12_000;

/// What is sent to the conversation, in order.
enum Out {
    Post(String),
    React {
        message: String,
        emoji: &'static str,
    },
    /// The task succeeded: post its root run's result.
    Result,
}

/// A task's way to its thread.
pub(crate) struct Outbox {
    pub thread: ThreadRef,
    tx: mpsc::UnboundedSender<Out>,
}

impl Outbox {
    /// An outbox for a task's thread, or `None` when ofrd has no adapter for
    /// its integration. Posts go out one at a time, in order.
    pub fn open(
        integrations: &HashMap<String, Arc<dyn Integration>>,
        secrets: Arc<dyn Secrets>,
        store: Arc<dyn Store>,
        task: TaskId,
        thread: ThreadRef,
    ) -> Option<Self> {
        let integration = integrations.get(&thread.integration)?.clone();
        let secret = triggers::token_secret(&thread.integration)?;
        let (tx, mut rx) = mpsc::unbounded_channel::<Out>();
        let at = thread.clone();
        tokio::spawn(async move {
            while let Some(out) = rx.recv().await {
                let Some(token) = secrets.get(secret) else {
                    tracing::warn!(task = %task, secret, "cannot post to the task's thread: the secret has no value");
                    continue;
                };
                let done = match &out {
                    Out::Post(text) => integration.post(&token, &at.channel, &at.thread, text).await,
                    Out::Result => {
                        let result = store
                            .task(task)
                            .ok()
                            .flatten()
                            .and_then(|t| t.runs.into_iter().find(|r| r.parent.is_none()))
                            .and_then(|r| r.result)
                            .filter(|r| !r.trim().is_empty());
                        let text = cut(result.as_deref().unwrap_or("Done."));
                        integration.post(&token, &at.channel, &at.thread, &text).await
                    }
                    Out::React { message, emoji } => integration.react(&token, &at.channel, message, emoji).await,
                };
                if let Err(e) = done {
                    tracing::warn!(task = %task, error = %format!("{e:#}"), "could not post to the task's thread");
                }
            }
        });
        Some(Self { thread, tx })
    }

    fn send(&self, out: Out) {
        let _ = self.tx.send(out);
    }

    pub fn post(&self, text: String) {
        self.send(Out::Post(text));
    }

    pub fn react(&self, message: &str, emoji: &'static str) {
        self.send(Out::React {
            message: message.to_string(),
            emoji,
        });
    }

    /// Turn one item of the task's activity into what the thread sees.
    pub fn on(&self, kind: &ActivityKind) {
        match kind {
            ActivityKind::TaskSubmitted { .. } => self.react(&self.thread.message.clone(), "eyes"),
            ActivityKind::GateOpened {
                stage,
                gate,
                prompt,
                outputs,
                note,
                ..
            } => {
                let mut text = format!("**Gate `{gate}`** (stage `{stage}`): {prompt}\nExpected: {outputs}");
                if let Some(n) = note {
                    text.push_str(&format!("\n{n}"));
                }
                text.push_str("\n_Reply in this thread to answer._");
                self.post(text);
            }
            ActivityKind::DecisionAsked { stage, prompt, .. } => {
                self.post(format!(
                    "**Question** (stage `{stage}`): {prompt}\n_Reply in this thread to answer._"
                ));
            }
            ActivityKind::Answered {
                stage,
                gate,
                answer,
                by,
                ..
            } if !by.as_deref().is_some_and(|b| b.starts_with("slack:")) => {
                let what = match gate {
                    Some(g) => format!("Gate `{g}`"),
                    None => format!("The question at stage `{stage}`"),
                };
                let by = by.as_deref().unwrap_or("someone");
                self.post(format!("_{what} was answered by {by}:_ {answer}"));
            }
            ActivityKind::RunState {
                state,
                parent: None,
                reason,
                ..
            } if state.is_final() => {
                let message = self.thread.message.clone();
                if *state == RunState::Succeeded {
                    self.react(&message, "white_check_mark");
                    self.send(Out::Result);
                } else {
                    self.react(&message, "x");
                    let why = reason.as_deref().map(|r| format!(": {r}")).unwrap_or_default();
                    self.post(cut(&format!("The task ended {}{why}", state.as_str())));
                }
            }
            _ => {}
        }
    }
}

fn cut(s: &str) -> String {
    if s.chars().count() <= MAX_POST {
        return s.to_string();
    }
    let mut out: String = s.chars().take(MAX_POST).collect();
    out.push_str("\n… (cut; the full result is in `ofr attach`)");
    out
}

/// The reply's text without the leading mentions of the app, such as `<@U123> yes`.
fn without_mentions(text: &str) -> &str {
    let mut t = text.trim();
    while let Some(rest) = t.strip_prefix("<@") {
        match rest.find('>') {
            Some(end) => t = rest[end + 1..].trim_start(),
            None => break,
        }
    }
    t
}

impl Runtime {
    /// Take a reply in a thread as the answer to an open question of a task
    /// that started there. `None` when no task in the thread waits for an
    /// answer, so the reply is an ordinary event; otherwise what happened.
    pub(crate) fn answer_from_thread(&self, factory: &str, thread: &ThreadRef, reply: &Reply) -> Option<String> {
        let key = (factory.to_string(), thread.channel.clone(), thread.thread.clone());
        let ids = self
            .inner
            .threads
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .unwrap_or_default();
        let mut open = vec![];
        let mut outbox = None;
        for id in ids {
            let Some(ctx) = self.inner.task_ctx(id) else { continue };
            let Ok(Some(task)) = self.inner.adapters.store.task(id) else {
                continue;
            };
            for q in task.questions.into_iter().filter(|q| q.is_open()) {
                open.push((id, q));
            }
            outbox = outbox.or(Some(ctx));
        }
        let ctx = outbox?;
        if open.is_empty() {
            return None;
        }
        let out = ctx.outbox.as_ref()?;
        let text = without_mentions(&reply.text);
        let name = |q: &ofr_types::QuestionView| q.gate.clone().unwrap_or_else(|| q.stage.clone());
        // "approve-plan: yes" names the question; with one open, any reply answers it.
        let named = text.split_once(':').and_then(|(n, rest)| {
            let n = n.trim();
            open.iter()
                .find(|(_, q)| name(q) == n)
                .map(|x| (x.clone(), rest.trim()))
        });
        let ((task, q), answer) = match named {
            Some(x) => x,
            None if open.len() == 1 => (open[0].clone(), text),
            None => {
                let names: Vec<String> = open.iter().map(|(_, q)| format!("`{}:`", name(q))).collect();
                out.post(format!(
                    "Several questions are open here. Start your reply with one of {}",
                    names.join(", ")
                ));
                return Some("several questions are open; the reply named none".into());
            }
        };
        if answer.is_empty() {
            return Some("the reply is empty".into());
        }
        let by = format!("slack:{}", reply.user);
        match self.answer(
            &task.to_string(),
            &q.stage,
            q.gate.as_deref(),
            Answer {
                answer: answer.to_string(),
                by: Some(by),
            },
        ) {
            Ok(_) => {
                out.react(&reply.message, "white_check_mark");
                Some(format!("answered {} of task {}", name(&q), task.short()))
            }
            Err(e) => Some(format!("could not answer {}: {e}", name(&q))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mentions_are_stripped() {
        assert_eq!(without_mentions("<@U1> <@U2>  yes, ship it"), "yes, ship it");
        assert_eq!(without_mentions("plain"), "plain");
    }
}
