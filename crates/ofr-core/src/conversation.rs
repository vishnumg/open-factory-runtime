//! Talking back in the conversation a task started in, such as a Slack
//! thread (ofr's choice, after Warp: the factory acknowledges, asks and
//! reports "in the originating thread").
//!
//! A task whose trigger carries a thread gets an outbox. Its activity becomes
//! posts and reactions there, in order: 👀 when it starts, each gate and
//! question, answers given elsewhere, and the result or the reason it ended.
//! Replies in the thread answer its open questions through the same path as
//! `ofr answer`. In a conversation with the foreman, its messages are posted
//! and every other reply is your next message, as with `ofr say`. Tasks
//! started anywhere else post nothing.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ofr_types::{ActivityKind, Answer, LimitOn, QuestionKind, RunState, SendMessage, TaskId, ThreadRef};
use tokio::sync::mpsc;

use crate::adapters::{Integration, Store};
use crate::runtime::Runtime;
use crate::secrets::{ReadFor, SecretValues};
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

/// How to answer whether to try again, in a thread.
const RETRY_HOW: &str = "_Reply `retry` in this thread to go on where it stopped, or `stop` to end the task._";
const LIMIT_HOW: &str = "_Reply `raise 20` in this thread to set a limit of $20 and go on, or `stop`._";

/// A task's way to its thread.
pub(crate) struct Outbox {
    pub thread: ThreadRef,
    tx: mpsc::UnboundedSender<Out>,
    /// A person ended the conversation, so the result, already posted as the
    /// foreman's last message, is not posted again.
    ended_by_person: AtomicBool,
}

impl Outbox {
    /// An outbox for a task's thread, or `None` when ofrd has no adapter for
    /// its integration. Posts go out one at a time, in order.
    pub fn open(
        integrations: &HashMap<String, Arc<dyn Integration>>,
        secrets: Arc<SecretValues>,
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
                let Some(token) = secrets.get_or_none(ReadFor::ofrd(), secret).await else {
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
        Some(Self {
            thread,
            tx,
            ended_by_person: AtomicBool::new(false),
        })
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
            ActivityKind::RetryAsked { stage, reason, .. } => {
                let at = match stage.as_str() {
                    "" => String::new(),
                    s => format!(" (stage `{s}`)"),
                };
                self.post(format!("**The work was cut off**{at}: {reason}\n{RETRY_HOW}"));
            }
            ActivityKind::Delivered { deliverable: d } => {
                let what = match (&d.url, &d.file) {
                    (Some(url), _) => url.clone(),
                    (_, Some(f)) => format!("`{}`, kept with the task in ofr", f.name),
                    _ => String::new(),
                };
                self.post(format!("**Delivered**: {}\n{what}", d.title));
            }
            ActivityKind::LimitReached { reason, limit, .. } => {
                let whose = match limit.on {
                    LimitOn::Task | LimitOn::Round => "",
                    LimitOn::Month => " The new limit stays for the next months.",
                };
                self.post(format!(
                    "**A spending limit is reached**: {reason}.{whose}\n{LIMIT_HOW}"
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
            ActivityKind::YourTurn { message, .. } => {
                let text = if message.trim().is_empty() {
                    "Your turn."
                } else {
                    message.as_str()
                };
                self.post(cut(text));
            }
            ActivityKind::UserMessage { text, by, .. } if !by.as_deref().is_some_and(|b| b.starts_with("slack:")) => {
                let by = by.as_deref().unwrap_or("someone");
                self.post(cut(&format!("_{by} wrote:_ {text}")));
            }
            ActivityKind::ConversationEnded { by, .. } if by != "foreman" => {
                self.ended_by_person.store(true, Ordering::SeqCst);
                self.post(if by == crate::chat::IDLE {
                    "_Nobody wrote for a while, so the task ended._".to_string()
                } else {
                    format!("_{by} ended the task._")
                });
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
                    if !self.ended_by_person.load(Ordering::SeqCst) {
                        self.send(Out::Result);
                    }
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
    /// that started there, or else as the next message of a conversation
    /// there, whichever factory the task is in. `None` when no task in the
    /// thread takes it, so the reply is an ordinary event; otherwise the
    /// task's factory and what happened.
    pub(crate) fn answer_from_thread(&self, thread: &ThreadRef, reply: &Reply) -> Option<(String, String)> {
        let key = (thread.channel.clone(), thread.thread.clone());
        let ids = self
            .inner
            .threads
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .unwrap_or_default();
        let factory = ids
            .iter()
            .find_map(|id| self.inner.task_ctx(*id))
            .map(|ctx| ctx.factory.view.name.clone())?;
        let note = self.answer_tasks(ids, reply)?;
        Some((factory, note))
    }

    fn answer_tasks(&self, ids: Vec<TaskId>, reply: &Reply) -> Option<String> {
        let mut open = vec![];
        let mut outbox = None;
        let mut chat = None;
        for id in ids {
            let Some(ctx) = self.inner.task_ctx(id) else { continue };
            let Ok(Some(task)) = self.inner.adapters.store.task(id) else {
                continue;
            };
            for q in task
                .questions
                .into_iter()
                .filter(|q| q.is_open() && q.kind != QuestionKind::Reply)
            {
                open.push((id, q));
            }
            if ctx.conversation {
                chat = Some(id);
            }
            outbox = outbox.or(Some(ctx));
        }
        let ctx = outbox?;
        let out = ctx.outbox.as_ref()?;
        let text = without_mentions(&reply.text);
        let by = format!("slack:{}", reply.user);
        if open.is_empty() {
            // The next message of the conversation in the thread, if any.
            let task = chat?;
            if text.is_empty() {
                return Some("the reply is empty".into());
            }
            let message = SendMessage {
                text: text.to_string(),
                by: Some(by),
            };
            return Some(match self.message(&task.to_string(), message) {
                Ok(_) => {
                    out.react(&reply.message, "eyes");
                    format!("sent to the foreman of task {}", task.short())
                }
                Err(e) => format!("could not send to the foreman: {e}"),
            });
        }
        let name = |q: &ofr_types::QuestionView| match &q.gate {
            _ if q.kind == QuestionKind::Retry => "try-again".into(),
            _ if q.kind == QuestionKind::Limit => "limit".into(),
            Some(gate) => gate.clone(),
            None => q.stage.clone(),
        };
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
        match self.answer_question(
            &task.to_string(),
            &q.id.to_string(),
            Answer {
                answer: answer.to_string(),
                choice: None,
                limit_usd: None,
                by: Some(by),
            },
        ) {
            Ok(_) => {
                out.react(&reply.message, "white_check_mark");
                Some(format!("answered {} of task {}", name(&q), task.short()))
            }
            Err(e) => {
                match q.kind {
                    QuestionKind::Retry => out.post(format!("{e}\n{RETRY_HOW}")),
                    QuestionKind::Limit => out.post(format!("{e}\n{LIMIT_HOW}")),
                    _ => {}
                }
                Some(format!("could not answer {}: {e}", name(&q)))
            }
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
