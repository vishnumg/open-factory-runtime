//! Talking back in the conversation a task started in, such as a Slack
//! thread or a Linear issue (ofr's choice, after Warp: the factory acknowledges, asks and
//! reports "in the originating thread").
//!
//! A task whose trigger carries a thread gets an outbox. Its activity becomes
//! posts and reactions there, in order: 👀 when it starts, each gate and
//! question, answers given elsewhere, and the result or the reason it ended.
//! Replies in the thread answer its open questions through the same path as
//! `ofr answer`. In a conversation with the foreman, its messages are posted
//! and every other reply is your next message, as with `ofr say`. Tasks
//! started anywhere else post nothing. On an issue, ofr also shows the stage
//! it is at, links what it delivers, and moves the issue.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use ofr_types::{ActivityKind, Answer, LimitOn, QuestionKind, RunState, SendMessage, TaskId, ThreadRef};
use tokio::sync::mpsc;

use crate::adapters::{Integration, IssueStatus, Store};
use crate::follow::Delivered;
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
    /// How far it is, on an issue.
    Progress(String),
    /// Something delivered as a link.
    Link {
        url: String,
        title: String,
    },
    /// It works on the issue.
    Started,
    /// Its work is done for now: the issue is too, if its pull requests are merged.
    Settled,
}

/// The credential to call an integration with, from ofrd's secrets.
pub(crate) async fn token(secrets: &SecretValues, integration: &dyn Integration, kind: &str) -> Result<String, String> {
    let mut values = vec![];
    for name in triggers::token_secrets(kind) {
        match secrets.get_or_none(ReadFor::ofrd(), name).await {
            Some(value) => values.push(value),
            None => return Err(format!("ofrd has no value for the secret `{name}`")),
        }
    }
    integration.token(&values).await.map_err(|e| format!("{e:#}"))
}

/// A task's way to its thread.
pub(crate) struct Outbox {
    pub thread: ThreadRef,
    tx: mpsc::UnboundedSender<Out>,
    /// A person ended the conversation, so the result, already posted as the
    /// foreman's last message, is not posted again.
    ended_by_person: AtomicBool,
    /// Where a person replies, such as "in this thread".
    reply: &'static str,
    /// The stages the task went through since ofrd started.
    stages: Mutex<Vec<String>>,
}

impl Outbox {
    /// An outbox for a task's thread, or `None` when ofrd has no adapter for
    /// its integration. Posts go out one at a time, in order.
    pub fn open(
        integrations: &HashMap<String, Arc<dyn Integration>>,
        secrets: Arc<SecretValues>,
        store: Arc<dyn Store>,
        delivered: Delivered,
        thread: ThreadRef,
    ) -> Option<Self> {
        let task = delivered.task;
        let integration = integrations.get(&thread.integration)?.clone();
        let reply = integration.where_to_reply();
        let (tx, mut rx) = mpsc::unbounded_channel::<Out>();
        let at = thread.clone();
        tokio::spawn(async move {
            while let Some(out) = rx.recv().await {
                let token = match token(&secrets, integration.as_ref(), &at.integration).await {
                    Ok(token) => token,
                    Err(why) => {
                        tracing::warn!(task = %task, why, "cannot post to the task's thread");
                        continue;
                    }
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
                    Out::Progress(text) => integration.progress(&token, &at.thread, &task.to_string(), text).await,
                    Out::Link { url, title } => match integration.attach(&token, &at.thread, url, title).await {
                        Ok(true) => Ok(()),
                        Ok(false) => {
                            let text = format!("**Delivered**: {title}\n{url}");
                            integration.post(&token, &at.channel, &at.thread, &text).await
                        }
                        Err(e) => Err(e),
                    },
                    Out::Started => integration.set_status(&token, &at.thread, IssueStatus::Started).await,
                    Out::Settled => match delivered.all_merged(store.as_ref(), &secrets).await {
                        Ok(true) => integration.set_status(&token, &at.thread, IssueStatus::Done).await,
                        Ok(false) => Ok(()),
                        Err(e) => Err(e),
                    },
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
            reply,
            stages: Default::default(),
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

    /// Whether an answer or message came from here, so it is not repeated.
    fn is_from_here(&self, by: Option<&str>) -> bool {
        let name = by.and_then(|b| b.split_once(':')).map(|(from, _)| from);
        name == Some(self.thread.integration.as_str())
    }

    /// How to answer whether to try again.
    fn retry_how(&self) -> String {
        let reply = self.reply;
        format!("_Reply `retry` {reply} to go on where it stopped, or `stop` to end the task._")
    }

    fn limit_how(&self) -> String {
        let reply = self.reply;
        format!("_Reply `raise 20` {reply} to set a limit of $20 and go on, or `stop`._")
    }

    /// Only an issue has a status and shows progress.
    fn on_an_issue(&self, out: Out) {
        if self.thread.integration == "linear" {
            self.send(out);
        }
    }

    /// Turn one item of the task's activity into what the thread sees.
    pub fn on(&self, kind: &ActivityKind) {
        match kind {
            ActivityKind::TaskSubmitted { .. } => {
                self.react(&self.thread.message, "eyes");
                self.on_an_issue(Out::Started);
            }
            ActivityKind::StageStarted { stage, .. } => {
                let mut stages = self.stages.lock().unwrap();
                let before: String = stages.iter().map(|s| format!("{s} → ")).collect();
                stages.push(stage.clone());
                self.on_an_issue(Out::Progress(format!("**Progress:** {before}**{stage}**")));
            }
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
                text.push_str(&format!("\n_Reply {} to answer._", self.reply));
                self.post(text);
            }
            ActivityKind::DecisionAsked { stage, prompt, .. } => {
                self.post(format!(
                    "**Question** (stage `{stage}`): {prompt}\n_Reply {} to answer._",
                    self.reply
                ));
            }
            ActivityKind::RetryAsked { stage, reason, .. } => {
                let at = match stage.as_str() {
                    "" => String::new(),
                    s => format!(" (stage `{s}`)"),
                };
                self.post(format!("**The work was cut off**{at}: {reason}\n{}", self.retry_how()));
            }
            ActivityKind::Delivered { deliverable: d } => match (&d.url, &d.file) {
                (Some(url), _) => {
                    self.send(Out::Link {
                        url: url.clone(),
                        title: d.title.clone(),
                    });
                    // A correction to finished work takes the issue up again.
                    self.on_an_issue(Out::Started);
                }
                (_, Some(f)) => self.post(format!(
                    "**Delivered**: {}\n`{}`, kept with the task in ofr",
                    d.title, f.name
                )),
                _ => {}
            },
            ActivityKind::LimitReached { reason, limit, .. } => {
                let whose = match limit.on {
                    LimitOn::Task | LimitOn::Round => "",
                    LimitOn::Month => " The new limit stays for the next months.",
                };
                self.post(format!(
                    "**A spending limit is reached**: {reason}.{whose}\n{}",
                    self.limit_how()
                ));
            }
            ActivityKind::Answered {
                stage,
                gate,
                answer,
                by,
                ..
            } if !self.is_from_here(by.as_deref()) => {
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
                self.on_an_issue(Out::Settled);
            }
            ActivityKind::UserMessage { text, by, .. } if !self.is_from_here(by.as_deref()) => {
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
                let message = &self.thread.message;
                if *state == RunState::Succeeded {
                    self.react(message, "white_check_mark");
                    if !self.ended_by_person.load(Ordering::SeqCst) {
                        self.send(Out::Result);
                    }
                    self.on_an_issue(Out::Settled);
                } else {
                    self.react(message, "x");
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
    /// The live tasks that started in a thread, each with its factory.
    pub(crate) fn tasks_in(&self, thread: &ThreadRef) -> Vec<(TaskId, String)> {
        let key = (thread.channel.clone(), thread.thread.clone());
        let ids = self.inner.threads.lock().unwrap().get(&key).cloned();
        ids.into_iter()
            .flatten()
            .filter_map(|id| Some((id, self.inner.task_ctx(id)?.factory.view.name.clone())))
            .collect()
    }

    /// Take a reply in a thread as the answer to an open question of a task
    /// that started there, or else as the next message of a conversation
    /// there, whichever factory the task is in. `None` when no task in the
    /// thread takes it, so the reply is an ordinary event; otherwise the
    /// task's factory and what happened.
    pub(crate) fn answer_from_thread(&self, thread: &ThreadRef, reply: &Reply) -> Option<(String, String)> {
        let tasks = self.tasks_in(thread);
        let factory = tasks.first()?.1.clone();
        let note = self.answer_tasks(tasks.into_iter().map(|(id, _)| id).collect(), reply)?;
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
        let by = format!("{}:{}", out.thread.integration, reply.user);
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
                    QuestionKind::Retry => out.post(format!("{e}\n{}", out.retry_how())),
                    QuestionKind::Limit => out.post(format!("{e}\n{}", out.limit_how())),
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
