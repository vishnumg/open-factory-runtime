//! Following pull requests, so a merge reaches the task that made them.
//!
//! The spec is silent after `end`, and in Warp a foreman hears when its pull
//! request merges. The foreman of a conversation names each pull request with
//! `follow_pull_request`; ofr asks the code forge about it once a minute and
//! gives the foreman a message when it has merged. Nothing else is delivered:
//! agents comment with their person's account, so comments and reviews could
//! start a loop. ofr only reads: it never opens, comments on, closes or
//! merges a pull request.
//!
//! Follows are kept in the store until they are delivered or the task ends.
//! Recording the message and forgetting the follow is one write, so a merge is
//! delivered once, also when ofrd was down while it happened.

use std::collections::HashMap;
use std::sync::Arc;

use ofr_types::{ActivityKind, QuestionKind, SendMessage, TaskId, TaskView};

use crate::adapters::{Forge, PullRequestState, Store};
use crate::control::RunControl;
use crate::runtime::{Inner, TaskCtx, emit};
use crate::secrets::{ReadFor, SecretValues};

/// The factory's code forge a pull request URL is on, with its name and the
/// URL in the form the forge gives it.
fn forge_of(inner: &Inner, ctx: &TaskCtx, url: &str) -> Result<(String, Arc<dyn Forge>, String), String> {
    let names = &ctx.factory.factory.manifest().code_forges;
    names
        .iter()
        .find_map(|name| {
            let forge = inner.adapters.forges.get(&name.to_ascii_lowercase())?;
            Some((name.clone(), forge.clone(), forge.pull_request(url)?))
        })
        .ok_or_else(|| {
            format!(
                "`{url}` is not the URL of a pull request on this factory's code forges ({})",
                if names.is_empty() {
                    "it has none".to_string()
                } else {
                    names.join(", ")
                }
            )
        })
}

/// The forge's token, as the task reads it to clone.
async fn token(inner: &Inner, ctx: &TaskCtx, forge: &dyn Forge) -> anyhow::Result<Option<String>> {
    match forge.token_secret() {
        Some(name) => inner.secrets.get(ctx.reads(), name).await,
        None => Ok(None),
    }
}

/// `follow_pull_request`: remember it, once the forge has shown it exists.
pub(crate) async fn follow(inner: &Arc<Inner>, control: &RunControl, url: &str) -> Result<String, String> {
    let ctx = inner.task_ctx(control.task).ok_or("the task has ended")?;
    let (_, forge, url) = forge_of(inner, &ctx, url.trim())?;
    let token = token(inner, &ctx, forge.as_ref()).await.map_err(|e| format!("{e:#}"))?;
    let check = forge
        .check_pull_request(&url, token.as_deref(), None)
        .await
        .map_err(|e| format!("could not read {url}: {e:#}"))?;
    if let Some(PullRequestState::Merged { branch, commit }) = check.map(|c| c.state) {
        return Ok(format!(
            "{} There is nothing to wait for.",
            merged_text(&url, &branch, &commit)
        ));
    }
    inner
        .adapters
        .store
        .follow_pull_request(control.task, &url)
        .map_err(|e| format!("{e:#}"))?;
    Ok(format!(
        "Following {url}. You get a message when it is merged. Do not wait for it or check on it: end your \
         turn when the rest is done."
    ))
}

fn merged_text(url: &str, branch: &str, commit: &str) -> String {
    format!("{url} was merged into `{branch}` as commit {commit}.")
}

/// Check every followed pull request once per `RuntimeConfig::follow_interval`.
pub(crate) async fn follow_loop(inner: Arc<Inner>) {
    let mut tick = tokio::time::interval(inner.config.follow_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // What the forge said last: its tag for a conditional request, and the
    // error, which is logged only when it changes.
    let mut last: HashMap<(TaskId, String), Last> = HashMap::new();
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = inner.shutdown.cancelled() => return,
        }
        let followed = match inner.adapters.store.followed_pull_requests() {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!(error = %format!("{e:#}"), "could not read the followed pull requests");
                continue;
            }
        };
        last.retain(|k, _| followed.contains(k));
        for (task, url) in followed {
            // A task still being recovered has its turn at the next check.
            let Some(ctx) = inner.task_ctx(task).filter(|c| !c.replaying()) else {
                continue;
            };
            let seen = last.entry((task, url.clone())).or_default();
            let checked = tokio::select! {
                r = check(&inner, &ctx, &url, seen) => r,
                _ = inner.shutdown.cancelled() => return,
            };
            let error = checked.err().map(|e| format!("{e:#}"));
            if let Some(error) = error.as_ref().filter(|e| seen.error.as_ref() != Some(e)) {
                tracing::warn!(task = %task, url, error, "could not check a followed pull request; trying again");
            }
            seen.error = error;
        }
    }
}

#[derive(Default)]
struct Last {
    tag: Option<String>,
    error: Option<String>,
}

async fn check(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, url: &str, seen: &mut Last) -> anyhow::Result<()> {
    let (name, forge, url) = forge_of(inner, ctx, url).map_err(anyhow::Error::msg)?;
    let token = token(inner, ctx, forge.as_ref()).await?;
    let Some(check) = forge
        .check_pull_request(&url, token.as_deref(), seen.tag.as_deref())
        .await?
    else {
        return Ok(());
    };
    if let PullRequestState::Merged { branch, commit } = check.state {
        deliver(inner, ctx, &url, name, merged_text(&url, &branch, &commit))?;
    }
    seen.tag = check.tag;
    Ok(())
}

/// What it takes to ask whether the pull requests a task delivered are merged,
/// also after the task has ended.
pub(crate) struct Delivered {
    pub task: TaskId,
    pub factory: String,
    pub projects: Vec<String>,
    /// The factory's code forges.
    pub forges: Vec<Arc<dyn Forge>>,
}

impl Delivered {
    /// Of a task that may have ended.
    pub fn of(inner: &Inner, task: &TaskView) -> Self {
        let forges = inner.adapters.forges.values().cloned().collect();
        Self {
            task: task.id,
            factory: task.factory.clone(),
            projects: crate::runtime::projects_of(inner, task),
            forges,
        }
    }

    /// Whether at least one was merged and none is still open. One closed
    /// without merging was given up, often for another.
    pub async fn all_merged(&self, store: &dyn Store, secrets: &SecretValues) -> anyhow::Result<bool> {
        let task = store.task(self.task)?;
        let mut urls: Vec<_> = task
            .iter()
            .flat_map(|t| &t.deliverables)
            .filter_map(|d| d.url.as_deref())
            .filter_map(|url| self.forges.iter().find_map(|f| Some((f, f.pull_request(url)?))))
            .collect();
        urls.sort_by(|a, b| a.1.cmp(&b.1));
        urls.dedup_by(|a, b| a.1 == b.1);
        let read = ReadFor {
            factory: &self.factory,
            projects: &self.projects,
        };
        let mut merged = false;
        for (forge, url) in urls {
            let token = match forge.token_secret() {
                Some(name) => secrets.get(read, name).await?,
                None => None,
            };
            let check = forge.check_pull_request(&url, token.as_deref(), None).await?;
            match check.map(|c| c.state) {
                Some(PullRequestState::Merged { .. }) => merged = true,
                Some(PullRequestState::Closed) => {}
                Some(PullRequestState::Open) | None => return Ok(false),
            }
        }
        Ok(merged)
    }
}

/// Queue the message for the foreman and forget the follow, in one write. A
/// foreman waiting for you takes it at once; a busy one at its next turn.
fn deliver(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, url: &str, by: String, text: String) -> anyhow::Result<()> {
    let task = inner.adapters.store.task(ctx.id)?;
    let waiting = task
        .iter()
        .flat_map(|t| &t.questions)
        .any(|q| q.is_open() && q.kind == QuestionKind::Reply);
    let root = task.iter().flat_map(|t| &t.runs).find(|r| r.parent.is_none());
    let message = SendMessage {
        text: text.clone(),
        by: Some(by.clone()),
    };
    let delivered = inner.queue(ctx, message, |m| {
        inner.adapters.store.deliver_pull_request(ctx.id, url, m)
    })?;
    if delivered {
        emit(
            inner,
            ctx,
            root.map(|r| r.id),
            ActivityKind::UserMessage {
                text,
                by: Some(by),
                queued: !waiting,
            },
        );
    }
    Ok(())
}
