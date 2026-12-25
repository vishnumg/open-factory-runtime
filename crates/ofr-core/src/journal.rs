//! Restart recovery: each task's journal, and the factory copy it runs from.
//!
//! The spec says nothing about runtimes restarting, and neither do Warp's docs
//! beyond "an infrastructure-ended task is ERROR; retry it by hand", so all of
//! this is ofr's choice. While a task runs, core appends a step to its journal
//! at every point where the task's course depends on the outside world: a run's
//! sandbox opening, a turn starting and ending (with the edge and gates the
//! agent named in it), a child run starting, and questions put to a person.
//!
//! When ofrd starts again, it runs each unfinished task's code from the top
//! once more, in replay: steps already in the journal are taken from it instead
//! of being done again, and nothing is recorded or broadcast twice. Replay ends
//! where the journal does. A task that was waiting for a person waits again,
//! and when the answer comes its agent's session resumes in the same sandbox. A
//! turn the journal shows started but never ended was cut off: the run asks a
//! person whether to try again. Nothing is tried again without that answer.
//! Trying again adds to the journal: the next turn, or, when the run has to
//! start over in a new sandbox, that sandbox opening.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};

use ofr_ofs::ResolvedRepo;
use ofr_types::{QuestionView, RunId, RunState};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::adapters::AgentUser;
use crate::control::Finish;

/// Why a cut-off run ended.
pub(crate) const INTERRUPTED: &str = "interrupted: ofrd stopped during this turn";

/// Why a run an agent spawned ended with the turn that waited for it.
pub(crate) const CUT_OFF: &str = "the turn that started this run was cut off";

/// One step of a task's journal, for one run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "step", rename_all = "snake_case")]
pub(crate) enum Step {
    /// Preparing the run's sandbox started.
    Opening,
    /// The sandbox is ready and the harness session started.
    Opened {
        sandbox: String,
        user: AgentUser,
        workdir: String,
    },
    /// Preparing failed, and the run ended.
    OpenFailed {
        state: RunState,
        reason: String,
    },
    /// A blueprint stage's child run of this run was created.
    Child {
        run: RunId,
    },
    TurnStarted,
    /// The turn ended, with the edge and gates the agent named in it.
    TurnEnded {
        result: Option<String>,
        is_error: bool,
        cost_usd: Option<f64>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        over_budget: bool,
        finished: Option<Finish>,
        opened: Vec<(String, Option<String>)>,
        /// The summary the foreman gave `end_task` in this turn.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ended: Option<String>,
    },
    /// The turn ended without a result: the session died, or it was cancelled.
    TurnFailed {
        state: RunState,
        reason: String,
    },
    /// While the foreman waited for your message, a turn it took by itself
    /// sent the work to a stage (`finished`) or ended the task (`ended`).
    ActedAlone {
        finished: Option<Finish>,
        ended: Option<String>,
    },
    /// Questions put to a person; their answers are on the question rows.
    Asked {
        questions: Vec<QuestionView>,
    },
}

/// What a restarted ofrd needs to rebuild a task, beyond its row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Recovery {
    /// The copy of the factory the task runs from.
    pub factory: PathBuf,
    #[serde(default)]
    pub launch_repos: Vec<ResolvedRepo>,
    #[serde(default)]
    pub payload: Option<Value>,
    /// The benchmark trial the task is, when it is one.
    #[serde(default)]
    pub trial: Option<crate::benchmarks::Trial>,
    /// What a sealed task may have.
    #[serde(default)]
    pub sealed: Option<crate::sealed::Seal>,
}

/// A journal being replayed: each run's steps not yet taken.
#[derive(Debug, Default)]
pub(crate) struct Replay {
    steps: HashMap<RunId, VecDeque<Step>>,
}

impl Replay {
    pub fn new(steps: impl IntoIterator<Item = (RunId, Step)>) -> Self {
        let mut r = Self::default();
        for (run, step) in steps {
            r.steps.entry(run).or_default().push_back(step);
        }
        r
    }

    /// The run's next step, if the journal has one.
    pub fn next(&mut self, run: RunId) -> Option<Step> {
        self.steps.get_mut(&run).and_then(VecDeque::pop_front)
    }

    /// The run's next step, left in place.
    pub fn peek(&self, run: RunId) -> Option<&Step> {
        self.steps.get(&run).and_then(VecDeque::front)
    }
}

/// The sandboxes a journal shows were opened.
pub(crate) fn sandboxes<'a>(steps: impl IntoIterator<Item = &'a Step>) -> Vec<String> {
    steps
        .into_iter()
        .filter_map(|s| match s {
            Step::Opened { sandbox, .. } => Some(sandbox.clone()),
            _ => None,
        })
        .collect()
}

/// What a factory tree holds (§2). Only these are copied.
pub(crate) const FACTORY_ENTRIES: &[&str] = &[
    "factory.yaml",
    "stages",
    "workers",
    "skills",
    "automations",
    "runners",
    "webhooks",
    "scorers",
    "benchmarks",
];

/// The Git commit the factory at `root` is at: its checkout's HEAD, if the
/// factory's own files are as that commit has them. ofr only reads Git here;
/// without Git, or in no checkout, there is no commit to show.
pub(crate) async fn commit_of(root: &Path) -> Option<(String, String)> {
    let git = async |args: &[&str]| {
        let out = tokio::process::Command::new("git")
            // Reading must take no lock and start no file monitor.
            .args(["--no-optional-locks", "-c", "core.fsmonitor=false", "-C"])
            .arg(root)
            .args(args)
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true)
            .output()
            .await
            .ok()?;
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
    };
    let read = async {
        let head = git(&["rev-parse", "--verify", "HEAD"]).await?;
        let tree = git(&["rev-parse", "--verify", "HEAD:./"]).await?;
        let mut status = vec!["status", "--porcelain", "--ignored", "--untracked-files=all", "--"];
        status.extend(FACTORY_ENTRIES);
        git(&status).await?.is_empty().then_some((head, tree))
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), read)
        .await
        .ok()
        .flatten()
}

/// Copy a factory tree's entries (§2) from `from` to `to`. Symlinks are not
/// followed (§2: "Symlinks SHOULD NOT be followed").
pub(crate) fn copy_factory(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in FACTORY_ENTRIES {
        let src = from.join(entry);
        match std::fs::symlink_metadata(&src) {
            Ok(m) if m.is_dir() => copy_dir(&src, &to.join(entry))?,
            Ok(m) if m.is_file() => {
                std::fs::copy(&src, to.join(entry))?;
            }
            _ => {}
        }
    }
    Ok(())
}

pub(crate) fn copy_dir(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let dest = to.join(entry.file_name());
        if kind.is_dir() {
            copy_dir(&entry.path(), &dest)?;
        } else if kind.is_file() {
            std::fs::copy(entry.path(), dest)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steps_round_trip_and_replay_per_run() {
        let a = RunId::new();
        let b = RunId::new();
        let steps = vec![
            (a, Step::Opening),
            (
                a,
                Step::Opened {
                    sandbox: "c1".into(),
                    user: AgentUser {
                        name: "agent".into(),
                        home: "/home/agent".into(),
                    },
                    workdir: "/workspace".into(),
                },
            ),
            (a, Step::Child { run: b }),
            (b, Step::Opening),
            (a, Step::TurnStarted),
        ];
        for (_, s) in &steps {
            let v = serde_json::to_value(s).unwrap();
            assert_eq!(serde_json::from_value::<Step>(v).unwrap(), *s);
        }
        assert_eq!(sandboxes(steps.iter().map(|(_, s)| s)), vec!["c1".to_string()]);
        let mut r = Replay::new(steps);
        assert_eq!(r.next(b), Some(Step::Opening));
        assert_eq!(r.next(b), None);
        assert_eq!(r.next(a), Some(Step::Opening));
        assert!(matches!(r.next(a), Some(Step::Opened { .. })));
        assert_eq!(r.next(a), Some(Step::Child { run: b }));
        assert_eq!(r.next(a), Some(Step::TurnStarted));
        assert_eq!(r.next(a), None);
    }

    #[test]
    fn copies_only_the_factory_tree() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir_all(src.join("workers/a/skills/s")).unwrap();
        std::fs::create_dir_all(src.join(".git")).unwrap();
        std::fs::create_dir_all(src.join("node_modules")).unwrap();
        std::fs::write(src.join("factory.yaml"), "x").unwrap();
        std::fs::write(src.join("workers/a/worker.md"), "w").unwrap();
        std::fs::write(src.join("workers/a/skills/s/SKILL.md"), "s").unwrap();
        std::fs::write(src.join("README.md"), "r").unwrap();
        let dst = dir.path().join("dst");
        copy_factory(&src, &dst).unwrap();
        assert_eq!(std::fs::read_to_string(dst.join("factory.yaml")).unwrap(), "x");
        assert_eq!(
            std::fs::read_to_string(dst.join("workers/a/skills/s/SKILL.md")).unwrap(),
            "s"
        );
        assert!(!dst.join(".git").exists());
        assert!(!dst.join("node_modules").exists());
        assert!(!dst.join("README.md").exists());
    }
}
