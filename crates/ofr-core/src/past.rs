//! A factory's past tasks as files, for a worker with `x-past-tasks: true`
//! (ofr's extension): one folder for each task of the last 30 days, with
//! `task.json` and a transcript for each stage it went through.

use std::path::Path;
use std::time::Duration;

use jiff::Timestamp;
use ofr_types::{Activity, ActivityKind, RunId, RunState, RunView, TaskId, TaskView};
use serde::Serialize;

use crate::adapters::{ScoreFilter, TaskFilter};
use crate::runtime::Inner;
use crate::scoring::{task_activity, transcript};

const PERIOD: Duration = Duration::from_secs(30 * 24 * 3600);

/// `task.json`.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct About<'a> {
    id: TaskId,
    started_at: Timestamp,
    finished_at: Option<Timestamp>,
    repositories: Vec<String>,
    factory_commit: &'a Option<String>,
    request: &'a str,
    status: RunState,
    cost_usd: Option<f64>,
    result: Option<&'a str>,
    stages: Vec<Visit>,
    /// What a person was asked, and said.
    answers: Vec<Asked<'a>>,
    messages: Vec<Said<'a>>,
    scores: Vec<Scored<'a>>,
}

/// One visit to a stage, or one run of a factory without stages.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Visit {
    stage: Option<String>,
    worker: String,
    transcript: String,
    /// What its run cost, on the run's last visit.
    cost_usd: Option<f64>,
    seconds: u64,
    output: Option<String>,
}

#[derive(Serialize)]
struct Asked<'a> {
    kind: ofr_types::QuestionKind,
    stage: &'a str,
    question: &'a str,
    answer: &'a str,
}

#[derive(Serialize)]
struct Said<'a> {
    at: Timestamp,
    text: &'a str,
}

#[derive(Serialize)]
struct Scored<'a> {
    scorer: &'a str,
    label: &'a Option<String>,
    passed: Option<bool>,
    reasoning: &'a Option<String>,
}

/// Write the factory's past tasks into `to`, but for `own` and test runs.
pub(crate) fn write(inner: &Inner, factory: &str, own: TaskId, to: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(to)?;
    let since = Timestamp::now() - PERIOD;
    let mut before = None;
    loop {
        let filter = TaskFilter {
            factory: Some(factory.to_string()),
            before,
            ..TaskFilter::default()
        };
        let page = inner.adapters.store.tasks(&filter)?;
        let Some(last) = page.last() else { return Ok(()) };
        before = Some(last.id);
        for task in &page {
            if task.created_at < since {
                return Ok(());
            }
            if task.id != own && task.trial.is_none() && !task.sealed {
                write_task(inner, task, &to.join(task.id.to_string()))?;
            }
        }
    }
}

fn write_task(inner: &Inner, task: &TaskView, to: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(to)?;
    let history = task_activity(inner, task.id)?;
    let judges: Vec<RunId> = task.runs.iter().filter(|r| r.scorer.is_some()).map(|r| r.id).collect();
    let work: Vec<&Activity> = history
        .iter()
        .filter(|a| !a.run.is_some_and(|r| judges.contains(&r)))
        .collect();
    let mut stages: Vec<(RunId, Visit)> = vec![];
    for part in parts(task, &work) {
        let name = part.stage.unwrap_or(&part.run.worker);
        let file = format!("{:02}-{name}.md", stages.len() + 1);
        std::fs::write(to.join(&file), transcript(task, &part.items))?;
        let (first, last) = (part.items.first(), part.items.last());
        let seconds = match (first, last) {
            (Some(a), Some(b)) => b.time.duration_since(a.time).as_secs().max(0) as u64,
            _ => 0,
        };
        for (run, earlier) in &mut stages {
            if *run == part.run.id {
                earlier.cost_usd = None;
            }
        }
        let visit = Visit {
            stage: part.stage.map(String::from),
            worker: part.run.worker.clone(),
            transcript: file,
            cost_usd: part.run.cost_usd,
            seconds,
            output: part.output,
        };
        stages.push((part.run.id, visit));
    }
    let scores = inner.adapters.store.scores(&ScoreFilter {
        task: Some(task.id),
        limit: 1000,
        ..ScoreFilter::default()
    })?;
    let root = task.runs.iter().find(|r| r.parent.is_none());
    let about = About {
        id: task.id,
        started_at: task.created_at,
        finished_at: task.finished_at,
        repositories: crate::runtime::projects_of(inner, task),
        factory_commit: &task.factory_commit,
        request: &task.prompt,
        status: task.state,
        cost_usd: task.cost_usd,
        result: root.and_then(|r| r.result.as_deref()),
        stages: stages.into_iter().map(|(_, v)| v).collect(),
        answers: task
            .questions
            .iter()
            .filter_map(|q| {
                Some(Asked {
                    kind: q.kind,
                    stage: &q.stage,
                    question: &q.prompt,
                    answer: q.answer.as_deref()?,
                })
            })
            .collect(),
        messages: history
            .iter()
            .filter_map(|a| match &a.kind {
                ActivityKind::UserMessage { text, .. } => Some(Said { at: a.time, text }),
                _ => None,
            })
            .collect(),
        scores: scores
            .iter()
            .map(|s| Scored {
                scorer: &s.scorer,
                label: &s.label,
                passed: s.passed,
                reasoning: &s.reasoning,
            })
            .collect(),
    };
    std::fs::write(to.join("task.json"), serde_json::to_vec_pretty(&about)?)?;
    Ok(())
}

struct Part<'a> {
    stage: Option<&'a str>,
    run: &'a RunView,
    items: Vec<&'a Activity>,
    output: Option<String>,
}

/// A task's work in parts: its visits to stages, or its runs when it had none.
fn parts<'a>(task: &'a TaskView, work: &[&'a Activity]) -> Vec<Part<'a>> {
    let mut out = vec![];
    for (i, a) in work.iter().enumerate() {
        let ActivityKind::StageStarted { stage, .. } = &a.kind else {
            continue;
        };
        let end = work[i..].iter().position(|b| {
            b.run == a.run && matches!(&b.kind, ActivityKind::StageFinished { stage: s, .. } if s == stage)
        });
        let items = match end {
            Some(n) => &work[i..=i + n],
            None => &work[i..],
        };
        let output = end.and_then(|n| match &work[i + n].kind {
            ActivityKind::StageFinished { outputs, .. } => outputs.clone(),
            _ => None,
        });
        let child = task.runs.iter().find(|r| {
            r.scorer.is_none() && r.parent == a.run && r.stage.as_deref() == Some(stage) && r.parent.is_some()
        });
        let run = child.or_else(|| task.runs.iter().find(|r| Some(r.id) == a.run));
        let Some(run) = run else { continue };
        out.push(Part {
            stage: Some(stage),
            run,
            items: items.to_vec(),
            output,
        });
    }
    if out.is_empty() {
        for run in task.runs.iter().filter(|r| r.scorer.is_none()) {
            out.push(Part {
                stage: None,
                run,
                items: work.iter().copied().filter(|a| a.run == Some(run.id)).collect(),
                output: run.result.clone(),
            });
        }
    }
    out
}
