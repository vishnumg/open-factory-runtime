//! Spending limits, one per task and one per factory and calendar month.
//!
//! The spec has none, so all of this is ofr's choice. A run checks both before
//! it opens and before each turn. At a limit it asks a person whether to raise
//! it or stop. The harness is told what is left when its session starts, so
//! one long turn cannot run far past the limit. Costs are the harness's own
//! estimates and arrive when a turn ends: runs at work at the same time are
//! each told the same rest.

use std::sync::Arc;

use jiff::{Timestamp, ZonedDateTime};
use ofr_types::{
    Answer, ChangeSettings, FactorySettingsView, LimitOn, QuestionId, QuestionKind, QuestionView, RAISE, STOP,
    SpendingLimit,
};

use crate::journal::Step;
use crate::runtime::{Inner, Live, Runtime, RuntimeError, Stop, TaskCtx, ask, asks_again};

/// Less than this is nothing left.
const CENT: f64 = 0.01;

pub(crate) fn left(l: &SpendingLimit) -> f64 {
    l.limit_usd - l.spent_usd
}

/// When this calendar month began, where ofrd runs.
fn month_start() -> anyhow::Result<Timestamp> {
    Ok(ZonedDateTime::now().first_of_month()?.start_of_day()?.timestamp())
}

/// A limit a person or a caller names.
pub(crate) fn check(limit: Option<f64>) -> Result<(), RuntimeError> {
    match limit {
        Some(usd) if !usd.is_finite() || usd < CENT => Err(RuntimeError::Invalid(format!(
            "a spending limit is at least $0.01, not {usd}"
        ))),
        _ => Ok(()),
    }
}

impl Inner {
    /// The task's limit or its factory's for the month, whichever has less left.
    fn limit(&self, ctx: &TaskCtx) -> anyhow::Result<Option<SpendingLimit>> {
        let store = &self.adapters.store;
        let factory = &ctx.factory.view.name;
        let task = store.task(ctx.id)?;
        // The test runs of an improvement round have one limit together, and
        // are not on the month's.
        if let Some(round) = task.as_ref().and_then(|t| t.trial.as_ref()?.round) {
            return self.round_limit(factory, round);
        }
        let task = task.and_then(|t| {
            Some(SpendingLimit {
                on: LimitOn::Task,
                limit_usd: t.limit_usd?,
                spent_usd: t.cost_usd.unwrap_or(0.0),
            })
        });
        let month = match store.factory_settings(factory)?.month_limit_usd {
            // A try is no task of an added factory with its name.
            Some(limit_usd) if !ctx.is_try() => Some(SpendingLimit {
                on: LimitOn::Month,
                limit_usd,
                spent_usd: store.spent(factory, month_start()?)?,
            }),
            _ => None,
        };
        Ok(task.into_iter().chain(month).min_by(|a, b| left(a).total_cmp(&left(b))))
    }

    /// What a factory has spent this month and its limit, once that is reached.
    pub(crate) fn month_reached(&self, factory: &str) -> anyhow::Result<Option<(f64, f64)>> {
        let store = &self.adapters.store;
        let Some(limit) = store.factory_settings(factory)?.month_limit_usd else {
            return Ok(None);
        };
        let spent = store.spent(factory, month_start()?)?;
        Ok((limit - spent < CENT).then_some((spent, limit)))
    }

    /// The limit on the test runs of an improvement round.
    pub(crate) fn round_limit(&self, factory: &str, round: ofr_types::TaskId) -> anyhow::Result<Option<SpendingLimit>> {
        let store = &self.adapters.store;
        let Some(limit_usd) = store.factory_settings(factory)?.round_limit_usd else {
            return Ok(None);
        };
        Ok(Some(SpendingLimit {
            on: LimitOn::Round,
            limit_usd,
            spent_usd: store.spent_on_round(round)?,
        }))
    }

    /// The limit that lets the task spend nothing more, if one does.
    pub(crate) fn reached(&self, ctx: &TaskCtx) -> anyhow::Result<Option<SpendingLimit>> {
        Ok(self.limit(ctx)?.filter(|l| left(l) < CENT))
    }

    /// What a session that starts now may spend.
    pub(crate) fn budget(&self, ctx: &TaskCtx) -> Result<Option<f64>, Stop> {
        let limit = self.limit(ctx).map_err(unknown)?;
        Ok(limit.map(|l| left(&l).max(CENT)))
    }

    /// Let the runs go on that asked about a limit that no longer holds them.
    fn release(&self, by: Option<String>) {
        let tasks: Vec<Arc<TaskCtx>> = self.tasks.lock().unwrap().values().cloned().collect();
        for ctx in tasks {
            let open = match self.adapters.store.task(ctx.id) {
                Ok(t) => t.map(|t| t.questions).unwrap_or_default(),
                Err(_) => continue,
            };
            for q in open.iter().filter(|q| q.is_open() && q.kind == QuestionKind::Limit) {
                if !matches!(self.reached(&ctx), Ok(None)) {
                    break;
                }
                let raised = Answer {
                    choice: Some(RAISE.into()),
                    by: by.clone(),
                    ..Default::default()
                };
                if let Err(e) = self.settle(&ctx, q, raised, "the spending limit") {
                    tracing::debug!(task = %ctx.id, error = %e, "the question was answered just before");
                }
            }
        }
    }
}

fn unknown(e: anyhow::Error) -> Stop {
    Stop::error(format!("could not read what the task has spent: {e:#}"))
}

/// What a person reads when a limit is reached.
fn reason(ctx: &TaskCtx, l: &SpendingLimit) -> String {
    let (spent, limit) = (l.spent_usd, l.limit_usd);
    match l.on {
        LimitOn::Task => format!("this task has spent ${spent:.2}, and its limit is ${limit:.2}"),
        LimitOn::Round => {
            format!("the round's test runs have spent ${spent:.2}, and their limit is ${limit:.2}")
        }
        LimitOn::Month => format!(
            "the factory `{}` has spent ${spent:.2} this month, and its limit is ${limit:.2}",
            ctx.factory.view.name
        ),
    }
}

fn asks_about_limit(step: &Step) -> bool {
    matches!(step, Step::Asked { questions } if questions.iter().any(|q| q.kind == QuestionKind::Limit))
}

/// Return once the run may spend. At a limit it asks a person, unless it is
/// one nobody is asked about: a run an agent spawned, a benchmark trial or a
/// judge ends there.
pub(crate) async fn may_spend(inner: &Arc<Inner>, ctx: &Arc<TaskCtx>, live: &mut Live) -> Result<(), Stop> {
    let id = live.run.id;
    loop {
        let asked = ctx.next_step_is(id, asks_about_limit);
        if !asked && ctx.next_step_is(id, |_| true) {
            // What the journal shows was done was allowed then.
            return Ok(());
        }
        let limit = match inner.reached(ctx).map_err(unknown)? {
            Some(l) => l,
            None if !asked => return Ok(()),
            // The journal has the question; this stands in for it.
            None => SpendingLimit {
                on: LimitOn::Task,
                limit_usd: 0.0,
                spent_usd: 0.0,
            },
        };
        let reason = reason(ctx, &limit);
        let end = |why: &str| Stop {
            last: true,
            ..Stop::failed(format!("{reason}{why}"))
        };
        if !asks_again(ctx, &live.run) {
            return Err(end(""));
        }
        if !asked {
            ctx.go_live();
        }
        let q = QuestionView {
            id: QuestionId::new(),
            task: ctx.id,
            run: id,
            kind: QuestionKind::Limit,
            stage: live.run.stage.clone().unwrap_or_default(),
            gate: None,
            prompt: reason.clone(),
            outputs: None,
            note: None,
            opened_at: Timestamp::now(),
            answers: vec![RAISE.into(), STOP.into()],
            limit: Some(limit),
            proposal: None,
            answer: None,
            choice: None,
            answered_by: None,
            answered_at: None,
        };
        let q = ask(inner, ctx, live, vec![q]).await?.remove(0);
        if q.choice.as_deref() != Some(RAISE) {
            return Err(Stop {
                last: true,
                ..Stop::failed(format!("stopped at a spending limit: {}", q.prompt))
            });
        }
    }
}

/// The new limit in an answer to a [`QuestionKind::Limit`] question, and the
/// answer as it is kept. `None` when the person stops the run.
fn raised(q: &QuestionView, answer: &Answer) -> Result<Option<(f64, Answer)>, String> {
    let text = answer.answer.trim();
    let word = text.split_whitespace().next().unwrap_or_default();
    let (raises, rest) = match &answer.choice {
        Some(c) => (c.trim().eq_ignore_ascii_case(RAISE), text),
        None if word.eq_ignore_ascii_case(RAISE) => (true, text[word.len()..].trim()),
        None => (false, text),
    };
    if !raises {
        return Ok(None);
    }
    let amount = rest.strip_prefix("to ").unwrap_or(rest).trim();
    let named = amount.strip_prefix('$').unwrap_or(amount).parse::<f64>().ok();
    let spent = q.limit.map_or(0.0, |l| l.spent_usd);
    let usd = answer
        .limit_usd
        .or(named)
        .ok_or_else(|| format!("say what to raise the limit to, above the ${spent:.2} spent, such as `raise 20`"))?;
    if !usd.is_finite() || usd < spent + CENT {
        return Err(format!("the new limit has to be above the ${spent:.2} already spent"));
    }
    let kept = Answer {
        answer: format!("to ${usd:.2}"),
        choice: Some(RAISE.into()),
        limit_usd: Some(usd),
        by: answer.by.clone(),
    };
    Ok(Some((usd, kept)))
}

impl Runtime {
    /// Apply an answer that raises a limit, before the run that asked reads
    /// the limit again. Returns the answer to keep.
    pub(crate) fn raise(&self, ctx: &TaskCtx, q: &QuestionView, answer: Answer) -> Result<Answer, RuntimeError> {
        let Some((usd, kept)) = raised(q, &answer).map_err(RuntimeError::Invalid)? else {
            return Ok(answer);
        };
        let store = &self.inner.adapters.store;
        match q.limit.map(|l| l.on) {
            Some(LimitOn::Month) => {
                let factory = &ctx.factory.view.name;
                let mut settings = store.factory_settings(factory)?;
                settings.month_limit_usd = Some(usd);
                store.put_factory_settings(factory, &settings)?;
            }
            _ => store.set_task_limit(q.task, Some(usd))?,
        }
        Ok(kept)
    }

    /// Other runs may have asked about the limit that was raised.
    pub(crate) fn after_raise(&self, q: &QuestionView) {
        if q.kind == QuestionKind::Limit && q.choice.as_deref() == Some(RAISE) {
            self.inner.release(q.answered_by.clone());
        }
    }

    /// What ofr keeps about a factory outside its files.
    pub fn factory_settings(&self, name: &str) -> Result<FactorySettingsView, RuntimeError> {
        self.loaded(name)?;
        let store = &self.inner.adapters.store;
        Ok(FactorySettingsView {
            settings: store.factory_settings(name)?,
            month_spent_usd: store.spent(name, month_start()?)?,
        })
    }

    /// Change a factory's settings. A task's own limit is set when it starts,
    /// so a new one is for later tasks.
    pub fn change_settings(&self, name: &str, change: ChangeSettings) -> Result<FactorySettingsView, RuntimeError> {
        let loaded = self.loaded(name)?;
        let store = &self.inner.adapters.store;
        let mut settings = store.factory_settings(name)?;
        if let Some(limit) = change.task_limit_usd {
            check(limit)?;
            settings.task_limit_usd = limit;
        }
        if let Some(limit) = change.month_limit_usd {
            check(limit)?;
            settings.month_limit_usd = limit;
        }
        if let Some(limit) = change.round_limit_usd {
            check(limit)?;
            settings.round_limit_usd = limit;
        }
        for (folder, setting) in [
            (change.visible_tests, &mut settings.visible_tests),
            (change.hidden_tests, &mut settings.hidden_tests),
        ] {
            let Some(folder) = folder else { continue };
            if let Some(folder) = &folder {
                crate::rounds::check_tests(folder, &loaded).map_err(RuntimeError::Invalid)?;
            }
            *setting = folder;
        }
        if let Some(on) = change.auto_update {
            if loaded.view.github.is_none() {
                return Err(RuntimeError::Invalid(format!(
                    "factory `{name}` is not from GitHub, so it has no automatic updates"
                )));
            }
            settings.auto_update = on;
        }
        store.put_factory_settings(name, &settings)?;
        self.inner.release(None);
        self.factory_settings(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn question() -> QuestionView {
        QuestionView {
            id: QuestionId::new(),
            task: ofr_types::TaskId::new(),
            run: ofr_types::RunId::new(),
            kind: QuestionKind::Limit,
            stage: String::new(),
            gate: None,
            prompt: String::new(),
            outputs: None,
            note: None,
            opened_at: Timestamp::now(),
            answers: vec![RAISE.into(), STOP.into()],
            proposal: None,
            limit: Some(SpendingLimit {
                on: LimitOn::Task,
                limit_usd: 10.0,
                spent_usd: 10.5,
            }),
            answer: None,
            choice: None,
            answered_by: None,
            answered_at: None,
        }
    }

    #[test]
    fn a_limit_is_raised_in_words_or_with_a_number() {
        let q = question();
        let text = |t: &str| Answer {
            answer: t.into(),
            ..Default::default()
        };
        for t in ["raise 20", "Raise to $20", "raise $20.00"] {
            assert_eq!(raised(&q, &text(t)).unwrap().unwrap().0, 20.0, "{t}");
        }
        let chosen = Answer {
            choice: Some("raise".into()),
            limit_usd: Some(20.0),
            ..Default::default()
        };
        assert_eq!(raised(&q, &chosen).unwrap().unwrap().0, 20.0);
        for t in ["raise", "raise it", "raise 10", "raise 10.5", "raise NaN", "raise inf"] {
            assert!(raised(&q, &text(t)).is_err(), "{t}");
        }
        for t in ["stop", "yes", "raisebread", ""] {
            assert!(raised(&q, &text(t)).unwrap().is_none(), "{t}");
        }
    }
}
