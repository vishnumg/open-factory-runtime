//! `ofr benchmark`: start a benchmark run and follow it, show a run's
//! comparison, list runs, cancel one.

use std::collections::HashMap;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::time::Duration;

use ofr_types::{BenchmarkRunView, ConfigurationSummary, RunState, StartBenchmark, TrialView};

use crate::daemon::{COULD_NOT, Ctx, NOT_OK, OK, client_and_factory, connect};

pub struct BenchmarkArgs {
    pub suite: String,
    pub factory: Option<String>,
    pub dir: Option<PathBuf>,
    pub request: StartBenchmark,
    pub detach: bool,
}

pub async fn benchmark_run(ctx: &Ctx, args: BenchmarkArgs) -> u8 {
    let (client, name) = match client_and_factory(ctx, args.factory.as_deref(), args.dir.as_deref()).await {
        Ok(x) => x,
        Err(code) => return code,
    };
    let run = match client.start_benchmark(&name, &args.suite, &args.request).await {
        Ok(r) => r,
        Err(e) => return ctx.api_fail(&e),
    };
    let short = run.id.short();
    if args.detach {
        if ctx.json {
            outln!("{}", serde_json::to_string(&run).unwrap());
        } else {
            outln!("{short}");
            if std::io::stderr().is_terminal() {
                eprintln!("see it with: ofr benchmark show {short}");
            }
        }
        return OK;
    }
    if !ctx.json {
        outln!(
            "benchmark run {short}: suite {}, {} trials, {} at a time",
            run.suite,
            run.trials.len(),
            run.parallel
        );
    }
    // Follow by polling: a trial's progress is its task's, which `ofr attach`
    // shows in full.
    let mut seen: HashMap<(String, String), (RunState, Option<bool>)> = HashMap::new();
    let detach = tokio::signal::ctrl_c();
    tokio::pin!(detach);
    let mut run = run;
    loop {
        if !ctx.json {
            for t in &run.trials {
                let key = (t.task_slug.clone(), t.configuration.clone());
                let now = (t.state, t.correct);
                if seen.get(&key) != Some(&now) && (t.task.is_some() || t.state != RunState::Queued) {
                    outln!("{}", trial_line(t));
                }
                seen.insert(key, now);
            }
        }
        if run.state.is_final() {
            break;
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            _ = &mut detach => {
                if !ctx.json {
                    outln!("detached; the run goes on. See it with: ofr benchmark show {short}");
                }
                return OK;
            }
        }
        run = match client.benchmark_run(&run.id.to_string()).await {
            Ok(r) => r,
            Err(e) => return ctx.api_fail(&e),
        };
    }
    if ctx.json {
        outln!("{}", serde_json::to_string(&run).unwrap());
    } else {
        outln!();
        out!("{}", report(&run, false));
    }
    if run.state == RunState::Succeeded { OK } else { NOT_OK }
}

pub async fn benchmark_show(ctx: &Ctx, id: &str, trials: bool) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.benchmark_run(id).await {
        Ok(run) if ctx.json => {
            outln!("{}", serde_json::to_string(&run).unwrap());
            OK
        }
        Ok(run) => {
            out!("{}", report(&run, trials));
            OK
        }
        Err(e) => ctx.api_fail(&e),
    }
}

pub async fn benchmark_ls(ctx: &Ctx, factory: Option<&str>, limit: usize) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.benchmark_runs(factory, limit).await {
        Ok(list) if ctx.json => {
            outln!("{}", serde_json::to_string(&list).unwrap());
            OK
        }
        Ok(list) => {
            if list.is_empty() {
                outln!("no benchmark runs");
            }
            for r in &list {
                let done = r.trials.iter().filter(|t| t.state.is_final()).count();
                outln!(
                    "{}\t{}\t{}\t{}\t{}\t{done}/{} trials",
                    r.id.short(),
                    r.created_at.strftime("%Y-%m-%d %H:%M:%S"),
                    r.factory,
                    r.suite,
                    r.state,
                    r.trials.len()
                );
            }
            OK
        }
        Err(e) => ctx.api_fail(&e),
    }
}

pub async fn benchmark_cancel(ctx: &Ctx, id: &str) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.cancel_benchmark(id).await {
        Ok(run) if ctx.json => {
            outln!("{}", serde_json::to_string(&run).unwrap());
            OK
        }
        Ok(run) => {
            outln!("cancelling benchmark run {}", run.id.short());
            OK
        }
        Err(e) => {
            let code = ctx.api_fail(&e);
            if code == OK { COULD_NOT } else { code }
        }
    }
}

/// One trial's progress line.
fn trial_line(t: &TrialView) -> String {
    let task = t.task.map(|id| id.short()).unwrap_or_else(|| "-".into());
    let verdict = match t.correct {
        Some(true) => "\tcorrect",
        Some(false) => "\tincorrect",
        None => "",
    };
    format!("{task}\t{} × {}\t{}{verdict}", t.task_slug, t.configuration, t.state)
}

/// `ofr benchmark show`: the header, the comparison table, what stands out,
/// what is missing, and the trials when asked.
pub fn report(run: &BenchmarkRunView, trials: bool) -> String {
    let mut out = String::new();
    let target = match (&run.target.worker, &run.target.stage) {
        (Some(w), _) => format!("worker {w}"),
        (_, Some(s)) => format!("stage {s}"),
        _ => "the whole task".into(),
    };
    out.push_str(&format!(
        "benchmark run {}  {}  suite {} ({target})  {}\n\n",
        run.id.short(),
        run.factory,
        run.suite,
        run.state
    ));
    let scorers: Vec<String> = {
        let mut names: Vec<String> = vec![];
        for s in &run.summary {
            for a in &s.scorers {
                if !names.contains(&a.scorer) {
                    names.push(a.scorer.clone());
                }
            }
        }
        names
    };
    let mut rows: Vec<Vec<String>> = vec![];
    let mut head = vec!["CONFIGURATION".to_string(), "TRIALS".into(), "CORRECT".into()];
    head.extend(scorers.iter().map(|s| s.to_uppercase()));
    head.extend(["AVG COST".into(), "AVG TIME".into(), "TOTAL COST".into()]);
    rows.push(head);
    for s in &run.summary {
        let mut row = vec![
            s.configuration.clone(),
            if s.finished == s.trials {
                s.trials.to_string()
            } else {
                format!("{}/{}", s.finished, s.trials)
            },
            if s.judged == 0 {
                "-".into()
            } else {
                format!("{}/{} ({:.0}%)", s.correct, s.judged, rate(s) * 100.0)
            },
        ];
        for name in &scorers {
            row.push(
                s.scorers
                    .iter()
                    .find(|a| &a.scorer == name)
                    .map(|a| format!("{:.2}", a.average))
                    .unwrap_or_else(|| "-".into()),
            );
        }
        row.push(s.avg_cost_usd.map(usd).unwrap_or_else(|| "-".into()));
        row.push(s.avg_duration_ms.map(duration).unwrap_or_else(|| "-".into()));
        row.push(usd(s.total_cost_usd));
        rows.push(row);
    }
    out.push_str(&table(&rows));
    let lines = highlights(&run.summary);
    if !lines.is_empty() {
        out.push('\n');
        for l in lines {
            out.push_str(&l);
            out.push('\n');
        }
    }
    let warnings = warnings(run);
    if !warnings.is_empty() {
        out.push('\n');
        for w in warnings {
            out.push_str(&format!("warning: {w}\n"));
        }
    }
    if trials {
        out.push('\n');
        let mut rows = vec![vec![
            "TASK".to_string(),
            "BENCHMARK TASK".into(),
            "CONFIGURATION".into(),
            "STATE".into(),
            "CORRECT".into(),
            "COST".into(),
            "TIME".into(),
        ]];
        for t in &run.trials {
            rows.push(vec![
                t.task.map(|id| id.short()).unwrap_or_else(|| "-".into()),
                t.task_slug.clone(),
                t.configuration.clone(),
                t.state.to_string(),
                match t.correct {
                    Some(true) => "yes".into(),
                    Some(false) => "no".into(),
                    None => "-".into(),
                },
                t.cost_usd.map(usd).unwrap_or_else(|| "-".into()),
                t.duration_ms.map(duration).unwrap_or_else(|| "-".into()),
            ]);
        }
        out.push_str(&table(&rows));
    }
    out
}

fn rate(s: &ConfigurationSummary) -> f64 {
    if s.judged == 0 {
        0.0
    } else {
        s.correct as f64 / s.judged as f64
    }
}

/// The best quality, cheapest and fastest configuration, once at least two
/// have results to compare. Configurations that tie are named together.
fn highlights(summary: &[ConfigurationSummary]) -> Vec<String> {
    let mut out = vec![];
    let judged: Vec<(&ConfigurationSummary, f64)> =
        summary.iter().filter(|s| s.judged > 0).map(|s| (s, -rate(s))).collect();
    if let Some((names, best)) = best(&judged) {
        out.push(format!("best quality: {names} ({:.0}% correct)", -best * 100.0));
    }
    let costed: Vec<(&ConfigurationSummary, f64)> =
        summary.iter().filter_map(|s| s.avg_cost_usd.map(|c| (s, c))).collect();
    if let Some((names, c)) = best(&costed) {
        out.push(format!("cheapest: {names} ({} a trial)", usd(c)));
    }
    let timed: Vec<(&ConfigurationSummary, f64)> = summary
        .iter()
        .filter_map(|s| s.avg_duration_ms.map(|d| (s, (d / 1000) as f64)))
        .collect();
    if let Some((names, d)) = best(&timed) {
        out.push(format!("fastest: {names} ({} a trial)", duration(d as u64 * 1000)));
    }
    out
}

/// The configurations with the lowest value, as shown, when at least two
/// have one and they do not all tie.
fn best(values: &[(&ConfigurationSummary, f64)]) -> Option<(String, f64)> {
    if values.len() < 2 {
        return None;
    }
    // Compare as shown: cents, whole seconds, whole percents.
    let shown = |x: f64| (x * 100.0).round() as i64;
    let low = values.iter().map(|(_, x)| shown(*x)).min()?;
    let winners: Vec<&str> = values
        .iter()
        .filter(|(_, x)| shown(*x) == low)
        .map(|(s, _)| s.configuration.as_str())
        .collect();
    if winners.len() == values.len() {
        return None;
    }
    let value = values.iter().find(|(_, x)| shown(*x) == low)?.1;
    Some((winners.join(" and "), value))
}

/// What the comparison lacks: trials that never finished, correctness not
/// judged, and judging that failed.
fn warnings(run: &BenchmarkRunView) -> Vec<String> {
    let mut out = vec![];
    for s in &run.summary {
        let unfinished = s.trials - s.finished;
        if run.state.is_final() && unfinished > 0 {
            out.push(format!(
                "{}: {unfinished} of {} trials did not finish; averages leave them out",
                s.configuration, s.trials
            ));
        }
        let unsuccessful = s.finished.saturating_sub(s.succeeded);
        if unsuccessful > 0 {
            out.push(format!(
                "{}: {unsuccessful} of {} trials did not succeed; average cost and time leave them out",
                s.configuration, s.trials
            ));
        }
        let unjudged = s.finished.saturating_sub(s.judged + s.scoring_errors);
        if run.state.is_final() && unjudged > 0 {
            out.push(format!(
                "{}: {unjudged} finished trials have no correctness result",
                s.configuration
            ));
        }
        if s.scoring_errors > 0 {
            out.push(format!(
                "{}: judging failed for {} trials; they count as neither correct nor incorrect",
                s.configuration, s.scoring_errors
            ));
        }
    }
    out
}

/// Dollars to the cent, or to four places below a cent, so a cheap trial
/// does not read as free.
fn usd(x: f64) -> String {
    if x > 0.0 && x < 0.005 {
        format!("${x:.4}")
    } else {
        format!("${x:.2}")
    }
}

fn duration(ms: u64) -> String {
    let s = ms / 1000;
    if s >= 3600 {
        format!("{}h{:02}m", s / 3600, (s % 3600) / 60)
    } else if s >= 60 {
        format!("{}m{:02}s", s / 60, s % 60)
    } else {
        format!("{s}s")
    }
}

/// Left-aligned columns, two spaces apart.
fn table(rows: &[Vec<String>]) -> String {
    let cols = rows.iter().map(Vec::len).max().unwrap_or(0);
    let widths: Vec<usize> = (0..cols)
        .map(|c| {
            rows.iter()
                .filter_map(|r| r.get(c))
                .map(|x| x.chars().count())
                .max()
                .unwrap_or(0)
        })
        .collect();
    let mut out = String::new();
    for r in rows {
        let line: Vec<String> = r
            .iter()
            .enumerate()
            .map(|(i, x)| format!("{x:<w$}", w = widths[i]))
            .collect();
        out.push_str(line.join("  ").trim_end());
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summary(name: &str, correct: usize, judged: usize, cost: f64, ms: u64) -> ConfigurationSummary {
        ConfigurationSummary {
            configuration: name.into(),
            trials: judged,
            finished: judged,
            succeeded: judged,
            correct,
            judged,
            scoring_errors: 0,
            scorers: vec![],
            avg_cost_usd: Some(cost),
            avg_duration_ms: Some(ms),
            total_cost_usd: cost * judged as f64,
        }
    }

    #[test]
    fn highlights_name_the_best_cheapest_and_fastest() {
        let s = vec![summary("opus", 2, 2, 1.5, 90_000), summary("haiku", 1, 2, 0.1, 30_000)];
        assert_eq!(
            highlights(&s),
            vec![
                "best quality: opus (100% correct)".to_string(),
                "cheapest: haiku ($0.10 a trial)".into(),
                "fastest: haiku (30s a trial)".into(),
            ]
        );
        assert_eq!(usd(0.0025), "$0.0025");
        assert_eq!(usd(0.0), "$0.00");
        assert_eq!(usd(1.5), "$1.50");
        // One configuration has nothing to compare against, and a tie
        // across all of them singles none out.
        assert!(highlights(&s[..1]).is_empty());
        let tie = vec![summary("a", 1, 2, 0.1, 30_000), summary("b", 1, 2, 0.1, 30_400)];
        assert!(highlights(&tie).is_empty());
        let three = vec![
            summary("a", 2, 2, 0.1, 30_000),
            summary("b", 2, 2, 0.2, 40_000),
            summary("c", 1, 2, 0.3, 50_000),
        ];
        assert_eq!(highlights(&three)[0], "best quality: a and b (100% correct)");
    }
}
