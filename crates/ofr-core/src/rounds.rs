//! Improvement rounds (ofr's extension): a worker with `x-comparisons: run`
//! changes its own factory, and the command `factory-compare COMMIT` measures
//! whether the change made it better.
//!
//! A comparison runs the factory in use and the one in the commit on the same
//! test tasks, [`RUNS`] times each, taking turns. The test tasks are two
//! folders outside the factory (`visibleTests` and `hiddenTests` in its
//! settings), written as benchmarks (§5.8). Every test run is a sealed trial,
//! judged by the judge of the factory in use. The worker learns the results
//! of hidden tasks only as totals. A round has one finished comparison: with
//! more, a change would sooner or later win by luck.
//!
//! The comparison is ofrd's work, not the worker's: it goes on by itself after
//! a restart, and asking again for the same commit joins it. It ends when the
//! round's task does, and without a result when a test run fails twice or the
//! round's limit is reached.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use jiff::Timestamp;
use ofr_ofs::model::Comparisons;
use ofr_types::{
    ByVersion, ComparisonResult, ComparisonView, FactoryView, HiddenResults, Passes, RoundView, RunId, RunState,
    ScoreStatus, Target, TaskId, TaskTally, TaskView, TestRunView, TrialRef, VersionResult,
};
use serde::{Deserialize, Serialize};

use crate::adapters::{AgentUser, ExecOptions, Sandbox, ScoreFilter};
use crate::benchmarks::{Assignment, TestTask, answer_gates, configurations, judge_trial, start_trial, target};
use crate::deliverables::{Place, copy_out};
use crate::journal::{INTERRUPTED, copy_factory};
use crate::places::Lent;
use crate::runtime::{Inner, LoadedFactory, Runtime, RuntimeError, Stop, TaskCtx, shell_word, view_of};
use crate::sealed::Seal;

/// How often each version does each test task.
const RUNS: usize = 3;
/// Test runs at once. The limit on all runs at work applies too.
const PARALLEL: usize = 2;
/// How often a test run is tried that failed, and a judge that gave no verdict.
const TRIES: usize = 2;
/// The answer at a gate, when the test task names none.
const APPROVED: &str = "approved";
/// The most ofr takes of a changed factory, unpacked.
const MOST: u64 = 20 * 1024 * 1024;

const HISTORY: &str = "/factory/history";
const COMPARISONS: &str = "/factory/comparisons";
const COMMAND: &str = "/usr/local/bin/factory-compare";
/// Where the command and ofrd leave each other files.
const CHANNEL: &str = "/tmp/ofr-compare";

/// `factory-compare`, for a factory in the folder `$FOLDER` of its repository.
fn command(folder: &str) -> String {
    format!(
        r#"#!/bin/sh
# Compares the factory this task runs on with the one in a commit of this repository.
[ $# = 1 ] || {{ echo "usage: factory-compare COMMIT" >&2; exit 2; }}
folder={folder}
here={CHANNEL}
commit=$(git rev-parse --verify "$1^{{commit}}") || exit 1
cd "$(git rev-parse --show-toplevel)" || exit 1
rm -f $here/done $here/answer
git archive --format=tar "$commit:$folder" > $here/factory.tar || exit 1
echo "$commit" > $here/next && mv $here/next $here/request || exit 1
while [ ! -f $here/done ]; do sleep 1; done
cat $here/answer
exit "$(cat $here/done)"
"#,
        folder = shell_word(folder)
    )
}

/// Variables with which Claude Code waits for a command that takes many hours.
pub(crate) fn patience() -> [(String, String); 2] {
    const A_WEEK: &str = "604800000";
    ["BASH_DEFAULT_TIMEOUT_MS", "BASH_MAX_TIMEOUT_MS"].map(|n| (n.into(), A_WEEK.into()))
}

/// A round as it is kept.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Round {
    task: TaskId,
    factory: String,
    worker: String,
    started_at: Timestamp,
    /// The version of the factory in use, and the copy the task runs from.
    commit: Option<String>,
    tree: Option<String>,
    root: PathBuf,
    #[serde(default)]
    pull_request: Option<String>,
    #[serde(default)]
    comparison: Option<Comparison>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Comparison {
    id: String,
    commit: String,
    trees: ByVersion<String>,
    /// INPROGRESS, SUCCEEDED or FAILED.
    state: RunState,
    started_at: Timestamp,
    finished_at: Option<Timestamp>,
    error: Option<String>,
    result: Option<ComparisonResult>,
    runs: Vec<TestRun>,
}

/// One test task done once by one version.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TestRun {
    name: String,
    hidden: bool,
    changed: bool,
    suite: String,
    suite_slug: String,
    configuration: String,
    target: Target,
    #[serde(flatten)]
    test: TestTask,
    /// Its latest try.
    task: Option<TaskId>,
    tries: usize,
    /// Judges started for that try.
    judges: usize,
    outcome: Option<Outcome>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Outcome {
    passed: bool,
    cost_usd: f64,
    seconds: u64,
}

fn load(inner: &Inner, task: TaskId) -> anyhow::Result<Option<Round>> {
    let body = inner.adapters.store.round(task)?;
    Ok(body.map(serde_json::from_value).transpose()?)
}

fn save(inner: &Inner, r: &Round) -> anyhow::Result<()> {
    let comparing = r.comparison.as_ref().is_some_and(|c| !c.state.is_final());
    let store = &inner.adapters.store;
    store.put_round(r.task, &r.factory, comparing, &serde_json::to_value(r)?)
}

/// Change a round that is kept, one change at a time.
fn change(inner: &Inner, task: TaskId, with: impl FnOnce(&mut Round)) -> anyhow::Result<()> {
    let _one = inner.rounds.lock().unwrap();
    let mut round = load(inner, task)?.context("the round is gone")?;
    with(&mut round);
    save(inner, &round)
}

/// The worker a run is of, when the run may have what ofr's extension fields
/// give: not a judge's, and not a test run's, which would find its own tests.
fn worker<'a>(ctx: &'a TaskCtx, name: &str) -> Option<&'a ofr_ofs::Worker> {
    let own = ctx.judge.is_none() && ctx.trial.is_none() && ctx.sealed.is_none();
    own.then(|| ctx.factory.factory.workers.get(name)).flatten()
}

/// Whether a worker's runs have `factory-compare`.
pub(crate) fn compares(ctx: &TaskCtx, name: &str) -> bool {
    worker(ctx, name).is_some_and(|w| w.file.comparisons() == Ok(Some(Comparisons::Run)))
}

/// Give a run's sandbox what its worker's `x-past-tasks` and `x-comparisons`
/// ask for. The files are copies, so nothing a worker does to them is kept.
pub(crate) async fn provide(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    run: &ofr_types::RunView,
    sandbox: &dyn Sandbox,
    user: &AgentUser,
) -> Result<(), Stop> {
    let Some(w) = worker(ctx, &run.worker) else {
        return Ok(());
    };
    let comparisons = w.file.comparisons().unwrap_or_default();
    let done = async {
        if w.file.past_tasks() == Ok(true) {
            let (reads, task, factory) = (inner.clone(), ctx.id, ctx.factory.view.name.clone());
            let write = move |to: &Path| crate::past::write(&reads, &factory, task, to);
            put_folder(inner, sandbox, HISTORY, write).await?;
        }
        if comparisons.is_some() {
            let rounds = inner.adapters.store.rounds(Some(&ctx.factory.view.name), false)?;
            let write = move |to: &Path| {
                let rounds = rounds
                    .into_iter()
                    .filter_map(|r| serde_json::from_value::<Round>(r).ok());
                for result in rounds.filter_map(|r| r.comparison?.result) {
                    std::fs::write(
                        to.join(format!("{}.json", result.id)),
                        serde_json::to_vec_pretty(&result)?,
                    )?;
                }
                Ok(())
            };
            put_folder(inner, sandbox, COMPARISONS, write).await?;
        }
        if comparisons == Some(Comparisons::Run) {
            open(inner, ctx, &run.worker)?;
            let folder = folder_of(&ctx.factory.view).await;
            sandbox
                .write_file(COMMAND, command(&folder).as_bytes(), 0o755, None)
                .await?;
            let argv = ["mkdir", "-p", CHANNEL].map(String::from);
            sandbox.exec(&argv, &as_user(&user.name)).await?;
        }
        anyhow::Ok(())
    };
    done.await
        .map_err(|e| Stop::error(format!("could not give the worker what the factory knows: {e:#}")))
}

fn as_user(user: &str) -> ExecOptions {
    ExecOptions {
        user: Some(user.to_string()),
        ..Default::default()
    }
}

/// Write files and copy them into a sandbox, owned by root and readable to all.
async fn put_folder(
    inner: &Inner,
    sandbox: &dyn Sandbox,
    path: &str,
    write: impl FnOnce(&Path) -> anyhow::Result<()> + Send + 'static,
) -> anyhow::Result<()> {
    let place = Scratch::new(inner)?;
    let dir = place.0.clone();
    tokio::task::spawn_blocking(move || write(&dir)).await??;
    sandbox.copy_dir(&place.0, path, Some("root")).await?;
    let argv = ["chmod", "-R", "a+rX,go-w", path].map(String::from);
    let out = sandbox.exec(&argv, &as_user("root")).await?;
    anyhow::ensure!(out.exit_code == 0, "{}", out.output.trim());
    Ok(())
}

/// A folder of ofrd's that goes when this does.
struct Scratch(PathBuf);

impl Scratch {
    fn new(inner: &Inner) -> anyhow::Result<Self> {
        let place = inner.adapters.store.blob_dir().join("scratch");
        let place = place.join(uuid::Uuid::new_v4().simple().to_string());
        std::fs::create_dir_all(&place)?;
        Ok(Self(place))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Note that the task is a round, the first time.
fn open(inner: &Inner, ctx: &TaskCtx, worker: &str) -> anyhow::Result<()> {
    let _one = inner.rounds.lock().unwrap();
    if load(inner, ctx.id)?.is_some() {
        return Ok(());
    }
    let round = Round {
        task: ctx.id,
        factory: ctx.factory.view.name.clone(),
        worker: worker.to_string(),
        started_at: Timestamp::now(),
        commit: ctx.factory.view.commit.clone(),
        tree: ctx.factory.view.tree.clone(),
        root: ctx.factory.factory.root.clone(),
        pull_request: None,
        comparison: None,
    };
    save(inner, &round)
}

/// The round's worker handed its work on: note the pull request it names.
pub(crate) fn handed_on(inner: &Inner, ctx: &TaskCtx, worker: &str, outputs: &str) {
    if ctx.replaying() || !compares(ctx, worker) {
        return;
    }
    let Some(url) = pull_request(outputs) else { return };
    let noted = change(inner, ctx.id, |r| {
        r.pull_request.get_or_insert(url);
    });
    if let Err(e) = noted {
        tracing::warn!(task = %ctx.id, error = %format!("{e:#}"), "could not note a round's pull request");
    }
}

/// The first link to a pull request in a text.
fn pull_request(text: &str) -> Option<String> {
    let words = text.split(|c: char| c.is_whitespace() || "<>()[]\"'`,".contains(c));
    let mut links = words.filter_map(|w| {
        let (repository, rest) = w.split_once("/pull/")?;
        let number: String = rest.chars().take_while(char::is_ascii_digit).collect();
        let web = repository.starts_with("https://") || repository.starts_with("http://");
        (web && !number.is_empty()).then(|| format!("{repository}/pull/{number}"))
    });
    links.next()
}

/// The factory's folder in its repository, or nothing for the repository's top.
async fn folder_of(view: &FactoryView) -> String {
    match &view.github {
        Some(g) => g.place.folder.clone().unwrap_or_default(),
        None => git(Path::new(&view.path), &[], &["rev-parse", "--show-prefix"])
            .await
            .map(|p| p.trim_end_matches('/').to_string())
            .unwrap_or_default(),
    }
}

async fn git(dir: &Path, env: &[(&str, &Path)], args: &[&str]) -> anyhow::Result<String> {
    let mut command = tokio::process::Command::new("git");
    for name in ["GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"] {
        command.env_remove(name);
    }
    let out = command
        .args([
            "--no-optional-locks",
            "-c",
            "core.autocrlf=false",
            "-c",
            "core.fsmonitor=false",
        ])
        .args(args)
        .current_dir(dir)
        .envs(env.iter().copied())
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .context("could not run git")?;
    anyhow::ensure!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr).trim());
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Git's name for exactly these files, which anyone can compare with a commit.
async fn tree_of(inner: &Inner, folder: &Path) -> anyhow::Result<String> {
    let place = Scratch::new(inner)?;
    let repository = place.0.join("git");
    let nothing = Path::new("/dev/null");
    let env = [
        ("GIT_DIR", repository.as_path()),
        ("GIT_WORK_TREE", folder),
        ("GIT_CONFIG_GLOBAL", nothing),
        ("GIT_CONFIG_SYSTEM", nothing),
    ];
    git(folder, &env, &["init", "-q"]).await?;
    git(folder, &env, &["add", "--all", "--force", "."]).await?;
    git(folder, &env, &["write-tree"]).await
}

/// Unpack a changed factory an agent sent, trusting neither its paths nor its size.
fn unpack(tar: &Path, to: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(to)?;
    let file = std::fs::File::open(tar)?.take(2 * MOST);
    let mut size = 0;
    for entry in tar::Archive::new(file).entries()? {
        let mut entry = entry?;
        match entry.header().entry_type() {
            tar::EntryType::Regular | tar::EntryType::Directory => {}
            tar::EntryType::XGlobalHeader => continue,
            _ => anyhow::bail!("`{}` is a link, which a factory cannot have", entry.path()?.display()),
        }
        size += entry.size();
        anyhow::ensure!(size <= MOST, "it is larger than {} MB", MOST / 1024 / 1024);
        anyhow::ensure!(entry.unpack_in(to)?, "`{}` is outside it", entry.path()?.display());
    }
    Ok(())
}

/// Answer the `factory-compare` of a run, for as long as its session is open.
pub(crate) async fn serve(inner: Arc<Inner>, ctx: Arc<TaskCtx>, run: RunId, sandbox: Arc<dyn Sandbox>, user: String) {
    let look = format!("cat {CHANNEL}/request 2>/dev/null && rm -f {CHANNEL}/request; true");
    let look = ["sh".to_string(), "-c".into(), look];
    loop {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            _ = inner.shutdown.cancelled() => return,
        }
        // The sandbox may be stopped just now.
        let Ok(out) = sandbox.exec(&look, &as_user(&user)).await else {
            continue;
        };
        let commit = out.output.trim();
        if commit.is_empty() {
            continue;
        }
        // The test runs need the place this one has while it waits.
        let lent = Lent::new(&ctx, run);
        let (code, answer) = match compare(&inner, &ctx, &sandbox, &user, commit).await {
            Ok(result) => (0, serde_json::to_string_pretty(&result).unwrap_or_default()),
            Err(why) => (1, format!("There is no comparison. {why}")),
        };
        lent.back(&inner, &ctx.cut_off(run)).await;
        for (name, text) in [("answer", answer), ("done", code.to_string())] {
            let path = format!("{CHANNEL}/{name}");
            let part = format!("{path}.part");
            let written = sandbox
                .write_file(&part, format!("{text}\n").as_bytes(), 0o644, Some(&user))
                .await;
            let argv = ["mv".to_string(), part, path];
            if written.is_err() || sandbox.exec(&argv, &as_user(&user)).await.is_err() {
                tracing::warn!(task = %ctx.id, "could not hand a comparison to its worker");
            }
        }
    }
}

/// Start the comparison with `commit`, or join it, and wait for its end.
async fn compare(
    inner: &Arc<Inner>,
    ctx: &Arc<TaskCtx>,
    sandbox: &Arc<dyn Sandbox>,
    user: &str,
    commit: &str,
) -> Result<ComparisonResult, String> {
    let unknown = |e: anyhow::Error| format!("ofrd could not make it: {e:#}");
    if commit.len() < 40 || !commit.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err("Name one commit.".into());
    }
    let round = load(inner, ctx.id).map_err(unknown)?;
    let round = round.ok_or("This task is not a round.")?;
    let there = round.comparison.as_ref().filter(|c| c.state != RunState::Failed);
    match there {
        Some(c) if c.commit == commit => {}
        Some(c) if c.state.is_final() => {
            return Err("This round already has its comparison. A round tries one idea.".into());
        }
        Some(c) => return Err(format!("This round is still comparing commit {}.", c.commit)),
        None => {
            let scratch = Scratch::new(inner).map_err(unknown)?;
            let tar = scratch.0.join("factory.tar");
            let place = Place {
                sandbox: sandbox.clone(),
                user: user.to_string(),
                workdir: CHANNEL.into(),
            };
            copy_out(&place, &format!("{CHANNEL}/factory.tar"), &tar)
                .await
                .map_err(unknown)??;
            begin(inner, &round, commit, &tar).await?;
        }
    }
    loop {
        // Waiting for a comparison is not silence.
        ctx.touch();
        let round = load(inner, ctx.id).map_err(unknown)?;
        match round.and_then(|r| r.comparison) {
            Some(c) if c.state == RunState::Succeeded => return c.result.ok_or("Its result is gone.".into()),
            Some(c) if c.state.is_final() => return Err(c.error.unwrap_or_default()),
            _ => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
}

/// Where a comparison keeps both versions, with each set of test tasks.
fn dir(inner: &Inner, task: TaskId) -> PathBuf {
    inner.adapters.store.blob_dir().join("rounds").join(task.to_string())
}

fn version_dir(inner: &Inner, task: TaskId, changed: bool, hidden: bool) -> PathBuf {
    let version = if changed { "changed" } else { "current" };
    let tests = if hidden { "hidden" } else { "visible" };
    dir(inner, task).join(format!("{version}-{tests}"))
}

async fn begin(inner: &Arc<Inner>, round: &Round, commit: &str, tar: &Path) -> Result<(), String> {
    let place = dir(inner, round.task);
    let _ = std::fs::remove_dir_all(&place);
    let begun = prepare(inner, round, commit, tar).await;
    if begun.is_err() {
        let _ = std::fs::remove_dir_all(&place);
    }
    let comparison = begun?;
    change(inner, round.task, |r| r.comparison = Some(comparison))
        .map_err(|e| format!("ofrd could not keep it: {e:#}"))?;
    tokio::spawn(drive(inner.clone(), round.task));
    Ok(())
}

/// Put both versions in place, and list the test runs.
async fn prepare(inner: &Arc<Inner>, round: &Round, commit: &str, tar: &Path) -> Result<Comparison, String> {
    let unknown = |e: anyhow::Error| format!("ofrd could not make it: {e:#}");
    let settings = inner.adapters.store.factory_settings(&round.factory).map_err(unknown)?;
    let (Some(visible), Some(hidden)) = (settings.visible_tests, settings.hidden_tests) else {
        return Err(
            "This factory has no test tasks: its owner sets the folders with the visible and the hidden ones \
             in the factory's settings."
                .into(),
        );
    };
    let scratch = Scratch::new(inner).map_err(unknown)?;
    let sent = scratch.0.join("factory");
    unpack(tar, &sent).map_err(|e| format!("The factory of this commit could not be read: {e:#}."))?;
    let changed = tree_of(inner, &sent).await.map_err(unknown)?;
    let current = match &round.tree {
        Some(tree) => tree.clone(),
        None => tree_of(inner, &round.root).await.map_err(unknown)?,
    };
    if current == changed {
        return Err("This commit has the same factory files as the current factory.".into());
    }
    let mut versions = [vec![], vec![]];
    for (is_changed, from) in [(false, &round.root), (true, &sent)] {
        for (is_hidden, tests) in [(false, &visible), (true, &hidden)] {
            let to = version_dir(inner, round.task, is_changed, is_hidden);
            with_tests(from, Path::new(tests), &to).map_err(|e| unknown(e.into()))?;
            let factory = read(&to).map_err(|why| {
                format!(
                    "This is not a valid factory with the test tasks: {}.",
                    why.trim_end_matches('.')
                )
            })?;
            versions[usize::from(is_changed)].extend(test_runs(&factory, is_changed, is_hidden));
        }
    }
    for (is_hidden, what) in [(false, "visible"), (true, "hidden")] {
        if !versions[0].iter().any(|r| r.hidden == is_hidden) {
            return Err(format!("There is no {what} test task. Its owner has to add one."));
        }
    }
    let [current_runs, changed_runs] = versions;
    let mut runs = vec![];
    for n in 0..RUNS {
        for (a, b) in current_runs.iter().zip(&changed_runs) {
            // Both versions take turns, so that a slow hour does not count against one.
            let pair = if n % 2 == 0 { [a, b] } else { [b, a] };
            runs.extend(pair.map(Clone::clone));
        }
    }
    Ok(Comparison {
        id: uuid::Uuid::new_v4().simple().to_string()[..12].to_string(),
        commit: commit.to_string(),
        trees: ByVersion { current, changed },
        state: RunState::Inprogress,
        started_at: Timestamp::now(),
        finished_at: None,
        error: None,
        result: None,
        runs,
    })
}

/// A copy of a factory whose benchmarks are the test tasks.
fn with_tests(factory: &Path, tests: &Path, to: &Path) -> std::io::Result<()> {
    copy_factory(factory, to)?;
    match std::fs::remove_dir_all(to.join("benchmarks")) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    crate::journal::copy_dir(&tests.join("benchmarks"), &to.join("benchmarks"))
}

/// Read a factory, or say what is wrong with it.
fn read(dir: &Path) -> Result<ofr_ofs::Factory, String> {
    let report = ofr_ofs::load(dir).map_err(|e| e.to_string())?;
    let wrong = |all: &[ofr_ofs::Diagnostic]| {
        let errors = all.iter().filter(|d| d.severity == ofr_ofs::Severity::Error);
        errors.take(5).map(|d| d.to_string()).collect::<Vec<_>>().join("; ")
    };
    let said = wrong(&report.diagnostics);
    let Some(factory) = report.factory.filter(|_| said.is_empty()) else {
        return Err(said);
    };
    match wrong(&crate::triggers::check(&factory)) {
        said if said.is_empty() => Ok(factory),
        said => Err(said),
    }
}

fn test_runs(factory: &ofr_ofs::Factory, changed: bool, hidden: bool) -> Vec<TestRun> {
    let mut out = vec![];
    for suite in factory.suites.values() {
        for (slug, file) in &suite.tasks {
            for configuration in configurations(suite) {
                let name = match suite.file.configurations.is_empty() {
                    true => format!("{}/{slug}", suite.slug),
                    false => format!("{}/{slug} ({configuration})", suite.slug),
                };
                out.push(TestRun {
                    name,
                    hidden,
                    changed,
                    suite: suite.file.name.clone(),
                    suite_slug: suite.slug.clone(),
                    configuration,
                    target: target(suite),
                    test: TestTask::of(slug, file),
                    task: None,
                    tries: 0,
                    judges: 0,
                    outcome: None,
                });
            }
        }
    }
    out
}

/// Whether a folder has test tasks this factory can do.
pub(crate) fn check_tests(folder: &str, factory: &LoadedFactory) -> Result<(), String> {
    let path = Path::new(folder);
    if !path.is_absolute() || !path.join("benchmarks").is_dir() {
        return Err(format!(
            "`{folder}` has to be the full path of a folder that has a folder `benchmarks` with test tasks"
        ));
    }
    let own = Path::new(&factory.view.path);
    if factory.view.github.is_none() && path.starts_with(own) {
        return Err(format!(
            "`{folder}` is in the factory itself, where its agents could read the test tasks"
        ));
    }
    Ok(())
}

/// A version of the factory with one set of test tasks, by whether it is
/// changed and whether they are hidden.
type Versions = BTreeMap<(bool, bool), Arc<LoadedFactory>>;

fn versions(inner: &Inner, round: &Round, commit: &str) -> Result<Versions, String> {
    let mut out = Versions::new();
    for changed in [false, true] {
        for hidden in [false, true] {
            let place = version_dir(inner, round.task, changed, hidden);
            let factory = read(&place)?;
            let view = FactoryView {
                // Its secrets and settings are those of the factory in use.
                name: round.factory.clone(),
                commit: if changed {
                    Some(commit.to_string())
                } else {
                    round.commit.clone()
                },
                ..view_of(&factory, place.to_string_lossy().into_owned(), round.started_at)
            };
            out.insert((changed, hidden), Arc::new(LoadedFactory::new(view, factory)));
        }
    }
    Ok(out)
}

/// Do a comparison's test runs, and end it.
async fn drive(inner: Arc<Inner>, task: TaskId) {
    let rt = Runtime::from_inner(inner.clone());
    let Ok(Some(round)) = load(&inner, task) else { return };
    let Some(mut c) = round.comparison.clone().filter(|c| !c.state.is_final()) else {
        return;
    };
    let ended = match versions(&inner, &round, &c.commit) {
        Err(why) => Some(Err(format!("ofrd could not read its factories again: {why}"))),
        Ok(versions) => loop {
            let before = serde_json::to_value(&c.runs).ok();
            let step = step(&rt, &round, &versions, &mut c);
            if before != serde_json::to_value(&c.runs).ok()
                && let Err(e) = change(&inner, task, |r| r.comparison = Some(c.clone()))
            {
                tracing::error!(%task, error = %format!("{e:#}"), "could not keep a comparison's progress");
            }
            if step.is_some() {
                break step;
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                _ = inner.shutdown.cancelled() => break None,
            }
        },
    };
    let Some(ended) = ended else { return };
    c.finished_at = Some(Timestamp::now());
    match ended {
        Ok(()) => {
            clean_up(&inner, task, &c).await;
            c.state = RunState::Succeeded;
            c.result = Some(result(&round, &c));
        }
        Err(why) => {
            c.state = RunState::Failed;
            c.error = Some(why);
        }
    }
    let failed = c.state == RunState::Failed;
    if let Err(e) = change(&inner, task, |r| r.comparison = Some(c.clone())) {
        tracing::error!(%task, error = %format!("{e:#}"), "could not keep a comparison's end");
    }
    if failed {
        clean_up(&inner, task, &c).await;
    }
}

/// End the test runs that go on, and remove what they worked on.
async fn clean_up(inner: &Arc<Inner>, task: TaskId, c: &Comparison) {
    let rt = Runtime::from_inner(inner.clone());
    let started: Vec<TaskId> = c.runs.iter().filter_map(|r| r.task).collect();
    for id in &started {
        let _ = rt.cancel(&id.to_string());
    }
    // They run from the copies.
    while started.iter().any(|id| inner.task_ctx(*id).is_some()) {
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
            _ = inner.shutdown.cancelled() => return,
        }
    }
    for id in started {
        crate::sealed::forget(inner, id);
    }
    // A comparison that began meanwhile has the folder.
    let comparing = load(inner, task).is_ok_and(|r| r.and_then(|r| r.comparison).is_some_and(|now| now.id != c.id));
    if !comparing {
        let _ = std::fs::remove_dir_all(dir(inner, task));
    }
}

/// Look after the test runs once. Returns how the comparison ended, if it did.
fn step(rt: &Runtime, round: &Round, versions: &Versions, c: &mut Comparison) -> Option<Result<(), String>> {
    let inner = &rt.inner;
    let store = &inner.adapters.store;
    match store.task(round.task) {
        Ok(Some(t)) if !t.state.is_final() => {}
        Ok(_) => return Some(Err("The round ended before its comparison.".into())),
        Err(_) => return None,
    }
    let over = || {
        let limit = inner.round_limit(&round.factory, round.task).ok().flatten()?;
        let over = crate::limits::left(&limit) < 0.01;
        over.then(|| {
            format!(
                "The test runs reached the limit of ${:.2} for one round.",
                limit.limit_usd
            )
        })
    };
    let mut at_work = 0;
    for run in c.runs.iter_mut().filter(|r| r.outcome.is_none()) {
        let Some(id) = run.task else { continue };
        let Ok(Some(view)) = store.task(id) else { continue };
        let answer = run.test.answer.as_deref().unwrap_or(APPROVED);
        let again = match view.state {
            RunState::Succeeded => match judged(rt, versions, run, &view) {
                Judged::Yes(passed) => {
                    run.outcome = Some(outcome(&view, passed));
                    crate::sealed::forget(inner, id);
                    None
                }
                Judged::NotYet => {
                    at_work += 1;
                    None
                }
                Judged::Never(why) => return Some(Err(over().unwrap_or(why))),
            },
            RunState::Blocked if !answer_gates(rt, &view, answer) => {
                // It asks a person what no test task has an answer to.
                run.outcome = Some(outcome(&view, false));
                let _ = rt.cancel(&id.to_string());
                None
            }
            RunState::Cancelled => return Some(Err("A test run was cancelled.".into())),
            RunState::Failed | RunState::Error => Some(why_it_failed(&view)),
            _ => {
                at_work += 1;
                None
            }
        };
        if let Some(why) = again {
            if let Some(over) = over() {
                return Some(Err(over));
            }
            // ofrd stopping is no fault of the run's.
            if why == INTERRUPTED {
                run.tries -= 1;
            } else if run.tries >= TRIES {
                // A result without this run would compare unlike things.
                return Some(Err(format!("A test run failed twice: {why}")));
            }
            run.task = None;
        }
    }
    for i in 0..c.runs.len() {
        let run = &c.runs[i];
        if at_work >= PARALLEL {
            break;
        }
        if run.task.is_some() {
            continue;
        }
        if let Some(over) = over() {
            return Some(Err(over));
        }
        match start(rt, round, versions, run) {
            Ok(id) => {
                let run = &mut c.runs[i];
                run.task = Some(id);
                run.tries += 1;
                run.judges = 0;
                at_work += 1;
            }
            Err(e) => return Some(Err(format!("A test run could not start: {e}"))),
        }
    }
    c.runs.iter().all(|r| r.outcome.is_some()).then_some(Ok(()))
}

fn start(rt: &Runtime, round: &Round, versions: &Versions, run: &TestRun) -> Result<TaskId, RuntimeError> {
    let current = Seal::of(&versions[&(false, run.hidden)].factory, &rt.inner.adapters.forges);
    let loaded = &versions[&(run.changed, run.hidden)];
    let sealed = match run.changed {
        true => current.for_change(&loaded.factory),
        false => current,
    };
    let assignment = Assignment {
        r: TrialRef {
            benchmark_run: None,
            round: Some(round.task),
            suite: run.suite.clone(),
            configuration: run.configuration.clone(),
            task: run.test.task_slug.clone(),
        },
        suite_slug: &run.suite_slug,
        target: &run.target,
        sealed: Some(sealed),
        test: &run.test,
    };
    start_trial(rt, loaded, assignment)
}

fn why_it_failed(task: &TaskView) -> String {
    let failed = task
        .runs
        .iter()
        .filter(|r| r.scorer.is_none())
        .filter_map(|r| r.reason.clone());
    // The run that failed first tells more than the ones it took down.
    let reasons: Vec<String> = failed.collect();
    let interrupted = reasons.iter().find(|r| *r == INTERRUPTED);
    let last = reasons.last();
    interrupted
        .or(last)
        .cloned()
        .unwrap_or_else(|| "it gave no reason".into())
}

enum Judged {
    Yes(bool),
    NotYet,
    Never(String),
}

/// The verdict on a test run that ended, from the judge of the factory in use.
fn judged(rt: &Runtime, versions: &Versions, run: &mut TestRun, task: &TaskView) -> Judged {
    let inner = &rt.inner;
    let filter = ScoreFilter {
        task: Some(task.id),
        limit: 1000,
        ..ScoreFilter::default()
    };
    let Ok(scores) = inner.adapters.store.scores(&filter) else {
        return Judged::NotYet;
    };
    let score = scores.into_iter().find(|s| s.scorer == ofr_ofs::CORRECTNESS);
    let error = match score {
        Some(s) if s.status == ScoreStatus::Pending => return Judged::NotYet,
        Some(s) if s.status == ScoreStatus::Done => return Judged::Yes(s.passed == Some(true)),
        Some(s) => s.error,
        None => None,
    };
    if run.judges >= TRIES {
        let why = error.unwrap_or_else(|| "it said nothing".into());
        return Judged::Never(format!("The judge of a test run failed twice: {why}"));
    }
    run.judges += 1;
    let judge = &versions[&(false, run.hidden)];
    judge_trial(inner, judge, &run.suite_slug, &run.target, &run.test, task);
    Judged::NotYet
}

fn outcome(task: &TaskView, passed: bool) -> Outcome {
    // What a judge costs says nothing about the factory.
    let own = task.runs.iter().filter(|r| r.scorer.is_none());
    let end = task.finished_at.unwrap_or_else(Timestamp::now);
    Outcome {
        passed,
        cost_usd: own.filter_map(|r| r.cost_usd).sum(),
        seconds: end.duration_since(task.created_at).as_secs().max(0) as u64,
    }
}

fn result(round: &Round, c: &Comparison) -> ComparisonResult {
    let of = |changed: bool, hidden: Option<bool>, name: Option<&str>| -> Vec<Outcome> {
        let runs = c.runs.iter().filter(|r| r.changed == changed);
        let runs = runs.filter(|r| hidden.is_none_or(|h| r.hidden == h) && name.is_none_or(|n| r.name == n));
        runs.filter_map(|r| r.outcome).collect()
    };
    let passes = |all: &[Outcome]| all.iter().filter(|o| o.passed).count();
    let cost = |all: &[Outcome]| all.iter().map(|o| o.cost_usd).sum::<f64>();
    let round_to = |value: f64, places: i32| {
        let by = 10f64.powi(places);
        (value * by).round() / by
    };
    let version = |changed: bool| {
        let all = of(changed, None, None);
        let passed = passes(&all);
        VersionResult {
            commit: if changed {
                Some(c.commit.clone())
            } else {
                round.commit.clone()
            },
            tree: if changed {
                c.trees.changed.clone()
            } else {
                c.trees.current.clone()
            },
            visible_passes: passes(&of(changed, Some(false), None)),
            cost_usd: round_to(cost(&all), 4),
            cost_per_success_usd: (passed > 0).then(|| round_to(cost(&all) / passed as f64, 4)),
        }
    };
    let tally = |changed: bool, name: &str| {
        let all = of(changed, Some(false), Some(name));
        let n = all.len().max(1);
        TaskTally {
            passes: passes(&all),
            runs: all.len(),
            average_cost_usd: round_to(cost(&all) / n as f64, 4),
            average_seconds: all.iter().map(|o| o.seconds).sum::<u64>() / n as u64,
        }
    };
    let total = |changed: bool| {
        let all = of(changed, Some(true), None);
        Passes {
            passes: passes(&all),
            runs: all.len(),
        }
    };
    let per_success = |changed: bool| {
        let all = of(changed, None, None);
        let passed = passes(&all);
        (passed > 0)
            .then(|| cost(&all) / passed as f64)
            .filter(|usd| *usd > 0.0)
    };
    let hidden: std::collections::BTreeSet<&str> =
        c.runs.iter().filter(|r| r.hidden).map(|r| r.name.as_str()).collect();
    ComparisonResult {
        id: c.id.clone(),
        finished_at: c.finished_at.unwrap_or_else(Timestamp::now),
        runs_per_task: RUNS,
        current: version(false),
        changed: version(true),
        visible: c
            .runs
            .iter()
            .filter(|r| !r.hidden)
            .map(|r| {
                let by = ByVersion {
                    current: tally(false, &r.name),
                    changed: tally(true, &r.name),
                };
                (r.name.clone(), by)
            })
            .collect(),
        hidden: HiddenResults {
            tasks: hidden.len(),
            totals: ByVersion {
                current: total(false),
                changed: total(true),
            },
        },
        cost_per_success_change_percent: per_success(false)
            .zip(per_success(true))
            .map(|(before, after)| round_to((after / before - 1.0) * 100.0, 1)),
    }
}

impl Runtime {
    /// A factory's improvement rounds, newest first.
    pub fn rounds(&self, factory: &str) -> Result<Vec<RoundView>, RuntimeError> {
        self.factory(factory)?;
        let kept = self.inner.adapters.store.rounds(Some(factory), false)?;
        let rounds = kept.into_iter().filter_map(|r| serde_json::from_value::<Round>(r).ok());
        rounds.map(|r| self.round_view(r)).collect()
    }

    /// The round a task is, by the task's id or a unique prefix of it.
    pub fn round(&self, id: &str) -> Result<RoundView, RuntimeError> {
        let task = self.resolve_task(id)?;
        match load(&self.inner, task)? {
            Some(round) => self.round_view(round),
            None => Err(RuntimeError::NotFound(format!(
                "task {} is not an improvement round",
                task.short()
            ))),
        }
    }

    fn round_view(&self, r: Round) -> Result<RoundView, RuntimeError> {
        let task = self.task(&r.task.to_string())?;
        let result = task
            .runs
            .iter()
            .find(|x| x.parent.is_none())
            .and_then(|x| x.result.clone());
        let by_worker = task.runs.iter().filter(|x| x.worker == r.worker);
        let named = by_worker.filter_map(|x| pull_request(x.result.as_deref()?)).next();
        Ok(RoundView {
            task: r.task,
            factory: r.factory,
            state: task.state,
            started_at: r.started_at,
            finished_at: task.finished_at,
            commit: r.commit,
            spent_usd: self.inner.adapters.store.spent_on_round(r.task)?,
            comparison: r.comparison.map(|c| ComparisonView {
                id: c.id,
                commit: c.commit,
                state: c.state,
                started_at: c.started_at,
                finished_at: c.finished_at,
                error: c.error,
                result: c.result,
                runs: c
                    .runs
                    .into_iter()
                    .map(|run| TestRunView {
                        name: run.name,
                        hidden: run.hidden,
                        changed: run.changed,
                        task: run.task,
                        passed: run.outcome.map(|o| o.passed),
                    })
                    .collect(),
            }),
            pull_request: r.pull_request.or(named),
            result,
        })
    }

    /// Go on with the comparisons an earlier ofrd left, and remove what is left
    /// of those that ended.
    pub(crate) fn resume_rounds(&self) {
        let Ok(kept) = self.inner.adapters.store.rounds(None, true) else {
            return;
        };
        let going: Vec<TaskId> = kept
            .into_iter()
            .filter_map(|r| serde_json::from_value::<Round>(r).ok())
            .map(|r| r.task)
            .collect();
        for folder in std::fs::read_dir(self.inner.adapters.store.blob_dir().join("rounds"))
            .into_iter()
            .flatten()
            .flatten()
        {
            let name = folder.file_name();
            if !going.iter().any(|t| name.to_str() == Some(t.to_string().as_str())) {
                let _ = std::fs::remove_dir_all(folder.path());
            }
        }
        for task in going {
            tokio::spawn(drive(self.inner.clone(), task));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pull_request_is_found_in_what_a_worker_says() {
        for (text, found) in [
            (
                "round: pull request https://github.com/a/b/pull/12",
                Some("https://github.com/a/b/pull/12"),
            ),
            (
                "See [it](https://github.com/a/b/pull/3/files).",
                Some("https://github.com/a/b/pull/3"),
            ),
            ("round: ended, no pattern in /pull/ requests", None),
            ("ssh://github.com/a/b/pull/3", None),
        ] {
            assert_eq!(pull_request(text).as_deref(), found, "{text}");
        }
    }

    #[test]
    fn a_changed_factory_stays_in_its_folder() {
        let dir = tempfile::tempdir().unwrap();
        let archive = |path: &str, kind: tar::EntryType| {
            let mut header = tar::Header::new_gnu();
            header.as_old_mut().name[..path.len()].copy_from_slice(path.as_bytes());
            header.set_entry_type(kind);
            header.set_size(0);
            header.set_mode(0o644);
            if kind == tar::EntryType::Symlink {
                header.set_link_name("/etc").unwrap();
            }
            header.set_cksum();
            let mut builder = tar::Builder::new(vec![]);
            builder.append(&header, std::io::empty()).unwrap();
            let file = dir.path().join("a.tar");
            std::fs::write(&file, builder.into_inner().unwrap()).unwrap();
            unpack(&file, &dir.path().join("in"))
        };
        assert!(archive("workers/a.md", tar::EntryType::Regular).is_ok());
        assert!(dir.path().join("in/workers/a.md").exists());
        assert!(archive("../out.md", tar::EntryType::Regular).is_err());
        assert!(!dir.path().join("out.md").exists());
        assert!(archive("workers/link", tar::EntryType::Symlink).is_err());
    }
}
