//! `ofr`: the command line for Open Factory Spec factories.
//!
//! `init`, `validate` and `config` work offline on a factory tree. Exit codes:
//! 0 valid, 1 the factory has errors, 2 ofr could not validate it (no such
//! directory, no factory.yaml, an unsupported schemaVersion, an unreadable
//! file, or bad usage).
//!
//! `run`, `attach`, `cancel` and `factory` are clients of ofrd. `run` and
//! `attach` exit 0 when the task succeeds, 1 when it does not, 2 when ofr could
//! not ask ofrd.

/// `out!` for ofr's output: ends ofr quietly once stdout is closed.
macro_rules! out {
    ($($arg:tt)*) => {
        $crate::write_stdout(format_args!($($arg)*))
    };
}

/// `outln!` for ofr's output: ends ofr quietly once stdout is closed.
macro_rules! outln {
    () => {
        $crate::write_stdout(format_args!("\n"))
    };
    ($($arg:tt)*) => {
        $crate::write_stdout(format_args!("{}\n", format_args!($($arg)*)))
    };
}

mod benchmark;
mod daemon;
mod yaml_out;

use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use ofr_ofs::{Diagnostic, Report};
use serde_json::{Value, json};

#[derive(Parser)]
#[command(
    name = "ofr",
    version,
    about = "Open Factory Runtime: write, check and run Open Factory Spec factories",
    after_help = "Exit codes: 0 valid or succeeded, 1 the factory has errors or the task did not succeed, \
                  2 could not validate or could not reach ofrd."
)]
struct Cli {
    /// Print machine-readable JSON instead of text.
    #[arg(long, global = true)]
    json: bool,
    /// ofrd's control socket. Default: $OFR_SOCKET, else $XDG_RUNTIME_DIR/ofr/ofrd.sock.
    #[arg(long, global = true, conflicts_with = "host")]
    socket: Option<PathBuf>,
    /// Where ofrd is, like DOCKER_HOST: unix:///path, tcp://host:port or
    /// https://host:port. Default: $OFR_HOST, else the control socket. A TCP
    /// host needs the token in $OFR_TOKEN.
    #[arg(long, global = true, value_name = "URL")]
    host: Option<ofr_client::Host>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Write a starter factory: a foreman, triage, implement and review workers,
    /// and a small blueprint.
    Init {
        /// Directory to create the factory in.
        #[arg(default_value = ".")]
        dir: PathBuf,
        /// Factory name. Defaults to the directory's name.
        #[arg(long)]
        name: Option<String>,
    },
    /// Check a factory against the spec's schemas and cross-file rules.
    Validate {
        /// The factory root, the directory containing factory.yaml.
        #[arg(default_value = ".")]
        dir: PathBuf,
    },
    /// Print the resolved factory: every worker's, stage's, worker-targeted
    /// automation's, scorer's and benchmark configuration's run spec, with
    /// where each value came from.
    Config {
        /// The factory root, the directory containing factory.yaml.
        #[arg(default_value = ".")]
        dir: PathBuf,
        /// Only these workers, stages, automations, scorers or benchmark suites.
        names: Vec<String>,
    },
    /// Start a task: a manual trigger with a target and a prompt. Streams the
    /// task's activity until it ends; Ctrl-C detaches and ofrd keeps going.
    Run {
        /// What to do.
        prompt: String,
        /// The worker to run. Default: the foreman.
        #[arg(long, conflicts_with = "stage")]
        worker: Option<String>,
        /// The blueprint stage to start at.
        #[arg(long)]
        stage: Option<String>,
        /// The factory directory. Default: the current directory.
        #[arg(short = 'f', long = "file", value_name = "DIR", conflicts_with = "factory")]
        dir: Option<PathBuf>,
        /// A factory ofrd already hosts, by name.
        #[arg(long)]
        factory: Option<String>,
        /// Print the task id and return at once.
        #[arg(short, long)]
        detach: bool,
        /// Also prepare this repository for every run of the task (§5.1): a
        /// declared one, such as a deferred one, or any repository on one of the
        /// factory's codeForges. OWNER/NAME or FORGE:OWNER/NAME.
        #[arg(long = "repo", value_name = "REPO")]
        repos: Vec<ofr_types::RepoRequest>,
        /// A name and value of your own to keep with the task and find it by.
        #[arg(long = "label", value_name = "NAME=VALUE", value_parser = label)]
        labels: Vec<(String, String)>,
        /// What the task may spend before it asks you. Default: the
        /// factory's limit for a task.
        #[arg(long, value_name = "USD")]
        limit: Option<f64>,
    },
    /// Do one task with a factory without adding it, such as a draft. The task
    /// is sealed: it works on private copies, and nothing it does reaches a
    /// code forge. Streams the task's activity, as `ofr run` does.
    Try {
        /// The factory directory.
        dir: PathBuf,
        /// What to do.
        prompt: String,
        /// The repository to work on, as a private copy. OWNER/NAME or FORGE:OWNER/NAME.
        #[arg(long, value_name = "REPO")]
        repo: Option<ofr_types::RepoRequest>,
        /// A secret of the factory's that this try may have, beside the
        /// harness's login. It is used for real.
        #[arg(long = "secret", value_name = "NAME")]
        secrets: Vec<String>,
        /// What the try may spend before it asks you. Default: $10.
        #[arg(long, value_name = "USD")]
        limit: Option<f64>,
        /// Print the task id and return at once.
        #[arg(short, long)]
        detach: bool,
    },
    /// List tasks, newest first: unfinished ones (queued, in progress or
    /// blocked) unless --all.
    Ps {
        /// Every task, finished ones too.
        #[arg(short, long)]
        all: bool,
        /// Only this factory's tasks, by name.
        #[arg(long)]
        factory: Option<String>,
        /// Only tasks with this label, whatever its value or with this one.
        #[arg(long = "label", value_name = "NAME[=VALUE]")]
        labels: Vec<String>,
        /// Only tasks that work on this repository. OWNER/NAME or FORGE:OWNER/NAME.
        #[arg(long, value_name = "REPO")]
        repo: Option<ofr_types::RepoRequest>,
        /// The tries (`ofr try`) in place of tasks.
        #[arg(long)]
        tries: bool,
        /// How many to show.
        #[arg(short = 'n', long, default_value_t = 50)]
        limit: usize,
        /// Add the disk each task's sandboxes hold, and whether they are
        /// awake or asleep, like `docker ps --size`. Slower: Docker measures
        /// every sandbox.
        #[arg(short, long)]
        size: bool,
    },
    /// Follow a task's activity, from the start, until it ends.
    Attach {
        /// The task id, or a unique prefix of it.
        task: String,
    },
    /// Answer a task's open gate, or the question a run asked when no edge held.
    Answer {
        /// The task id, or a unique prefix of it.
        task: String,
        /// The answer, in the words the gate expects.
        answer: String,
        /// The stage asking; needed only when several questions are open.
        #[arg(long)]
        stage: Option<String>,
        /// The gate; needed only when several gates are open.
        #[arg(long)]
        gate: Option<String>,
        /// Who is answering, as recorded with the answer. Default: your user name.
        #[arg(long, value_name = "NAME")]
        by: Option<String>,
    },
    /// Send your next message to the foreman of a conversation. While the
    /// foreman works, it waits for the foreman's turn to end.
    Say {
        /// The task id, or a unique prefix of it.
        task: String,
        /// The message.
        text: String,
        /// Who is writing, as recorded with the message. Default: your user name.
        #[arg(long, value_name = "NAME")]
        by: Option<String>,
    },
    /// End a conversation with the foreman. The task ends SUCCEEDED.
    End {
        /// The task id, or a unique prefix of it.
        task: String,
        /// Who ends it, as recorded. Default: your user name.
        #[arg(long, value_name = "NAME")]
        by: Option<String>,
    },
    /// List what a task handed over: files and links.
    Deliverables {
        /// The task id, or a unique prefix of it.
        task: String,
        /// Save the newest version of each file in this directory. A file that is there already is
        /// not replaced.
        #[arg(short, long, value_name = "DIR")]
        output: Option<PathBuf>,
    },
    /// Judge a task with the factory's scorers now, whatever their sampling
    /// rates (§5.7). A new score of a unit replaces the earlier one.
    Score {
        /// The task id, or a unique prefix of it.
        task: String,
        /// Only this run of the task, by id or a unique prefix.
        #[arg(long)]
        run: Option<String>,
        /// Only this scorer, by its name.
        #[arg(long)]
        scorer: Option<String>,
    },
    /// Scores, newest first: a task's with --task, else a factory's.
    Scores {
        /// Only this task's scores, by id or a unique prefix.
        #[arg(long, conflicts_with_all = ["dir", "factory"])]
        task: Option<String>,
        #[command(flatten)]
        which: Which,
        /// Only this scorer's, by its name.
        #[arg(long)]
        scorer: Option<String>,
        /// Only results below the scorer's passing score.
        #[arg(long)]
        failing: bool,
        /// How many to show.
        #[arg(short = 'n', long, default_value_t = 50)]
        limit: usize,
    },
    /// Benchmarks (§5.8): run a suite's tasks under each of its
    /// configurations, judge each trial, and compare the configurations.
    #[command(subcommand)]
    Benchmark(BenchmarkCommand),
    /// Stop a task and every run in it.
    Cancel {
        /// The task id, or a unique prefix of it.
        task: String,
    },
    /// Manage the factories ofrd hosts.
    #[command(subcommand)]
    Factory(FactoryCommand),
    /// Secrets: which a factory's runs need and where each comes from, and
    /// setting their values. Values are never shown.
    #[command(subcommand)]
    Secret(SecretCommand),
    /// A factory's automations (§5.4): list them, or fire one now.
    #[command(subcommand)]
    Automation(AutomationCommand),
    /// What AWS and GCP need to trust a factory's runs (`cloudProviders`):
    /// ofrd's issuer URL, each worker's token subject, a ready-to-paste AWS
    /// trust policy and the gcloud command for GCP.
    Identity {
        #[command(flatten)]
        which: Which,
        /// Print only the issuer's public keys (a JWK set), to upload to GCP.
        #[arg(long)]
        jwks: bool,
    },
    /// The task lists of projects: what is to do, in order. ofr starts the
    /// next one by itself.
    List {
        #[command(subcommand)]
        what: Option<ListCommand>,
    },
    /// Starts that schedules missed while ofrd was not running. Each waits
    /// until you run or skip it. Without a subcommand, lists them.
    Missed {
        #[command(subcommand)]
        what: Option<MissedCommand>,
    },
    /// Recent webhook deliveries to a factory, newest first: what arrived,
    /// whether it was refused or a duplicate, and which tasks it started.
    Deliveries {
        #[command(flatten)]
        which: Which,
        /// How many to show.
        #[arg(short = 'n', long, default_value_t = 20)]
        limit: usize,
    },
}

/// Which factory: the directory, or a name ofrd already hosts.
#[derive(clap::Args, Clone)]
struct Which {
    /// The factory directory. Default: the current directory.
    #[arg(short = 'f', long = "file", value_name = "DIR", conflicts_with = "factory")]
    dir: Option<PathBuf>,
    /// A factory ofrd already hosts, by name.
    #[arg(long)]
    factory: Option<String>,
}

#[derive(Subcommand)]
enum BenchmarkCommand {
    /// Start a benchmark run: one trial per task and configuration, then
    /// follow it and print the comparison. Ctrl-C detaches; the run goes on.
    Run {
        /// The suite, `benchmarks/<suite>/`, by directory or `name`. Write
        /// FACTORY/SUITE for a factory ofrd already hosts.
        suite: String,
        #[command(flatten)]
        which: Which,
        /// Only this configuration, by name. Repeat for more. Default: all.
        #[arg(long = "config", value_name = "NAME")]
        configurations: Vec<String>,
        /// Only this task, `tasks/<slug>.md`. Repeat for more. Default: all.
        #[arg(long = "task", value_name = "SLUG")]
        tasks: Vec<String>,
        /// How many trials run at once.
        #[arg(long, value_name = "N")]
        parallel: Option<usize>,
        /// Run the trials on private copies of their repositories, with a
        /// stand-in for `gh` and without the factory's secrets.
        #[arg(long)]
        sealed: bool,
        /// Print the run id and return at once.
        #[arg(short, long)]
        detach: bool,
    },
    /// A benchmark run's comparison: one row per configuration.
    Show {
        /// The run id, or a unique prefix of it.
        run: String,
        /// Also list every trial.
        #[arg(long)]
        trials: bool,
    },
    /// Benchmark runs, newest first.
    Ls {
        /// Only this factory's runs, by name.
        factory: Option<String>,
        /// How many to show.
        #[arg(short = 'n', long, default_value_t = 20)]
        limit: usize,
    },
    /// Stop a benchmark run: no more trials start, and running ones are cancelled.
    Cancel {
        /// The run id, or a unique prefix of it.
        run: String,
    },
}

#[derive(Subcommand)]
enum AutomationCommand {
    /// List the automations, their triggers, each schedule's next fire and
    /// each webhook's URL.
    Ls {
        #[command(flatten)]
        which: Which,
    },
    /// Start an automation's task now, as if its trigger had fired, and follow it.
    Fire {
        /// The automation, `automations/<name>/automation.md`.
        name: String,
        #[command(flatten)]
        which: Which,
        /// A JSON file to hand the task as the event's payload.
        #[arg(long, value_name = "FILE")]
        payload: Option<PathBuf>,
        /// Who is firing it, as recorded with the task. Default: your user name.
        #[arg(long, value_name = "NAME")]
        by: Option<String>,
        /// Print the task id and return at once.
        #[arg(short, long)]
        detach: bool,
    },
    /// Pause an automation: its triggers start nothing until you resume it.
    /// No file changes.
    Pause {
        /// The automation, `automations/<name>/automation.md`.
        name: String,
        #[command(flatten)]
        which: Which,
    },
    /// Let a paused automation's triggers start tasks again.
    Resume {
        /// The automation, `automations/<name>/automation.md`.
        name: String,
        #[command(flatten)]
        which: Which,
    },
}

#[derive(Subcommand)]
enum ListCommand {
    /// Show a project's list.
    Show {
        /// OWNER/NAME or FORGE:OWNER/NAME.
        repo: String,
    },
    /// Add a task, which starts when its turn comes.
    Add {
        repo: String,
        /// What to do, in one line.
        title: String,
        /// The factory that does it.
        #[arg(long)]
        factory: String,
        /// What has to be true when it is done, and how to check it.
        #[arg(long, default_value = "")]
        text: String,
        /// A task that has to be over first. Repeat for more.
        #[arg(long, value_name = "NUMBER")]
        after: Vec<u32>,
        /// Who adds it, as recorded. Default: your user name.
        #[arg(long, value_name = "NAME")]
        by: Option<String>,
    },
    /// Start a suggested, stuck or dropped task when its turn comes.
    Start { repo: String, number: u32 },
    /// Mark a task as done.
    Done { repo: String, number: u32 },
    /// Do not do a task. Others stop waiting for it.
    Drop { repo: String, number: u32 },
    /// Move a task in front of another, or to the end.
    Move {
        repo: String,
        number: u32,
        #[arg(long, value_name = "NUMBER")]
        before: Option<u32>,
    },
    /// Start nothing more by itself.
    Pause { repo: String },
    /// Go on.
    Resume { repo: String },
    /// What the tasks of a plan may spend together, in US dollars, or `none`.
    Limit {
        repo: String,
        /// The plan's id, from `ofr list show`.
        plan: ofr_types::PlanId,
        usd: String,
    },
}

#[derive(Subcommand)]
enum MissedCommand {
    /// Start the automation's task now, once, and follow it.
    Run {
        /// The missed start's id, from `ofr missed`.
        id: String,
        /// Who runs it, as recorded with the task. Default: your user name.
        #[arg(long, value_name = "NAME")]
        by: Option<String>,
        /// Print the task id and return at once.
        #[arg(short, long)]
        detach: bool,
    },
    /// Forget it.
    Skip {
        /// The missed start's id, from `ofr missed`.
        id: String,
    },
}

#[derive(Subcommand)]
enum SecretCommand {
    /// List the secrets the factory's runs need: those factory.yaml declares,
    /// the harness login and the clone token, and whether each is set.
    Ls {
        #[command(flatten)]
        which: Which,
        /// As a task on this repository reads them. OWNER/NAME or FORGE:OWNER/NAME.
        #[arg(long, value_name = "REPO")]
        project: Option<String>,
    },
    /// Set a secret's value for a project, a factory or, without either,
    /// everyone. Asks for the value, or reads it from standard input. Runs
    /// that start from now on read it.
    Set {
        name: String,
        #[command(flatten)]
        whom: Whom,
    },
    /// Remove a value set with `ofr secret set` or in the app.
    Rm {
        name: String,
        #[command(flatten)]
        whom: Whom,
    },
}

/// Whom a secret's value is for. Default: everyone.
#[derive(clap::Args, Clone)]
struct Whom {
    /// Only tasks on this repository. OWNER/NAME or FORGE:OWNER/NAME.
    #[arg(long, value_name = "REPO", conflicts_with = "factory")]
    project: Option<String>,
    /// Only this factory's tasks, by name.
    #[arg(long)]
    factory: Option<String>,
}

impl From<Whom> for ofr_types::SecretScope {
    fn from(w: Whom) -> Self {
        Self {
            project: w.project,
            factory: w.factory,
        }
    }
}

#[derive(Subcommand)]
enum FactoryCommand {
    /// Add a factory from a directory, or reload it if it is already added.
    Add {
        #[arg(default_value = ".")]
        dir: PathBuf,
        /// Add it from GitHub instead: a folder of a repository's branch.
        #[arg(long, value_name = "OWNER/NAME/FOLDER@BRANCH", conflicts_with = "dir")]
        github: Option<ofr_types::GitHubFolder>,
    },
    /// Use the newest version of a factory from GitHub now, or switch its
    /// automatic updates on or off.
    Update {
        name: String,
        /// Whether ofrd takes new versions by itself.
        #[arg(long, value_name = "on|off", value_parser = on_off)]
        auto: Option<bool>,
    },
    /// List the factories ofrd hosts.
    Ls,
    /// Write the starter factory into an empty or missing directory on
    /// ofrd's machine, and add it (`ofr init` and `ofr factory add` in one).
    New {
        dir: PathBuf,
        /// Factory name. Defaults to the directory's name.
        #[arg(long)]
        name: Option<String>,
    },
    /// Stop hosting a factory. Its files stay where they are. Refused while
    /// any of its tasks is open.
    Rm { name: String },
    /// Show or change what a factory may spend before it asks you.
    Limits {
        name: String,
        /// The limit in dollars of each new task, or `none`.
        #[arg(long, value_name = "USD", value_parser = limit)]
        task: Option<Limit>,
        /// The limit in dollars of all its tasks in a calendar month, or `none`.
        #[arg(long, value_name = "USD", value_parser = limit)]
        month: Option<Limit>,
        /// The limit in dollars of the test runs of one improvement round, or `none`.
        #[arg(long, value_name = "USD", value_parser = limit)]
        round: Option<Limit>,
    },
    /// Show or set the folders with the test tasks for improvement rounds.
    Tests {
        name: String,
        /// The folder with the tasks an improvement round's worker sees by name, or `none`.
        #[arg(long, value_name = "DIR")]
        visible: Option<PathBuf>,
        /// The folder with the tasks it sees only as totals, or `none`.
        #[arg(long, value_name = "DIR")]
        hidden: Option<PathBuf>,
    },
    /// List a factory's improvement rounds.
    Rounds { name: String },
}

fn on_off(s: &str) -> Result<bool, String> {
    match s {
        "on" => Ok(true),
        "off" => Ok(false),
        _ => Err("write `on` or `off`".into()),
    }
}

/// A spending limit in dollars, or none.
#[derive(Clone, Copy)]
struct Limit(Option<f64>);

fn limit(s: &str) -> Result<Limit, String> {
    match s {
        "none" => Ok(Limit(None)),
        s => match s.trim_start_matches('$').parse() {
            Ok(usd) => Ok(Limit(Some(usd))),
            Err(_) => Err(format!("`{s}` is not an amount in dollars, nor `none`")),
        },
    }
}

/// `NAME=VALUE`, for `--label`.
fn label(s: &str) -> Result<(String, String), String> {
    match s.split_once('=') {
        Some((k, v)) if !k.is_empty() => Ok((k.into(), v.into())),
        _ => Err(format!("`{s}` is not a label: write NAME=VALUE")),
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let code = match &cli.command {
        Command::Init { dir, name } => init(dir, name.as_deref(), cli.json),
        Command::Validate { dir } => validate(dir, cli.json),
        Command::Config { dir, names } => config(dir, names, cli.json),
        other => {
            let host = match (&cli.host, &cli.socket, std::env::var("OFR_HOST")) {
                (Some(h), _, _) => h.clone(),
                (None, Some(s), _) => ofr_client::Host::Unix(s.clone()),
                (None, None, Ok(h)) if !h.is_empty() => match h.parse() {
                    Ok(h) => h,
                    Err(e) => {
                        eprintln!("error: OFR_HOST: {e}");
                        return ExitCode::from(2);
                    }
                },
                _ => ofr_client::Host::Unix(ofr_types::default_socket_path()),
            };
            let ctx = daemon::Ctx {
                host,
                token: std::env::var("OFR_TOKEN").ok().filter(|t| !t.is_empty()),
                json: cli.json,
            };
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio runtime");
            rt.block_on(async {
                match other {
                    Command::Run {
                        prompt,
                        worker,
                        stage,
                        dir,
                        factory,
                        detach,
                        repos,
                        labels,
                        limit,
                    } => {
                        let args = daemon::RunArgs {
                            prompt: prompt.clone(),
                            worker: worker.clone(),
                            stage: stage.clone(),
                            dir: dir.clone(),
                            factory: factory.clone(),
                            detach: *detach,
                            repos: repos.clone(),
                            labels: labels.clone(),
                            limit: *limit,
                        };
                        daemon::run(&ctx, args).await
                    }
                    Command::Try {
                        dir,
                        prompt,
                        repo,
                        secrets,
                        limit,
                        detach,
                    } => {
                        let dir = std::path::absolute(dir).unwrap_or_else(|_| dir.clone());
                        let request = ofr_types::TryFactory {
                            path: dir.to_string_lossy().into_owned(),
                            prompt: prompt.clone(),
                            repo: repo.clone(),
                            secrets: secrets.clone(),
                            limit_usd: *limit,
                        };
                        daemon::try_factory(&ctx, &request, *detach).await
                    }
                    Command::Ps {
                        all,
                        factory,
                        labels,
                        repo,
                        tries,
                        limit,
                        size,
                    } => {
                        let query = ofr_client::TaskQuery {
                            factory: factory.clone(),
                            labels: labels.clone(),
                            repo: repo.clone(),
                            limit: Some(*limit),
                            tries: *tries,
                            ..Default::default()
                        };
                        daemon::ps(&ctx, query, *all, *size).await
                    }
                    Command::Attach { task } => daemon::attach(&ctx, task).await,
                    Command::Cancel { task } => daemon::cancel(&ctx, task).await,
                    Command::Deliverables { task, output } => daemon::deliverables(&ctx, task, output.as_deref()).await,
                    Command::Score { task, run, scorer } => {
                        daemon::score(&ctx, task, run.as_deref(), scorer.as_deref()).await
                    }
                    Command::Scores {
                        task,
                        which,
                        scorer,
                        failing,
                        limit,
                    } => {
                        daemon::scores(
                            &ctx,
                            task.as_deref(),
                            which.factory.as_deref(),
                            which.dir.as_deref(),
                            scorer.as_deref(),
                            *failing,
                            *limit,
                        )
                        .await
                    }
                    Command::Say { task, text, by } => daemon::say(&ctx, task, text, by.as_deref()).await,
                    Command::End { task, by } => daemon::end(&ctx, task, by.as_deref()).await,
                    Command::Answer {
                        task,
                        answer,
                        stage,
                        gate,
                        by,
                    } => daemon::answer(&ctx, task, answer, stage.as_deref(), gate.as_deref(), by.as_deref()).await,
                    Command::Factory(FactoryCommand::Add { dir, github }) => match github {
                        Some(place) => daemon::factory_add_github(&ctx, place).await,
                        None => daemon::factory_add(&ctx, dir).await,
                    },
                    Command::Factory(FactoryCommand::Update { name, auto }) => {
                        daemon::factory_update(&ctx, name, *auto).await
                    }
                    Command::Factory(FactoryCommand::Ls) => daemon::factory_ls(&ctx).await,
                    Command::Factory(FactoryCommand::New { dir, name }) => {
                        daemon::factory_new(&ctx, dir, name.as_deref()).await
                    }
                    Command::Factory(FactoryCommand::Limits {
                        name,
                        task,
                        month,
                        round,
                    }) => {
                        let change = ofr_types::ChangeSettings {
                            task_limit_usd: task.map(|l| l.0),
                            month_limit_usd: month.map(|l| l.0),
                            round_limit_usd: round.map(|l| l.0),
                            ..Default::default()
                        };
                        daemon::factory_limits(&ctx, name, &change).await
                    }
                    Command::Factory(FactoryCommand::Tests { name, visible, hidden }) => {
                        daemon::factory_tests(&ctx, name, visible.as_deref(), hidden.as_deref()).await
                    }
                    Command::Factory(FactoryCommand::Rounds { name }) => daemon::factory_rounds(&ctx, name).await,
                    Command::Factory(FactoryCommand::Rm { name }) => daemon::factory_rm(&ctx, name).await,
                    Command::Secret(SecretCommand::Ls { which, project }) => {
                        let project = project.as_deref();
                        daemon::secret_ls(&ctx, which.factory.as_deref(), which.dir.as_deref(), project).await
                    }
                    Command::Secret(SecretCommand::Set { name, whom }) => {
                        daemon::secret_set(&ctx, name, &whom.clone().into()).await
                    }
                    Command::Secret(SecretCommand::Rm { name, whom }) => {
                        daemon::secret_rm(&ctx, name, &whom.clone().into()).await
                    }
                    Command::Automation(AutomationCommand::Ls { which }) => {
                        daemon::automation_ls(&ctx, which.factory.as_deref(), which.dir.as_deref()).await
                    }
                    Command::Automation(AutomationCommand::Pause { name, which }) => {
                        daemon::automation_pause(&ctx, which.factory.as_deref(), which.dir.as_deref(), name, true).await
                    }
                    Command::Automation(AutomationCommand::Resume { name, which }) => {
                        daemon::automation_pause(&ctx, which.factory.as_deref(), which.dir.as_deref(), name, false)
                            .await
                    }
                    Command::List { what } => list(&ctx, what.as_ref()).await,
                    Command::Missed { what: None } => daemon::missed(&ctx).await,
                    Command::Missed {
                        what: Some(MissedCommand::Run { id, by, detach }),
                    } => daemon::missed_run(&ctx, id, by.as_deref(), *detach).await,
                    Command::Missed {
                        what: Some(MissedCommand::Skip { id }),
                    } => daemon::missed_skip(&ctx, id).await,
                    Command::Automation(AutomationCommand::Fire {
                        name,
                        which,
                        payload,
                        by,
                        detach,
                    }) => {
                        daemon::automation_fire(
                            &ctx,
                            daemon::FireArgs {
                                name: name.clone(),
                                factory: which.factory.clone(),
                                dir: which.dir.clone(),
                                payload: payload.clone(),
                                by: by.clone(),
                                detach: *detach,
                            },
                        )
                        .await
                    }
                    Command::Benchmark(BenchmarkCommand::Run {
                        suite,
                        which,
                        configurations,
                        tasks,
                        parallel,
                        sealed,
                        detach,
                    }) => {
                        let (factory, suite) = match suite.split_once('/') {
                            Some((f, s)) if which.factory.is_none() && which.dir.is_none() => {
                                (Some(f.to_string()), s.to_string())
                            }
                            _ => (which.factory.clone(), suite.clone()),
                        };
                        benchmark::benchmark_run(
                            &ctx,
                            benchmark::BenchmarkArgs {
                                suite,
                                factory,
                                dir: which.dir.clone(),
                                request: ofr_types::StartBenchmark {
                                    configurations: configurations.clone(),
                                    tasks: tasks.clone(),
                                    parallel: *parallel,
                                    sealed: *sealed,
                                },
                                detach: *detach,
                            },
                        )
                        .await
                    }
                    Command::Benchmark(BenchmarkCommand::Show { run, trials }) => {
                        benchmark::benchmark_show(&ctx, run, *trials).await
                    }
                    Command::Benchmark(BenchmarkCommand::Ls { factory, limit }) => {
                        benchmark::benchmark_ls(&ctx, factory.as_deref(), *limit).await
                    }
                    Command::Benchmark(BenchmarkCommand::Cancel { run }) => {
                        benchmark::benchmark_cancel(&ctx, run).await
                    }
                    Command::Identity { which, jwks } => {
                        daemon::identity(&ctx, which.factory.as_deref(), which.dir.as_deref(), *jwks).await
                    }
                    Command::Deliveries { which, limit } => {
                        daemon::deliveries(&ctx, which.factory.as_deref(), which.dir.as_deref(), *limit).await
                    }
                    _ => unreachable!(),
                }
            })
        }
    };
    ExitCode::from(code)
}

const VALID: u8 = 0;
const INVALID: u8 = 1;
const COULD_NOT: u8 = 2;

async fn list(ctx: &daemon::Ctx, what: Option<&ListCommand>) -> u8 {
    use daemon::ListChange as C;
    use ofr_types::EntryStatus::{Done, Dropped, Todo};
    let change = |number: &u32, change| C::Entry(*number, change);
    let to = |status| ofr_types::ChangeEntry {
        status: Some(status),
        ..Default::default()
    };
    let (repo, change) = match what {
        None => return daemon::lists(ctx).await,
        Some(ListCommand::Show { repo }) => (repo, C::None),
        Some(ListCommand::Add {
            repo,
            title,
            factory,
            text,
            after,
            by,
        }) => {
            let entry = ofr_types::AddEntry {
                title: title.clone(),
                text: text.clone(),
                factory: factory.clone(),
                waits_for: after.clone(),
                before: None,
                by: daemon::answerer(by.as_deref()),
            };
            (repo, C::Add(entry))
        }
        Some(ListCommand::Start { repo, number }) => (repo, change(number, to(Todo))),
        Some(ListCommand::Done { repo, number }) => (repo, change(number, to(Done))),
        Some(ListCommand::Drop { repo, number }) => (repo, change(number, to(Dropped))),
        Some(ListCommand::Move { repo, number, before }) => {
            let place = ofr_types::ChangeEntry {
                before: Some(*before),
                ..Default::default()
            };
            (repo, change(number, place))
        }
        Some(ListCommand::Pause { repo }) => (repo, C::Paused(true)),
        Some(ListCommand::Resume { repo }) => (repo, C::Paused(false)),
        Some(ListCommand::Limit { repo, plan, usd }) => {
            let usd = match (usd.as_str(), usd.trim_start_matches('$').parse()) {
                ("none", _) => None,
                (_, Ok(usd)) => Some(usd),
                _ => return ctx.fail(&format!("`{usd}` is neither an amount in US dollars nor `none`")),
            };
            (repo, C::Limit(*plan, usd))
        }
    };
    daemon::list(ctx, repo, change).await
}

fn fail(json: bool, message: &str) -> u8 {
    if json {
        outln!("{}", json!({"valid": false, "error": message}));
    } else {
        eprintln!("error: {message}");
    }
    COULD_NOT
}

fn init(dir: &Path, name: Option<&str>, json: bool) -> u8 {
    let name = match name {
        Some(n) => n.to_string(),
        None => {
            let abs = std::path::absolute(dir).unwrap_or_else(|_| dir.to_path_buf());
            match abs.file_name() {
                Some(n) => n.to_string_lossy().into_owned(),
                None => return fail(json, "cannot tell the factory name from the directory; pass --name"),
            }
        }
    };
    if name.trim().is_empty() {
        return fail(json, "the factory name must not be empty");
    }
    let files = ofr_ofs::starter(&name);
    let existing: Vec<&str> = files.iter().map(|(p, _)| *p).filter(|p| dir.join(p).exists()).collect();
    if !existing.is_empty() {
        return fail(
            json,
            &format!(
                "{} already has {}; ofr init does not overwrite files",
                dir.display(),
                existing.join(", ")
            ),
        );
    }
    for (path, text) in &files {
        let target = dir.join(path);
        if let Some(parent) = target.parent()
            && let Err(e) = fs::create_dir_all(parent)
        {
            return fail(json, &format!("could not create {}: {e}", parent.display()));
        }
        if let Err(e) = fs::write(&target, text) {
            return fail(json, &format!("could not write {}: {e}", target.display()));
        }
    }
    if json {
        let paths: Vec<&str> = files.iter().map(|(p, _)| *p).collect();
        outln!("{}", json!({"created": dir, "name": name, "files": paths}));
    } else {
        outln!("Created factory `{name}` in {}:", dir.display());
        for (p, _) in &files {
            outln!("  {p}");
        }
        let cd = if dir == Path::new(".") {
            String::new()
        } else {
            format!(" {}", dir.display())
        };
        outln!("\nNext: add your repositories to factory.yaml, then run `ofr validate{cd}`.");
    }
    VALID
}

fn load(dir: &Path, json: bool) -> Result<Report, u8> {
    ofr_ofs::load(dir).map_err(|e| fail(json, &e.to_string()))
}

/// Writes to stdout. When the reader has gone (`ofr ps | head`), ofr exits 0
/// at once, so list and stream commands stop as soon as the pipe closes.
/// Other write errors panic, as `out!` does.
fn write_stdout(args: std::fmt::Arguments) {
    if let Err(e) = io::stdout().lock().write_fmt(args) {
        if e.kind() == io::ErrorKind::BrokenPipe {
            std::process::exit(0);
        }
        panic!("failed printing to stdout: {e}");
    }
}

fn print_diagnostics(diags: &[Diagnostic], to_stderr: bool) {
    let mut out: Box<dyn Write> = if to_stderr {
        Box::new(io::stderr())
    } else {
        Box::new(io::stdout())
    };
    for d in diags {
        let _ = writeln!(out, "{d}");
    }
}

fn plural(n: usize, word: &str) -> String {
    if n == 1 {
        format!("1 {word}")
    } else {
        format!("{n} {word}s")
    }
}

fn validate(dir: &Path, json: bool) -> u8 {
    let report = match load(dir, json) {
        Ok(r) => r,
        Err(code) => return code,
    };
    let (errors, warnings) = (report.errors(), report.warnings());
    if json {
        outln!(
            "{}",
            json!({
                "valid": errors == 0,
                "errors": errors,
                "warnings": warnings,
                "specVersion": report.version.name(),
                "specCommit": report.version.commit(),
                "diagnostics": report.diagnostics,
            })
        );
    } else {
        print_diagnostics(&report.diagnostics, false);
        if let Some(f) = &report.factory {
            let m = f.manifest();
            let stages = f.resolve().stages.len();
            let mut parts = vec![plural(f.workers.len(), "worker")];
            if stages > 0 {
                parts.push(plural(stages, "stage"));
            }
            for (n, word) in [
                (f.automations.len(), "automation"),
                (f.runners.len(), "runner"),
                (f.webhooks.len(), "webhook"),
                (f.scorers.len(), "scorer"),
                (f.suites.len(), "benchmark suite"),
            ] {
                if n > 0 {
                    parts.push(plural(n, word));
                }
            }
            let warn = if warnings > 0 {
                format!(", with {}", plural(warnings, "warning"))
            } else {
                String::new()
            };
            outln!(
                "factory `{}` is valid Open Factory Spec {}: {}{warn}",
                m.name,
                f.version.name(),
                parts.join(", ")
            );
        } else {
            outln!("{} and {}", plural(errors, "error"), plural(warnings, "warning"));
        }
    }
    if errors == 0 { VALID } else { INVALID }
}

fn config(dir: &Path, names: &[String], json: bool) -> u8 {
    let report = match load(dir, json) {
        Ok(r) => r,
        Err(code) => return code,
    };
    let Some(factory) = report.factory else {
        if json {
            outln!("{}", json!({"valid": false, "diagnostics": report.diagnostics}));
        } else {
            print_diagnostics(&report.diagnostics, true);
            eprintln!(
                "error: the factory has {}; run `ofr validate` to see them",
                plural(report.errors(), "error")
            );
        }
        return INVALID;
    };
    let mut resolved = factory.resolve();
    if !names.is_empty() {
        let unknown: Vec<&str> = names
            .iter()
            .filter(|n| {
                !resolved.workers.contains_key(*n)
                    && !resolved.stages.contains_key(*n)
                    && !resolved.automations.contains_key(*n)
                    && !resolved.scorers.contains_key(*n)
                    && !resolved
                        .benchmarks
                        .keys()
                        .any(|k| k.split('/').next() == Some(n.as_str()))
            })
            .map(String::as_str)
            .collect();
        if !unknown.is_empty() {
            return fail(
                json,
                &format!(
                    "no worker, stage, automation, scorer or benchmark suite named {}",
                    unknown.join(", ")
                ),
            );
        }
        resolved.workers.retain(|k, _| names.contains(k));
        resolved.stages.retain(|k, _| names.contains(k));
        resolved.automations.retain(|k, _| names.contains(k));
        resolved.scorers.retain(|k, _| names.contains(k));
        resolved
            .benchmarks
            .retain(|k, _| names.iter().any(|n| k.split('/').next() == Some(n.as_str())));
    }
    let mut value = serde_json::to_value(&resolved).expect("run specs serialize");
    if json {
        outln!("{}", serde_json::to_string_pretty(&value).expect("json"));
        return VALID;
    }
    // Text: YAML with origins as comments.
    let mut lines = Vec::new();
    let header = json!({"name": value["name"], "schemaVersion": value["schemaVersion"]});
    yaml_out::render(&header, &Default::default(), "", 0, &mut lines);
    for section in ["workers", "stages", "automations", "scorers", "benchmarks"] {
        let Some(map) = value.get_mut(section).and_then(Value::as_object_mut) else {
            continue;
        };
        if map.is_empty() {
            continue;
        }
        lines.push((format!("{section}:"), None));
        for (name, spec) in map.iter_mut() {
            let origins = spec
                .as_object_mut()
                .and_then(|o| o.remove("origins"))
                .unwrap_or_default();
            let origins = origins.as_object().cloned().unwrap_or_default();
            lines.push((format!("  {}:", yaml_out::scalar(&Value::String(name.clone()))), None));
            yaml_out::render(spec, &origins, "", 4, &mut lines);
        }
    }
    out!("{}", yaml_out::finish(&lines));
    for d in &report.diagnostics {
        eprintln!("{d}");
    }
    VALID
}
