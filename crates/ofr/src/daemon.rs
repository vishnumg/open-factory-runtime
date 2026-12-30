//! Commands that go through ofrd: `run`, `ps`, `attach`, `answer`, `cancel`,
//! `factory`, `automation` and `deliveries`.
//!
//! Each is one or two `/v1` calls through ofr-client. When nothing answers on
//! the socket, ofr starts a per-user ofrd in the background, like Gradle or Bazel.

use std::collections::HashMap;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::time::Duration;

use futures::StreamExt;
use ofr_client::{ActivityQuery, Client, Error, Host, TaskQuery};
use ofr_types::{
    Activity, ActivityKind, AddEntry, Answer, AnswerMissed, AutomationView, ChangeEntry, ChangeList, ChangePlan,
    DeliveryOutcome, DeliveryView, FactoryView, FireAutomation, MissedAction, MissedAnswered, MissedStart, PlanId,
    QuestionKind, QuestionView, RAISE, RETRY, RunId, RunState, STOP, SubmitTask, Target, TaskListView, TaskView,
};
use serde_json::json;
use tokio::io::AsyncBufReadExt;

pub const OK: u8 = 0;
pub const NOT_OK: u8 = 1;
pub const COULD_NOT: u8 = 2;

pub struct Ctx {
    /// Where ofrd is: its Unix socket, or a TCP listener (`--host`, `$OFR_HOST`).
    pub host: Host,
    /// The TCP listener's bearer token (`$OFR_TOKEN`).
    pub token: Option<String>,
    pub json: bool,
}

impl Ctx {
    pub(crate) fn fail(&self, message: &str) -> u8 {
        if self.json {
            outln!("{}", json!({"error": message}));
        } else {
            eprintln!("error: {message}");
        }
        COULD_NOT
    }

    pub(crate) fn api_fail(&self, e: &Error) -> u8 {
        if let Error::Api { body, .. } = e
            && !body.diagnostics.is_empty()
        {
            if self.json {
                outln!("{}", json!({"error": body.error, "diagnostics": body.diagnostics}));
                return NOT_OK;
            }
            for d in &body.diagnostics {
                eprintln!("{d}");
            }
            eprintln!("error: {}", body.error);
            return NOT_OK;
        }
        self.fail(&e.to_string())
    }
}

/// A client whose ofrd is running, starting one on the Unix socket when none
/// answers there. A remote ofrd is never started.
pub(crate) async fn connect(ctx: &Ctx) -> Result<Client, String> {
    let client = Client::connect(ctx.host.clone(), ctx.token.clone()).map_err(|e| e.to_string())?;
    let socket = match (client.version().await, &ctx.host) {
        (Ok(_), _) => return Ok(client),
        (Err(Error::Unavailable { .. }), Host::Unix(socket)) => socket.clone(),
        (Err(e), _) => return Err(e.to_string()),
    };
    let ofrd = find_ofrd().ok_or("ofrd is not running and no `ofrd` binary was found next to ofr or on PATH")?;
    let log = log_path();
    if let Some(dir) = log.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let log_file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log)
        .map_err(|e| format!("could not open {}: {e}", log.display()))?;
    if !ctx.json {
        eprintln!("starting ofrd (log: {})", log.display());
    }
    let mut cmd = std::process::Command::new(&ofrd);
    cmd.arg("--socket")
        .arg(&socket)
        .stdin(std::process::Stdio::null())
        .stdout(log_file.try_clone().map_err(|e| e.to_string())?)
        .stderr(log_file);
    // Its own process group, so Ctrl-C in this terminal does not stop it.
    std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("could not start {}: {e}", ofrd.display()))?;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if client.version().await.is_ok() {
            return Ok(client);
        }
        if let Ok(Some(status)) = child.try_wait() {
            // ofrd prints its reason as the last `error:` line of the log.
            let reason = std::fs::read_to_string(&log).ok().and_then(|l| {
                l.lines()
                    .rev()
                    .find_map(|l| l.strip_prefix("error: ").map(str::to_string))
            });
            return Err(match reason {
                Some(r) => format!("ofrd could not start: {r}"),
                None => format!("ofrd exited ({status}); see {}", log.display()),
            });
        }
    }
    Err(format!("ofrd did not answer within 10 seconds; see {}", log.display()))
}

fn find_ofrd() -> Option<PathBuf> {
    let beside = std::env::current_exe().ok()?.with_file_name("ofrd");
    if beside.is_file() {
        return Some(beside);
    }
    std::env::var_os("PATH")
        .into_iter()
        .flat_map(|p| std::env::split_paths(&p).collect::<Vec<_>>())
        .map(|d| d.join("ofrd"))
        .find(|p| p.is_file())
}

fn log_path() -> PathBuf {
    let state = std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var_os("HOME").unwrap_or_else(|| "/tmp".into())).join(".local/state")
        });
    state.join("ofr").join("ofrd.log")
}

/// The factory a command means: by name, or the one in a directory, added to
/// ofrd if it is not yet (ofr's choice, like `docker compose` using the current
/// directory).
async fn factory_name(client: &Client, name: Option<&str>, dir: Option<&Path>) -> Result<String, Error> {
    if let Some(name) = name {
        return Ok(client.factory(name).await?.name);
    }
    let dir = dir.unwrap_or(Path::new("."));
    let abs = std::path::absolute(dir).map_err(|e| Error::Other(format!("{}: {e}", dir.display())))?;
    if !abs.join("factory.yaml").is_file() {
        return Err(Error::Other(format!(
            "{} has no factory.yaml; run this in a factory, or pass -f DIR or --factory NAME",
            abs.display()
        )));
    }
    Ok(client.add_factory(&abs.to_string_lossy()).await?.name)
}

pub struct RunArgs {
    pub prompt: String,
    pub worker: Option<String>,
    pub stage: Option<String>,
    pub dir: Option<PathBuf>,
    pub factory: Option<String>,
    pub detach: bool,
    pub repos: Vec<ofr_types::RepoRequest>,
    pub labels: Vec<(String, String)>,
    pub limit: Option<f64>,
}

pub async fn run(ctx: &Ctx, args: RunArgs) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let name = match factory_name(&client, args.factory.as_deref(), args.dir.as_deref()).await {
        Ok(n) => n,
        Err(e) => return ctx.api_fail(&e),
    };
    let request = SubmitTask {
        target: Target {
            worker: args.worker,
            stage: args.stage,
        },
        prompt: args.prompt,
        repos: args.repos,
        labels: args.labels.into_iter().collect(),
        limit_usd: args.limit,
    };
    let task = match client.submit(&name, &request).await {
        Ok(t) => t,
        Err(e) => return ctx.api_fail(&e),
    };
    started(ctx, &client, &task, args.detach).await
}

/// `ofr try`
pub async fn try_factory(ctx: &Ctx, request: &ofr_types::TryFactory, detach: bool) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.try_factory(request).await {
        Ok(task) => started(ctx, &client, &task, detach).await,
        Err(e) => ctx.api_fail(&e),
    }
}

/// After a task starts: print its id when detached, else follow it.
async fn started(ctx: &Ctx, client: &Client, task: &TaskView, detach: bool) -> u8 {
    if detach {
        if ctx.json {
            outln!("{}", serde_json::to_string(task).unwrap());
        } else {
            outln!("{}", task.id.short());
            // stdout stays the bare id for scripts, like `docker run -d`.
            if std::io::stderr().is_terminal() {
                eprintln!("follow it with: ofr attach {}", task.id.short());
            }
        }
        return OK;
    }
    follow(ctx, client, task).await
}

/// A connected client and the factory a command is about.
pub(crate) async fn client_and_factory(
    ctx: &Ctx,
    name: Option<&str>,
    dir: Option<&Path>,
) -> Result<(Client, String), u8> {
    let client = connect(ctx).await.map_err(|e| ctx.fail(&e))?;
    let name = factory_name(&client, name, dir).await.map_err(|e| ctx.api_fail(&e))?;
    Ok((client, name))
}

pub async fn secret_ls(ctx: &Ctx, factory: Option<&str>, dir: Option<&Path>, project: Option<&str>) -> u8 {
    let (client, name) = match client_and_factory(ctx, factory, dir).await {
        Ok(x) => x,
        Err(code) => return code,
    };
    match client.factory_secrets_for(&name, project).await {
        Ok(list) if ctx.json => outln!("{}", serde_json::to_string(&list).unwrap()),
        Ok(list) if list.is_empty() => outln!("factory `{name}` needs no secrets"),
        Ok(list) => {
            let width = list.iter().map(|s| s.name.len()).max().unwrap_or(0);
            for s in &list {
                outln!("{:width$}  {:12}  {}", s.name, secret_source(s), secret_role(s.role));
            }
            if let Some(e) = list.iter().find_map(|s| s.error.as_deref()) {
                eprintln!("ofr: the secret store could not be read: {e}");
            }
        }
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

pub async fn secret_set(ctx: &Ctx, name: &str, scope: &ofr_types::SecretScope) -> u8 {
    let value = match secret_value(name) {
        Ok(v) => v,
        Err(e) => return ctx.fail(&format!("could not read the value: {e}")),
    };
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.set_secret(name, scope, &value).await {
        Ok(s) => secret_changed(ctx, &s, "set"),
        Err(e) => ctx.api_fail(&e),
    }
}

pub async fn secret_rm(ctx: &Ctx, name: &str, scope: &ofr_types::SecretScope) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.remove_secret(name, scope).await {
        Ok(s) => secret_changed(ctx, &s, "removed"),
        Err(e) => ctx.api_fail(&e),
    }
}

/// The value, never an argument, so it stays out of the shell's history: asked
/// for without showing it, or standard input without its last line break.
fn secret_value(name: &str) -> std::io::Result<String> {
    use std::io::{IsTerminal, Read};
    if std::io::stdin().is_terminal() {
        return rpassword::prompt_password(format!("value of {name}: "));
    }
    let mut value = String::new();
    std::io::stdin().read_to_string(&mut value)?;
    let end = value.trim_end_matches(['\r', '\n']).len();
    value.truncate(end);
    Ok(value)
}

fn secret_changed(ctx: &Ctx, s: &ofr_types::SecretView, what: &str) -> u8 {
    if ctx.json {
        outln!("{}", serde_json::to_string(s).unwrap());
        return OK;
    }
    let whom = match (&s.project, &s.factory) {
        (Some(p), _) => format!("the project {p}"),
        (_, Some(f)) => format!("the factory {f}"),
        _ => "everyone".into(),
    };
    outln!("{} {what} for {whom}", s.name);
    OK
}

fn secret_source(s: &ofr_types::SecretStatus) -> &'static str {
    match s.source {
        Some(ofr_types::SecretSource::Project) => "project",
        Some(ofr_types::SecretSource::Factory) => "factory",
        Some(ofr_types::SecretSource::Everyone) => "everyone",
        Some(ofr_types::SecretSource::Environment) => "environment",
        Some(ofr_types::SecretSource::Infisical) => "infisical",
        None if s.error.is_some() => "unreadable",
        None => "missing",
    }
}

fn secret_role(r: ofr_types::SecretRole) -> &'static str {
    match r {
        ofr_types::SecretRole::Declared => "declared in factory.yaml",
        ofr_types::SecretRole::HarnessLogin => "harness login (any one is enough)",
        ofr_types::SecretRole::CloneToken => "clone token for private repositories",
        ofr_types::SecretRole::RegistryCredential => "registry credential for a runner's image",
    }
}

pub async fn identity(ctx: &Ctx, factory: Option<&str>, dir: Option<&Path>, jwks: bool) -> u8 {
    let (client, name) = match client_and_factory(ctx, factory, dir).await {
        Ok(x) => x,
        Err(code) => return code,
    };
    let id = match client.factory_identity(&name).await {
        Ok(id) => id,
        Err(e) => return ctx.api_fail(&e),
    };
    if jwks {
        outln!("{}", serde_json::to_string_pretty(&id.jwks).unwrap());
        return OK;
    }
    if ctx.json {
        outln!("{}", serde_json::to_string(&id).unwrap());
        return OK;
    }
    out!("{}", identity_text(&name, &id));
    OK
}

/// The setup text `ofr identity` prints.
fn identity_text(factory: &str, id: &ofr_types::IdentityView) -> String {
    let mut out = String::new();
    let issuer = match &id.issuer {
        Some(i) if i.starts_with("https://") => i.clone(),
        Some(i) => {
            out.push_str(&format!(
                "issuer: {i}\n  not HTTPS: set ingress_url in ofrd.toml to a public https:// URL\n"
            ));
            i.clone()
        }
        None => {
            out.push_str("issuer: none. Set ingress_listen and an https:// ingress_url in ofrd.toml.\n");
            "https://<ingress_url>/oidc".to_string()
        }
    };
    if id.issuer.as_deref().is_some_and(|i| i.starts_with("https://")) {
        out.push_str(&format!("issuer: {issuer}\n"));
    }
    out.push_str("subjects:\n");
    for s in &id.subjects {
        out.push_str(&format!("  {s}\n"));
    }
    let host = issuer.trim_start_matches("https://").trim_start_matches("http://");
    if let Some(arn) = &id.aws_role_arn {
        let account = arn.split(':').nth(4).filter(|a| !a.is_empty()).unwrap_or("<account>");
        let policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"Federated": format!("arn:aws:iam::{account}:oidc-provider/{host}")},
                "Action": "sts:AssumeRoleWithWebIdentity",
                "Condition": {
                    "StringEquals": {format!("{host}:aud"): "sts.amazonaws.com"},
                    "StringLike": {format!("{host}:sub"): format!("factory:{factory}:worker:*")},
                },
            }],
        });
        out.push_str(&format!(
            "\nAWS ({arn}):\n  1. IAM > Identity providers > Add provider: OpenID Connect, URL {issuer}, audience sts.amazonaws.com\n  \
             2. Give the role this trust policy (narrow `sub` to one worker to scope it):\n{}\n",
            serde_json::to_string_pretty(&policy).unwrap()
        ));
    }
    if let Some(aud) = &id.gcp_audience {
        let parts: Vec<&str> = aud.split('/').collect();
        let (project, pool, provider) = (parts.get(4), parts.get(8), parts.get(10));
        out.push_str(&format!(
            "\nGCP ({aud}):\n  gcloud iam workload-identity-pools providers create-oidc {} \\\n    \
             --project={} --location=global --workload-identity-pool={} \\\n    \
             --issuer-uri={issuer} \\\n    \
             --attribute-mapping=google.subject=assertion.sub,attribute.factory=assertion.factory,attribute.worker=assertion.worker \\\n    \
             --attribute-condition=\"assertion.factory=='{factory}'\"\n  \
             If GCP cannot reach the issuer, save `ofr identity --jwks` to a file and add --jwk-json-path=<file>.\n",
            provider.unwrap_or(&"<provider>"),
            project.unwrap_or(&"<project>"),
            pool.unwrap_or(&"<pool>"),
        ));
    }
    if id.aws_role_arn.is_none() && id.gcp_audience.is_none() {
        out.push_str("\nfactory.yaml declares no cloudProviders.\n");
    }
    out
}

pub async fn automation_ls(ctx: &Ctx, factory: Option<&str>, dir: Option<&Path>) -> u8 {
    let (client, name) = match client_and_factory(ctx, factory, dir).await {
        Ok(x) => x,
        Err(code) => return code,
    };
    match client.automations(&name).await {
        Ok(list) if ctx.json => {
            outln!("{}", serde_json::to_string(&list).unwrap());
            OK
        }
        Ok(list) => {
            if list.is_empty() {
                outln!("factory `{name}` has no automations");
            }
            for line in list.iter().flat_map(automation_lines) {
                outln!("{line}");
            }
            OK
        }
        Err(e) => ctx.api_fail(&e),
    }
}

/// `ofr automation ls`: one line per trigger, tab-separated: the automation,
/// its target, the trigger, and when it fires next or where deliveries go.
fn automation_lines(a: &AutomationView) -> Vec<String> {
    let target = match (&a.target.worker, &a.target.stage) {
        (_, Some(s)) => format!("stage {s}"),
        (Some(w), None) => format!("worker {w}"),
        (None, None) => "foreman".into(),
    };
    let name = match (a.enabled, a.paused) {
        (false, _) => format!("{} (disabled)", a.name),
        (true, true) => format!("{} (paused)", a.name),
        (true, false) => a.name.clone(),
    };
    a.triggers
        .iter()
        .map(|t| {
            let mut trigger = format!("{} {}", t.provider, t.event);
            if let Some(c) = &t.cron {
                trigger.push_str(&format!(" {c}"));
            }
            if let Some(w) = &t.webhook {
                trigger.push_str(&format!(" {w}"));
            }
            let at = match (&t.next_fire, &t.url, &t.path) {
                (Some(n), _, _) => format!("next {}", n.strftime("%Y-%m-%d %H:%M UTC")),
                (None, Some(u), _) => u.clone(),
                (None, None, Some(p)) => format!("{p} (the ingress listener is off; set ingress_listen)"),
                _ if !a.enabled => "disabled".into(),
                _ if a.paused => "paused".into(),
                _ => String::new(),
            };
            format!("{name}\t{target}\t{trigger}\t{at}")
        })
        .collect()
}

/// `ofr automation pause` and `ofr automation resume`.
pub async fn automation_pause(
    ctx: &Ctx,
    factory: Option<&str>,
    dir: Option<&Path>,
    automation: &str,
    paused: bool,
) -> u8 {
    let (client, name) = match client_and_factory(ctx, factory, dir).await {
        Ok(x) => x,
        Err(code) => return code,
    };
    match client.pause_automation(&name, automation, paused).await {
        Ok(a) if ctx.json => outln!("{}", serde_json::to_string(&a).unwrap()),
        Ok(a) => {
            for line in automation_lines(&a) {
                outln!("{line}");
            }
        }
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

/// `ofr list`: one line for each project, tab-separated.
pub async fn lists(ctx: &Ctx) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.lists().await {
        Ok(lists) if ctx.json => outln!("{}", serde_json::to_string(&lists).unwrap()),
        Ok(lists) if lists.is_empty() => outln!("no project has a task list yet"),
        Ok(lists) => {
            for l in &lists {
                let paused = if l.paused { ", paused" } else { "" };
                let counts = format!(
                    "{} working, {} to do, {} stuck, {} suggested, {} done",
                    l.working, l.todo, l.stuck, l.suggested, l.done
                );
                outln!("{}\t{counts}{paused}", l.repo);
            }
        }
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

/// What `ofr list COMMAND` changes before it shows the list.
pub enum ListChange {
    None,
    Paused(bool),
    Add(AddEntry),
    Entry(u32, ChangeEntry),
    Limit(PlanId, Option<f64>),
}

pub async fn list(ctx: &Ctx, repo: &str, change: ListChange) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let list = match change {
        ListChange::None => client.list(repo).await,
        ListChange::Paused(p) => client.change_list(repo, &ChangeList { paused: Some(p) }).await,
        ListChange::Add(entry) => client.add_entry(repo, &entry).await,
        ListChange::Entry(n, change) => client.change_entry(repo, n, &change).await,
        ListChange::Limit(plan, usd) => {
            let change = ChangePlan { limit_usd: Some(usd) };
            client.change_plan(repo, plan, &change).await
        }
    };
    match list {
        Ok(l) if ctx.json => outln!("{}", serde_json::to_string(&l).unwrap()),
        Ok(l) => outln!("{}", list_text(&l)),
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

/// One line for each task, tab-separated, then the plans.
fn list_text(l: &TaskListView) -> String {
    let mut lines = vec![];
    if l.paused {
        lines.push("paused: nothing starts by itself".to_string());
    }
    if l.entries.is_empty() {
        lines.push(format!("the task list of {} is empty", l.repo));
    }
    for e in &l.entries {
        let status = serde_json::to_value(e.status).unwrap_or_default();
        let mut line = format!("#{}\t{}\t{}", e.number, status.as_str().unwrap_or("?"), e.title);
        if let Some(reason) = &e.reason {
            line.push_str(&format!("\t{reason}"));
        }
        if let Some(task) = e.tasks.last() {
            line.push_str(&format!("\ttask {}", task.short()));
        }
        for url in &e.pull_requests {
            line.push_str(&format!("\t{url}"));
        }
        lines.push(line);
    }
    for p in &l.plans {
        let limit = p
            .limit_usd
            .map_or("no limit".into(), |usd| format!("a limit of ${usd:.2}"));
        lines.push(format!("plan {}: ${:.2} spent, {limit}", p.id, p.spent_usd));
    }
    lines.join("\n")
}

/// `ofr missed`: one line for each, tab-separated.
pub async fn missed(ctx: &Ctx) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.missed().await {
        Ok(list) if ctx.json => outln!("{}", serde_json::to_string(&list).unwrap()),
        Ok(list) if list.is_empty() => outln!("no schedule missed a start"),
        Ok(list) => {
            for m in &list {
                outln!("{}", missed_line(m));
            }
        }
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

fn missed_line(m: &MissedStart) -> String {
    let schedule = m.schedule.as_ref().map(|s| format!(" ({s})")).unwrap_or_default();
    let times = match m.count {
        1 => String::new(),
        n => format!(", the last of {n}"),
    };
    let due = m.due_at.strftime("%Y-%m-%d %H:%M UTC");
    format!("{}\t{}\t{}{schedule}\tdue {due}{times}", m.id, m.factory, m.automation)
}

/// `ofr missed run ID`
pub async fn missed_run(ctx: &Ctx, id: &str, by: Option<&str>, detach: bool) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let answer = AnswerMissed {
        action: MissedAction::Run,
        by: answerer(by),
    };
    match client.answer_missed(id, &answer).await {
        Ok(MissedAnswered { task: Some(task), .. }) => started(ctx, &client, &task, detach).await,
        Ok(_) => ctx.fail("ofrd started no task"),
        Err(e) => ctx.api_fail(&e),
    }
}

/// `ofr missed skip ID`
pub async fn missed_skip(ctx: &Ctx, id: &str) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let answer = AnswerMissed {
        action: MissedAction::Skip,
        by: None,
    };
    match client.answer_missed(id, &answer).await {
        Ok(a) if ctx.json => outln!("{}", serde_json::to_string(&a).unwrap()),
        Ok(a) => outln!("skipped {} of {}", a.missed.automation, a.missed.factory),
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

pub struct FireArgs {
    pub name: String,
    pub factory: Option<String>,
    pub dir: Option<PathBuf>,
    pub payload: Option<PathBuf>,
    pub by: Option<String>,
    pub detach: bool,
}

pub async fn automation_fire(ctx: &Ctx, args: FireArgs) -> u8 {
    let payload = match &args.payload {
        Some(p) => match std::fs::read(p) {
            Ok(b) => match serde_json::from_slice(&b) {
                Ok(v) => Some(v),
                Err(e) => return ctx.fail(&format!("{} is not JSON: {e}", p.display())),
            },
            Err(e) => return ctx.fail(&format!("{}: {e}", p.display())),
        },
        None => None,
    };
    let (client, name) = match client_and_factory(ctx, args.factory.as_deref(), args.dir.as_deref()).await {
        Ok(x) => x,
        Err(code) => return code,
    };
    let request = FireAutomation {
        payload,
        by: answerer(args.by.as_deref()),
    };
    match client.fire(&name, &args.name, &request).await {
        Ok(task) => started(ctx, &client, &task, args.detach).await,
        Err(e) => ctx.api_fail(&e),
    }
}

pub async fn deliveries(ctx: &Ctx, factory: Option<&str>, dir: Option<&Path>, limit: usize) -> u8 {
    let (client, name) = match client_and_factory(ctx, factory, dir).await {
        Ok(x) => x,
        Err(code) => return code,
    };
    match client.deliveries(&name, limit).await {
        Ok(list) if ctx.json => {
            outln!("{}", serde_json::to_string(&list).unwrap());
            OK
        }
        Ok(list) => {
            if list.is_empty() {
                outln!("no deliveries to factory `{name}` yet");
            }
            for d in &list {
                outln!("{}", delivery_line(d));
            }
            OK
        }
        Err(e) => ctx.api_fail(&e),
    }
}

/// `ofr deliveries`: one line per delivery, tab-separated.
fn delivery_line(d: &DeliveryView) -> String {
    let when = d.received_at.strftime("%Y-%m-%d %H:%M:%S");
    let event = match (&d.provider, &d.event) {
        (Some(p), Some(e)) => format!("{p} {e}"),
        (Some(p), None) => p.clone(),
        _ => "-".into(),
    };
    let what = match d.outcome {
        DeliveryOutcome::Accepted if !d.started.is_empty() => d
            .started
            .iter()
            .map(|s| format!("started {} for {}", s.task.short(), s.automation))
            .collect::<Vec<_>>()
            .join(", "),
        DeliveryOutcome::Accepted => d.note.clone().unwrap_or_else(|| "accepted".into()),
        DeliveryOutcome::Duplicate => d.note.clone().unwrap_or_else(|| "duplicate".into()),
        DeliveryOutcome::Rejected => format!("refused: {}", d.note.as_deref().unwrap_or("?")),
    };
    format!("{when}\t{}\t{}\t{}\t{event}\t{what}", d.id, d.source, d.status)
}

pub async fn ps(ctx: &Ctx, mut query: TaskQuery, all: bool, size: bool) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    if !all {
        query.states = vec![RunState::Queued, RunState::Inprogress, RunState::Blocked];
    }
    let list = match client.tasks(&query).await {
        Ok(l) => l,
        Err(e) => return ctx.api_fail(&e),
    };
    let sandboxes = if size {
        match client.sandboxes().await {
            Ok(s) => s,
            Err(e) => return ctx.api_fail(&e),
        }
    } else {
        vec![]
    };
    if ctx.json {
        if size {
            let out = serde_json::json!({"tasks": list, "sandboxes": sandboxes});
            outln!("{}", out);
        } else {
            outln!("{}", serde_json::to_string(&list).unwrap());
        }
        return OK;
    }
    if list.is_empty() {
        outln!(
            "{}",
            if all {
                "no tasks"
            } else {
                "no unfinished tasks; `ofr ps -a` shows all"
            }
        );
    }
    for t in &list {
        if size {
            outln!("{}\t{}", task_line(t), sandbox_column(t.id, &sandboxes));
        } else {
            outln!("{}", task_line(t));
        }
    }
    if size {
        let total: u64 = sandboxes.iter().filter_map(|s| s.size_bytes).sum();
        let shown: std::collections::HashSet<_> = list.iter().map(|t| t.id).collect();
        let others = sandboxes.iter().filter(|s| !shown.contains(&s.task)).count();
        let mut line = format!("{} sandboxes hold {}", sandboxes.len(), size_text(total));
        if others > 0 {
            line.push_str(&format!(", {others} of them for tasks not listed"));
        }
        outln!("{line}");
    }
    OK
}

/// `ofr ps --size`'s last column: the disk a task's sandboxes hold, and how
/// many are awake.
fn sandbox_column(task: ofr_types::TaskId, sandboxes: &[ofr_types::SandboxView]) -> String {
    let own: Vec<_> = sandboxes.iter().filter(|s| s.task == task).collect();
    if own.is_empty() {
        return "no sandbox".into();
    }
    let bytes: u64 = own.iter().filter_map(|s| s.size_bytes).sum();
    let awake = own.iter().filter(|s| s.running).count();
    let state = match (awake, own.len()) {
        (0, _) => "asleep".to_string(),
        (a, n) if a == n => "awake".to_string(),
        (a, n) => format!("{a} of {n} awake"),
    };
    format!(
        "{} in {} ({state})",
        size_text(bytes),
        plural(own.len(), "sandbox", "sandboxes")
    )
}

fn plural(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

/// Bytes as `512 MB` or `12.5 GB`.
fn size_text(bytes: u64) -> String {
    const MB: f64 = 1024.0 * 1024.0;
    let mb = bytes as f64 / MB;
    if mb < 1024.0 {
        format!("{mb:.0} MB")
    } else {
        format!("{:.1} GB", mb / 1024.0)
    }
}

/// One line of `ofr ps`: short id, when, factory, state and blueprint stage,
/// target and the prompt's first line, tab-separated.
fn task_line(t: &TaskView) -> String {
    let when = t.created_at.strftime("%Y-%m-%d %H:%M:%S");
    let state = match t.stage_display.as_ref().or(t.stage.as_ref()) {
        Some(stage) if !t.state.is_final() => format!("{} at {stage}", t.state),
        _ => t.state.to_string(),
    };
    format!(
        "{}\t{when}\t{}\t{state}\t{}\t{}",
        t.id.short(),
        t.factory,
        t.target,
        clip_line(&t.prompt, 60)
    )
}

pub async fn attach(ctx: &Ctx, id: &str) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let task = match client.task(id).await {
        Ok(t) => t,
        Err(e) => return ctx.api_fail(&e),
    };
    follow(ctx, &client, &task).await
}

/// Who is answering: `--by` when given, else the OS user. It is a label the
/// caller gives, not an identity ofr proves: the socket is owner-only, and the
/// TCP listener knows only that the caller holds its token.
pub(crate) fn answerer(by: Option<&str>) -> Option<String> {
    match by.map(str::trim) {
        Some(b) if !b.is_empty() => Some(b.to_string()),
        _ => std::env::var("USER").ok().filter(|u| !u.is_empty()),
    }
}

/// Post an answer to an open question of a task.
async fn post_answer(
    client: &Client,
    task: &str,
    q: &QuestionView,
    answer: &str,
    by: Option<&str>,
) -> Result<QuestionView, Error> {
    let body = Answer {
        answer: answer.to_string(),
        choice: None,
        limit_usd: None,
        by: answerer(by),
    };
    client.answer_question(task, q.id, &body).await
}

fn describe(q: &QuestionView) -> String {
    match &q.gate {
        _ if q.kind == QuestionKind::Retry => "whether to try again".into(),
        _ if q.kind == QuestionKind::Limit => "the spending limit".into(),
        Some(g) => format!("gate `{g}` of stage `{}`", q.stage),
        None => format!("the question at stage `{}`", q.stage),
    }
}

pub async fn answer(
    ctx: &Ctx,
    id: &str,
    answer: &str,
    stage: Option<&str>,
    gate: Option<&str>,
    by: Option<&str>,
) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let task = match client.task(id).await {
        Ok(t) => t,
        Err(e) => return ctx.api_fail(&e),
    };
    let open: Vec<&QuestionView> = task
        .questions
        .iter()
        .filter(|q| q.is_open() && q.kind != QuestionKind::Reply)
        .filter(|q| stage.is_none_or(|s| q.stage == s))
        .filter(|q| gate.is_none_or(|g| q.gate.as_deref() == Some(g)))
        .collect();
    let q = match open.as_slice() {
        [one] => *one,
        [] if stage.is_some() && gate.is_some() => {
            // Let ofrd say why: no such gate, or not open.
            let body = Answer {
                answer: answer.to_string(),
                choice: None,
                limit_usd: None,
                by: answerer(by),
            };
            return match client
                .answer_gate(&task.id.to_string(), stage.unwrap(), gate.unwrap(), &body)
                .await
            {
                Ok(_) => OK,
                Err(e) => ctx.api_fail(&e),
            };
        }
        [] => return ctx.fail(&format!("task {} has no open question to answer", task.id.short())),
        many => {
            let list: Vec<String> = many
                .iter()
                .map(|q| match &q.gate {
                    Some(g) => format!("--stage {} --gate {g}", q.stage),
                    None => format!("--stage {}", q.stage),
                })
                .collect();
            return ctx.fail(&format!(
                "task {} has {} open questions; pick one with {}",
                task.id.short(),
                many.len(),
                list.join(" or ")
            ));
        }
    };
    match post_answer(&client, &task.id.to_string(), q, answer, by).await {
        Ok(q) if ctx.json => {
            outln!("{}", serde_json::to_string(&q).unwrap());
            OK
        }
        Ok(q) => {
            outln!("answered {} of task {}", describe(&q), task.id.short());
            OK
        }
        Err(e) => ctx.api_fail(&e),
    }
}

pub async fn say(ctx: &Ctx, id: &str, text: &str, by: Option<&str>) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let body = ofr_types::SendMessage {
        text: text.to_string(),
        by: answerer(by),
    };
    match client.send_message(id, &body).await {
        Ok(task) if ctx.json => outln!("{}", serde_json::to_string(&task).unwrap()),
        Ok(task) => outln!(
            "sent to the foreman of task {} (if it is working, it gets the message when its turn ends); \
             follow it with `ofr attach {}`",
            task.id.short(),
            task.id.short()
        ),
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

pub async fn end(ctx: &Ctx, id: &str, by: Option<&str>) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let body = ofr_types::EndTask { by: answerer(by) };
    match client.end_task(id, &body).await {
        Ok(task) if ctx.json => outln!("{}", serde_json::to_string(&task).unwrap()),
        Ok(task) => outln!(
            "ending task {} (if the foreman is working, when its turn ends)",
            task.id.short()
        ),
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

pub async fn cancel(ctx: &Ctx, id: &str) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.cancel(id).await {
        Ok(task) => {
            if ctx.json {
                outln!("{}", serde_json::to_string(&task).unwrap());
            } else {
                outln!("cancelling task {}", task.id.short());
            }
            OK
        }
        Err(e) => ctx.api_fail(&e),
    }
}

pub async fn factory_add(ctx: &Ctx, dir: &Path) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match factory_name(&client, None, Some(dir)).await {
        Ok(name) => {
            let f = client.factory(&name).await;
            match f {
                Ok(f) if ctx.json => outln!("{}", serde_json::to_string(&f).unwrap()),
                Ok(f) => outln!("added factory `{}` from {}", f.name, f.path),
                Err(e) => return ctx.api_fail(&e),
            }
            OK
        }
        Err(e) => ctx.api_fail(&e),
    }
}

pub async fn factory_add_github(ctx: &Ctx, place: &ofr_types::GitHubFolder) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.add_github_factory(place).await {
        Ok(f) if ctx.json => outln!("{}", serde_json::to_string(&f).unwrap()),
        Ok(f) => outln!("added factory `{}` from {}", f.name, factory_place(&f)),
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

pub async fn factory_update(ctx: &Ctx, name: &str, auto: Option<bool>) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let done = match auto {
        Some(_) => {
            let change = ofr_types::ChangeSettings {
                auto_update: auto,
                ..Default::default()
            };
            match client.change_settings(name, &change).await {
                Ok(_) => client.factory(name).await,
                Err(e) => Err(e),
            }
        }
        None => client.update_factory(name).await,
    };
    match (done, auto) {
        (Ok(f), _) if ctx.json => outln!("{}", serde_json::to_string(&f).unwrap()),
        (Ok(f), None) => outln!("`{}` uses {}", f.name, factory_place(&f)),
        (Ok(_), Some(true)) => outln!("`{name}` takes new versions by itself"),
        (Ok(_), Some(false)) => outln!("`{name}` stays as it is until `ofr factory update {name}`"),
        (Err(e), _) => return ctx.api_fail(&e),
    }
    OK
}

/// Where a factory is from: its directory, or its place on GitHub and the
/// version in use.
fn factory_place(f: &FactoryView) -> String {
    let Some(github) = &f.github else {
        return f.path.clone();
    };
    let short = |c: &String| c.chars().take(7).collect::<String>();
    let mut place = format!("{} at {}", github.place, f.commit.as_ref().map_or("?".into(), short));
    if let Some(p) = &github.problem {
        place.push_str(&format!(" (not updated: {})", p.message));
    } else if let Some(new) = &github.new_commit {
        place.push_str(&format!(" ({} is newer)", short(new)));
    }
    place
}

pub async fn factory_new(ctx: &Ctx, dir: &Path, name: Option<&str>) -> u8 {
    let abs = match std::path::absolute(dir) {
        Ok(p) => p,
        Err(e) => return ctx.fail(&format!("{}: {e}", dir.display())),
    };
    let name = match name {
        Some(n) => n.to_string(),
        None => match abs.file_name() {
            Some(n) => n.to_string_lossy().into_owned(),
            None => return ctx.fail("cannot tell the factory name from the directory; pass --name"),
        },
    };
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.new_factory(&abs.to_string_lossy(), &name).await {
        Ok(f) if ctx.json => outln!("{}", serde_json::to_string(&f).unwrap()),
        Ok(f) => outln!("created and added factory `{}` in {}", f.name, f.path),
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

pub async fn factory_rm(ctx: &Ctx, name: &str) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.remove_factory(name).await {
        Ok(f) if ctx.json => outln!("{}", serde_json::to_string(&f).unwrap()),
        Ok(f) => outln!("removed factory `{}`; its files stay in {}", f.name, f.path),
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

/// List what a task handed over, or save its files in `output`.
pub async fn deliverables(ctx: &Ctx, id: &str, output: Option<&Path>) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let task = match client.task(id).await {
        Ok(t) => t,
        Err(e) => return ctx.api_fail(&e),
    };
    if ctx.json {
        outln!("{}", serde_json::to_string(&task.deliverables).unwrap());
    } else if task.deliverables.is_empty() {
        eprintln!("task {} has delivered nothing", task.id.short());
    }
    let mut code = OK;
    for (i, d) in task.deliverables.iter().enumerate() {
        let Some(file) = &d.file else {
            if !ctx.json {
                outln!("{}  {}", d.title, d.url.as_deref().unwrap_or_default());
            }
            continue;
        };
        if !ctx.json {
            outln!("{}  {} ({})", d.title, file.name, size_text(file.size_bytes));
        }
        // Only the newest version of each is saved.
        let newer = task.deliverables[i + 1..].iter().any(|later| later.title == d.title);
        let Some(dir) = output.filter(|_| !newer) else {
            continue;
        };
        let to = dir.join(&file.name);
        let body = match client.deliverable(&task.id.to_string(), d.id).await {
            Ok(b) => b,
            Err(e) => return ctx.api_fail(&e),
        };
        let saved = std::fs::create_dir_all(dir)
            .and_then(|_| std::fs::File::create_new(&to))
            .and_then(|mut f| std::io::Write::write_all(&mut f, &body));
        match saved {
            Ok(()) => eprintln!("saved {}", to.display()),
            Err(e) => code = ctx.fail(&format!("could not save {}: {e}", to.display())),
        }
    }
    code
}

/// Show a factory's spending limits, after changing those given.
pub async fn factory_limits(ctx: &Ctx, name: &str, change: &ofr_types::ChangeSettings) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let settings = match *change == ofr_types::ChangeSettings::default() {
        true => client.factory_settings(name).await,
        false => client.change_settings(name, change).await,
    };
    let limit = |l: Option<f64>| l.map_or("no limit".into(), |usd| format!("${usd:.2}"));
    match settings {
        Ok(s) if ctx.json => outln!("{}", serde_json::to_string(&s).unwrap()),
        Ok(s) => {
            outln!("a task    {}", limit(s.settings.task_limit_usd));
            outln!(
                "a month   {}, ${:.2} spent in this one",
                limit(s.settings.month_limit_usd),
                s.month_spent_usd
            );
            outln!("a round   {}", limit(s.settings.round_limit_usd));
        }
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

/// `ofr factory tests`
pub async fn factory_tests(
    ctx: &Ctx,
    name: &str,
    visible: Option<&std::path::Path>,
    hidden: Option<&std::path::Path>,
) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let full = |dir: Option<&std::path::Path>| {
        dir.map(|d| {
            let dir = std::path::absolute(d).unwrap_or_else(|_| d.to_path_buf());
            (d != std::path::Path::new("none")).then(|| dir.to_string_lossy().into_owned())
        })
    };
    let change = ofr_types::ChangeSettings {
        visible_tests: full(visible),
        hidden_tests: full(hidden),
        ..Default::default()
    };
    let settings = match change == ofr_types::ChangeSettings::default() {
        true => client.factory_settings(name).await,
        false => client.change_settings(name, &change).await,
    };
    match settings {
        Ok(s) if ctx.json => outln!("{}", serde_json::to_string(&s).unwrap()),
        Ok(s) => {
            let folder = |f: Option<String>| f.unwrap_or_else(|| "none".into());
            outln!("visible   {}", folder(s.settings.visible_tests));
            outln!("hidden    {}", folder(s.settings.hidden_tests));
        }
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

/// `ofr factory rounds`: one line for each, tab-separated.
pub async fn factory_rounds(ctx: &Ctx, name: &str) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.rounds(name).await {
        Ok(list) if ctx.json => outln!("{}", serde_json::to_string(&list).unwrap()),
        Ok(list) if list.is_empty() => outln!("no improvement round yet"),
        Ok(list) => {
            for r in &list {
                outln!("{}", round_line(r));
            }
        }
        Err(e) => return ctx.api_fail(&e),
    }
    OK
}

fn round_line(r: &ofr_types::RoundView) -> String {
    let started = r.started_at.strftime("%Y-%m-%d %H:%M UTC");
    let comparison = match &r.comparison {
        None => "no comparison".to_string(),
        Some(c) => match (&c.result, &c.error) {
            (Some(x), _) => format!(
                "visible {} to {}, hidden {} to {}",
                x.current.visible_passes,
                x.changed.visible_passes,
                x.hidden.totals.current.passes,
                x.hidden.totals.changed.passes
            ),
            (None, Some(why)) => format!("no result: {why}"),
            (None, None) => {
                let done = c.runs.iter().filter(|r| r.passed.is_some()).count();
                format!("{done} of {} test runs done", c.runs.len())
            }
        },
    };
    let pull = r.pull_request.as_deref().unwrap_or("-");
    format!(
        "{}\t{}\t{started}\t${:.2}\t{comparison}\t{pull}",
        r.task.short(),
        r.state,
        r.spent_usd
    )
}

pub async fn factory_ls(ctx: &Ctx) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.factories().await {
        Ok(list) if ctx.json => {
            outln!("{}", serde_json::to_string(&list).unwrap());
            OK
        }
        Ok(list) => {
            if list.is_empty() {
                outln!("no factories; add one with `ofr factory add DIR`");
            }
            for f in &list {
                outln!("{}", factory_line(f));
            }
            OK
        }
        Err(e) => ctx.api_fail(&e),
    }
}

/// One line of `ofr factory ls`: name, path, worker count and whether the
/// factory has a blueprint, tab-separated.
fn factory_line(f: &FactoryView) -> String {
    let blueprint = if f.has_blueprint { "blueprint" } else { "no blueprint" };
    format!(
        "{}\t{}\t{} workers\t{}",
        f.name,
        factory_place(f),
        f.workers.len(),
        blueprint
    )
}

/// Stream a task's activity until its root run ends. Ctrl-C detaches. In a
/// terminal, an open gate or question is answered by typing a line.
async fn follow(ctx: &Ctx, client: &Client, task: &TaskView) -> u8 {
    let root = task.runs.first().map(|r| r.id);
    let short = task.id.short();
    let query = ActivityQuery {
        task: Some(task.id.to_string()),
        ..Default::default()
    };
    let mut stream = match client.activity(&query).await {
        Ok(s) => Box::pin(s),
        Err(e) => return ctx.api_fail(&e),
    };
    let mut printer = Printer::new(ctx.json, short.clone());
    let interactive = !ctx.json && std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
    let mut input = tokio::io::BufReader::new(tokio::io::stdin()).lines();
    let mut open: Vec<QuestionView> = vec![];
    let detach = tokio::signal::ctrl_c();
    tokio::pin!(detach);
    loop {
        tokio::select! {
            item = stream.next() => match item {
                Some(Ok(a)) => {
                    printer.print(&a);
                    match &a.kind {
                        ActivityKind::GateOpened { question, stage, gate, prompt, .. } => {
                            open.push(question_of(&a, *question, stage, Some(gate), prompt));
                        }
                        ActivityKind::DecisionAsked { question, stage, prompt } => {
                            open.push(question_of(&a, *question, stage, None, prompt));
                        }
                        ActivityKind::RetryAsked { question, stage, reason } => {
                            let mut q = question_of(&a, *question, stage, None, reason);
                            q.kind = QuestionKind::Retry;
                            open.push(q);
                        }
                        ActivityKind::LimitReached { question, stage, reason, .. } => {
                            let mut q = question_of(&a, *question, stage, None, reason);
                            q.kind = QuestionKind::Limit;
                            open.push(q);
                        }
                        ActivityKind::YourTurn { question, message } => {
                            let mut q = question_of(&a, *question, "", None, message);
                            q.kind = QuestionKind::Reply;
                            open.push(q);
                        }
                        ActivityKind::Answered { question, .. } => open.retain(|q| q.id != *question),
                        ActivityKind::UserMessage { queued: false, .. } | ActivityKind::ConversationEnded { .. } => {
                            open.retain(|q| q.kind != QuestionKind::Reply);
                        }
                        ActivityKind::RunState { state, .. } if a.run == root && state.is_final() => {
                            return if *state == RunState::Succeeded { OK } else { NOT_OK };
                        }
                        _ => {}
                    }
                    if interactive && !open.is_empty() && matches!(a.kind, ActivityKind::GateOpened { .. } | ActivityKind::DecisionAsked { .. } | ActivityKind::RetryAsked { .. } | ActivityKind::LimitReached { .. }) {
                        eprintln!("type the answer to {} and press Enter:", describe(&open[0]));
                    }
                    if interactive && matches!(a.kind, ActivityKind::YourTurn { .. }) {
                        eprintln!("your turn: type your message and press Enter (`ofr end {short}` ends the task)");
                    }
                }
                Some(Err(e)) => return ctx.fail(&e.to_string()),
                None => return ctx.fail("ofrd closed the activity stream"),
            },
            line = input.next_line(), if interactive && !open.is_empty() => {
                let Ok(Some(line)) = line else { continue };
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }
                let sent = if open[0].kind == QuestionKind::Reply {
                    let body = ofr_types::SendMessage { text: line.to_string(), by: answerer(None) };
                    client.send_message(&task.id.to_string(), &body).await.map(|_| ())
                } else {
                    post_answer(client, &task.id.to_string(), &open[0], line, None).await.map(|_| ())
                };
                if let Err(e) = sent {
                    eprintln!("error: {e}");
                }
            }
            _ = &mut detach => {
                if !ctx.json {
                    eprintln!(
                        "\ndetached; ofrd keeps running task {short}. Follow it again with `ofr attach {short}`, \
                         or stop it with `ofr cancel {short}`."
                    );
                }
                return OK;
            }
        }
    }
}

fn question_of(
    a: &Activity,
    id: ofr_types::QuestionId,
    stage: &str,
    gate: Option<&String>,
    prompt: &str,
) -> QuestionView {
    QuestionView {
        id,
        task: a.task,
        run: a.run.unwrap_or_default(),
        kind: if gate.is_some() {
            QuestionKind::Gate
        } else {
            QuestionKind::Decision
        },
        stage: stage.to_string(),
        gate: gate.cloned(),
        prompt: prompt.to_string(),
        outputs: None,
        note: None,
        limit: None,
        proposal: None,
        opened_at: a.time,
        answers: vec![],
        answer: None,
        choice: None,
        answered_by: None,
        answered_at: None,
    }
}

/// Prints activity: readable lines by default, the stream's JSON with `--json`.
struct Printer {
    json: bool,
    color: bool,
    workers: HashMap<RunId, String>,
    /// Each subagent's description, by its id.
    agents: HashMap<String, String>,
    /// The task's short id, for the commands it prints.
    task: String,
}

impl Printer {
    fn new(json: bool, task: String) -> Self {
        let color = std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none();
        Self {
            json,
            color,
            workers: HashMap::new(),
            agents: HashMap::new(),
            task,
        }
    }

    fn dim(&self, s: &str) -> String {
        if self.color {
            format!("\x1b[2m{s}\x1b[0m")
        } else {
            s.to_string()
        }
    }

    fn bold(&self, s: &str) -> String {
        if self.color {
            format!("\x1b[1m{s}\x1b[0m")
        } else {
            s.to_string()
        }
    }

    fn print(&mut self, a: &Activity) {
        if self.json {
            outln!("{}", serde_json::to_string(a).unwrap());
            return;
        }
        if let ActivityKind::RunState { worker, .. } = &a.kind
            && let Some(run) = a.run
        {
            self.workers.insert(run, worker.clone());
        }
        if let ActivityKind::Subagent {
            id,
            description: Some(d),
            ..
        } = &a.kind
        {
            self.agents.insert(id.clone(), d.clone());
        }
        // A subagent's progress is for the control centre, not the terminal.
        if matches!(&a.kind, ActivityKind::Subagent { status, activity: Some(_), .. } if status == "running") {
            return;
        }
        let agent = match &a.kind {
            ActivityKind::Message { agent, .. }
            | ActivityKind::ToolCall { agent, .. }
            | ActivityKind::ToolResult { agent, .. } => agent.as_ref(),
            _ => None,
        }
        .map(|id| self.agents.get(id).cloned().unwrap_or_else(|| "subagent".into()));
        let who = a
            .run
            .and_then(|r| self.workers.get(&r).cloned())
            .map(|w| match &agent {
                Some(d) => format!("{w} › {}", clip_line(d, 40)),
                None => w,
            })
            .map(|w| self.dim(&format!("[{w}]")))
            .unwrap_or_default();
        let line = match &a.kind {
            ActivityKind::TaskSubmitted { target, trigger, .. } => {
                let mut s = format!("task {} started for {target}", self.bold(&a.task.short()));
                if let Some(t) = trigger {
                    s.push_str(&format!(" by {t}"));
                }
                s
            }
            ActivityKind::RunState {
                state, reason, parent, ..
            } => {
                let mut s = self.bold(state.as_str());
                if *state == RunState::Inprogress && parent.is_some() {
                    s.push_str(" (child run)");
                }
                if let Some(r) = reason {
                    s.push_str(&format!(": {r}"));
                }
                s
            }
            ActivityKind::TaskRecovered => self.dim("ofrd restarted; the task carries on from where it was waiting"),
            ActivityKind::SandboxReady { runner, image } => format!("sandbox ready: runner {runner} ({image})"),
            ActivityKind::RepoCheckedOut { repo, path, commit } => {
                format!("checked out {repo} at {commit} {}", self.dim(&format!("({path})")))
            }
            ActivityKind::SetupCommand {
                command,
                exit_code,
                output,
            } => {
                let mut s = format!("$ {command}  {}", self.dim(&format!("(exit {exit_code})")));
                if *exit_code != 0 && !output.is_empty() {
                    s.push('\n');
                    s.push_str(output);
                }
                s
            }
            ActivityKind::Notice { message } => format!("note: {message}"),
            ActivityKind::EgressBlocked { host } => {
                format!(
                    "egress blocked: {host} {}",
                    self.dim("(not in the run's networkPolicy)")
                )
            }
            ActivityKind::StageStarted {
                stage,
                worker,
                execution,
                ..
            } => {
                let how = match execution.as_str() {
                    "inline" => "inline".to_string(),
                    "scope" => format!("nested scope, driven by {worker}"),
                    _ => format!("child run of {worker}"),
                };
                format!(
                    "{} {}",
                    self.bold(&format!("stage {stage}")),
                    self.dim(&format!("({how})"))
                )
            }
            ActivityKind::StageFinished { stage, to, .. } => self.dim(&format!("{stage} → {to}")),
            ActivityKind::GateOpened {
                stage,
                gate,
                prompt,
                outputs,
                note,
                ..
            } => {
                let mut s = format!(
                    "{} {}",
                    self.bold(&format!("gate {gate} open at {stage}:")),
                    prompt.trim()
                );
                if let Some(n) = note {
                    s.push_str(&format!("\nnote: {}", n.trim()));
                }
                s.push_str(&format!("\nexpects: {}", outputs.trim()));
                s.push_str(&format!(
                    "\nanswer with: ofr answer {} --stage {stage} --gate {gate} \"<answer>\"",
                    self.task
                ));
                s
            }
            ActivityKind::DecisionAsked { stage, prompt, .. } => format!(
                "{} {}\nanswer with: ofr answer {} --stage {stage} \"<answer>\"",
                self.bold(&format!("question at {stage}:")),
                prompt.trim(),
                self.task
            ),
            ActivityKind::RetryAsked { reason, .. } => format!(
                "{} {}\ngo on or end it with: ofr answer {} {RETRY} (or {STOP})",
                self.bold("the work was cut off:"),
                reason.trim(),
                self.task
            ),
            ActivityKind::Delivered { deliverable: d } => format!(
                "{} {} {}",
                self.bold("delivered:"),
                d.title,
                self.dim(&match (&d.url, &d.file) {
                    (Some(url), _) => url.clone(),
                    (_, Some(f)) => format!("({}, {})", f.name, size_text(f.size_bytes)),
                    _ => String::new(),
                })
            ),
            ActivityKind::LimitReached { reason, .. } => format!(
                "{} {}\nset a new limit in dollars and go on, or end it: ofr answer {} \"{RAISE} 20\" (or {STOP})",
                self.bold("a spending limit is reached:"),
                reason.trim(),
                self.task
            ),
            ActivityKind::YourTurn { .. } => self.bold("your turn"),
            ActivityKind::UserMessage { text, by, queued } => format!(
                "{}{}: {}",
                self.bold(&format!("message from {}", by.as_deref().unwrap_or("you"))),
                if *queued {
                    self.dim(" (for the foreman's next turn)")
                } else {
                    String::new()
                },
                text.trim()
            ),
            ActivityKind::ConversationEnded { by, summary } => {
                let who = match by.as_str() {
                    "foreman" => "the foreman ended the task".to_string(),
                    "idle" => "nobody wrote for too long, so the task ended".to_string(),
                    b => format!("{b} ended the task"),
                };
                match summary {
                    Some(s) => format!("{}: {}", self.bold(&who), s.trim()),
                    None => self.bold(&who),
                }
            }
            ActivityKind::ScoreRecorded {
                scorer,
                unit,
                label,
                score,
                passed,
                reasoning,
            } => {
                let verdict = if *passed { "passed" } else { "failed" };
                let mut s = format!(
                    "{} {label} {}",
                    self.bold(&format!("score {scorer} for {unit}:")),
                    self.dim(&format!("({score}, {verdict})"))
                );
                if !reasoning.is_empty() {
                    s.push('\n');
                    s.push_str(reasoning.trim());
                }
                s
            }
            ActivityKind::ScoringFailed { scorer, unit, error } => {
                format!(
                    "{} {error}",
                    self.bold(&format!("scorer {scorer} could not judge {unit}:"))
                )
            }
            ActivityKind::Answered { gate, answer, by, .. } => format!(
                "answered{}{}: {}",
                gate.as_ref().map(|g| format!(" gate {g}")).unwrap_or_default(),
                by.as_ref().map(|b| format!(" by {b}")).unwrap_or_default(),
                answer.trim()
            ),
            ActivityKind::HarnessStarted { harness, model, .. } => {
                format!(
                    "{harness} started{}",
                    model.as_ref().map(|m| format!(" with {m}")).unwrap_or_default()
                )
            }
            ActivityKind::Message { text, .. } => text.trim().to_string(),
            ActivityKind::Subagent {
                id, status, summary, ..
            } => {
                let name = self.agents.get(id).cloned().unwrap_or_else(|| "a subagent".into());
                match status.as_str() {
                    "running" => self.dim(&format!("subagent started: {name}")),
                    "completed" => format!(
                        "{} {}",
                        self.bold(&format!("subagent done: {name}")),
                        clip_line(summary.as_deref().unwrap_or_default(), 300)
                    ),
                    other => self.bold(&format!("subagent {other}: {name}")),
                }
            }
            ActivityKind::ToolCall { name, input, .. } => {
                let input = input.to_string();
                self.dim(&format!("→ {name} {}", clip_line(&input, 160)))
            }
            ActivityKind::ToolResult { output, is_error, .. } => {
                let mark = if *is_error { "✗" } else { "←" };
                self.dim(&format!("{mark} {}", clip_line(output, 160)))
            }
            ActivityKind::Result {
                cost_usd,
                turns,
                duration_ms,
                is_error,
                unprompted,
                ..
            } => {
                let mut parts = vec![];
                if let Some(c) = cost_usd {
                    parts.push(format!("${c:.4}"));
                }
                if let Some(t) = turns {
                    parts.push(format!("{t} turns"));
                }
                if let Some(d) = duration_ms {
                    parts.push(format!("{:.1}s", *d as f64 / 1000.0));
                }
                format!(
                    "{} {}",
                    if *is_error {
                        "turn ended with an error"
                    } else if *unprompted {
                        "turn done (started by itself)"
                    } else {
                        "turn done"
                    },
                    self.dim(&parts.join(", "))
                )
            }
        };
        if who.is_empty() {
            outln!("{line}");
        } else {
            for (i, l) in line.lines().enumerate() {
                if i == 0 {
                    outln!("{who} {l}");
                } else {
                    outln!(
                        "{} {l}",
                        " ".repeat(self.workers.get(&a.run.unwrap()).map_or(0, |w| w.len() + 2))
                    );
                }
            }
        }
    }
}

/// `ofr score`: judge a task, or one of its runs, now.
pub async fn score(ctx: &Ctx, id: &str, run: Option<&str>, scorer: Option<&str>) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    let body = ofr_types::ScoreRequest {
        run: run.map(String::from),
        scorer: scorer.map(String::from),
    };
    match client.score(id, &body).await {
        Ok(list) if ctx.json => {
            outln!("{}", serde_json::to_string(&list).unwrap());
            OK
        }
        Ok(list) => {
            for s in &list {
                outln!("judging {} with {}", s.unit, s.scorer);
            }
            if let Some(s) = list.first() {
                outln!("see the results with `ofr scores --task {}`", s.task.short());
            }
            OK
        }
        Err(e) => ctx.api_fail(&e),
    }
}

/// `ofr scores`: a task's scores, or a factory's latest.
pub async fn scores(
    ctx: &Ctx,
    task: Option<&str>,
    factory: Option<&str>,
    dir: Option<&Path>,
    scorer: Option<&str>,
    failing: bool,
    limit: usize,
) -> u8 {
    let result = match task {
        Some(t) => match connect(ctx).await {
            Ok(client) => client.task_scores(t).await.map(|mut l| {
                l.retain(|s| scorer.is_none_or(|n| s.scorer == n) && (!failing || s.passed == Some(false)));
                l
            }),
            Err(e) => return ctx.fail(&e),
        },
        None => {
            let (client, name) = match client_and_factory(ctx, factory, dir).await {
                Ok(x) => x,
                Err(code) => return code,
            };
            client.factory_scores(&name, scorer, failing, limit).await
        }
    };
    match result {
        Ok(list) if ctx.json => {
            outln!("{}", serde_json::to_string(&list).unwrap());
            OK
        }
        Ok(list) => {
            if list.is_empty() {
                outln!("no scores");
            }
            for s in &list {
                outln!("{}", score_line(s));
            }
            OK
        }
        Err(e) => ctx.api_fail(&e),
    }
}

/// One line of `ofr scores`: task, when, scorer, what it judged, and the
/// verdict, tab-separated.
fn score_line(s: &ofr_types::ScoreView) -> String {
    let when = s.created_at.strftime("%Y-%m-%d %H:%M:%S");
    let verdict = match s.status {
        ofr_types::ScoreStatus::Pending => "judging".to_string(),
        ofr_types::ScoreStatus::Error => format!("error: {}", clip_line(s.error.as_deref().unwrap_or(""), 80)),
        ofr_types::ScoreStatus::Done => format!(
            "{} {} ({}){}",
            if s.passed == Some(true) { "PASS" } else { "FAIL" },
            s.label.as_deref().unwrap_or(""),
            s.score.map(|x| x.to_string()).unwrap_or_default(),
            s.reasoning
                .as_deref()
                .map(|r| format!(": {}", clip_line(r, 80)))
                .unwrap_or_default()
        ),
    };
    format!("{}\t{when}\t{}\t{}\t{verdict}", s.task.short(), s.scorer, s.unit)
}

pub(crate) fn clip_line(s: &str, max: usize) -> String {
    let first = s.lines().next().unwrap_or_default();
    let more = s.lines().nth(1).is_some();
    let mut out: String = first.chars().take(max).collect();
    if more || first.chars().count() > max {
        out.push('…');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn answers_record_who_gave_them() {
        assert_eq!(
            answerer(Some("claude for vishnu")).as_deref(),
            Some("claude for vishnu")
        );
        // A blank --by falls back to the user name, like no --by at all.
        assert_eq!(answerer(Some("  ")), answerer(None));
    }

    fn factory(has_blueprint: bool) -> FactoryView {
        FactoryView {
            name: "demo".into(),
            path: "/srv/demo".into(),
            description: None,
            workers: vec!["foreman".into(), "coder".into()],
            foreman: "foreman".into(),
            has_blueprint,
            added_at: jiff::Timestamp::now(),
            github: None,
            commit: None,
            tree: None,
        }
    }

    #[test]
    fn ps_size_sums_a_tasks_sandboxes_and_says_which_sleep() {
        let task = ofr_types::TaskId::new();
        let sandbox = |running, gb: u64| ofr_types::SandboxView {
            id: "c".into(),
            task,
            run: ofr_types::RunId::new(),
            running,
            size_bytes: Some(gb * 1024 * 1024 * 1024),
        };
        assert_eq!(sandbox_column(task, &[]), "no sandbox");
        assert_eq!(sandbox_column(task, &[sandbox(true, 2)]), "2.0 GB in 1 sandbox (awake)");
        assert_eq!(
            sandbox_column(task, &[sandbox(false, 6), sandbox(false, 1)]),
            "7.0 GB in 2 sandboxes (asleep)"
        );
        assert_eq!(
            sandbox_column(task, &[sandbox(true, 1), sandbox(false, 1)]),
            "2.0 GB in 2 sandboxes (1 of 2 awake)"
        );
        assert_eq!(size_text(300 * 1024 * 1024), "300 MB");
    }

    #[test]
    fn task_line_shows_state_stage_and_prompt() {
        let mut t = TaskView {
            id: ofr_types::TaskId::new(),
            factory: "ofr-dev".into(),
            target: Target {
                worker: None,
                stage: Some("triage".into()),
            },
            prompt: "Fix the flaky test\nwith details".into(),
            state: RunState::Blocked,
            created_at: "2026-12-14T12:00:00Z".parse().unwrap(),
            finished_at: None,
            runs: vec![],
            stage: Some("review".into()),
            stage_display: Some("Review".into()),
            questions: vec![],
            trigger: None,
            trial: None,
            sealed: false,
            is_try: false,
            labels: Default::default(),
            repos: vec![],
            factory_commit: None,
            cost_usd: None,
            deliverables: vec![],
            limit_usd: None,
        };
        let short = t.id.short();
        assert_eq!(
            task_line(&t),
            format!("{short}\t2026-12-14 12:00:00\tofr-dev\tBLOCKED at Review\tstage triage\tFix the flaky test…")
        );
        t.state = RunState::Succeeded;
        assert!(task_line(&t).contains("\tSUCCEEDED\t"));
    }

    #[test]
    fn factory_line_shows_blueprint() {
        assert_eq!(factory_line(&factory(true)), "demo\t/srv/demo\t2 workers\tblueprint");
        assert_eq!(
            factory_line(&factory(false)),
            "demo\t/srv/demo\t2 workers\tno blueprint"
        );
    }
}

#[cfg(test)]
mod identity_tests {
    #[test]
    fn prints_aws_and_gcp_setup() {
        let id = ofr_types::IdentityView {
            issuer: Some("https://ofr.example.com/oidc".into()),
            jwks: serde_json::json!({"keys": []}),
            subjects: vec!["factory:f:worker:deploy".into()],
            aws_role_arn: Some("arn:aws:iam::123456789012:role/deploy".into()),
            gcp_audience: Some(
                "//iam.googleapis.com/projects/42/locations/global/workloadIdentityPools/pool/providers/prov".into(),
            ),
        };
        let text = super::identity_text("f", &id);
        assert!(text.starts_with("issuer: https://ofr.example.com/oidc\n"));
        assert!(text.contains("arn:aws:iam::123456789012:oidc-provider/ofr.example.com/oidc"));
        assert!(text.contains("\"ofr.example.com/oidc:sub\": \"factory:f:worker:*\""));
        assert!(text.contains("create-oidc prov"));
        assert!(text.contains("--project=42 --location=global --workload-identity-pool=pool"));
    }
}
