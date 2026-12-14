//! Commands that go through ofrd: `run`, `attach`, `cancel` and `factory`.
//!
//! Each is one or two `/v1` calls through ofr-client. When nothing answers on
//! the socket, ofr starts a per-user ofrd in the background, like Gradle or Bazel.

use std::collections::HashMap;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::time::Duration;

use futures::StreamExt;
use ofr_client::{ActivityQuery, Client, Error};
use ofr_types::{Activity, ActivityKind, FactoryView, RunId, RunState, SubmitTask, Target, TaskView};
use serde_json::json;

pub const OK: u8 = 0;
pub const NOT_OK: u8 = 1;
pub const COULD_NOT: u8 = 2;

pub struct Ctx {
    pub socket: PathBuf,
    pub json: bool,
}

impl Ctx {
    fn client(&self) -> Client {
        Client::new(&self.socket)
    }

    fn fail(&self, message: &str) -> u8 {
        if self.json {
            println!("{}", json!({"error": message}));
        } else {
            eprintln!("error: {message}");
        }
        COULD_NOT
    }

    fn api_fail(&self, e: &Error) -> u8 {
        if let Error::Api { body, .. } = e
            && !body.diagnostics.is_empty()
        {
            if self.json {
                println!("{}", json!({"error": body.error, "diagnostics": body.diagnostics}));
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

/// A client whose ofrd is running, starting one when none answers.
async fn connect(ctx: &Ctx) -> Result<Client, String> {
    let client = ctx.client();
    match client.version().await {
        Ok(_) => return Ok(client),
        Err(Error::Unavailable { .. }) => {}
        Err(e) => return Err(e.to_string()),
    }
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
        .arg(&ctx.socket)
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
    };
    let task = match client.submit(&name, &request).await {
        Ok(t) => t,
        Err(e) => return ctx.api_fail(&e),
    };
    if args.detach {
        if ctx.json {
            println!("{}", serde_json::to_string(&task).unwrap());
        } else {
            println!("{}", task.id.short());
        }
        return OK;
    }
    follow(ctx, &client, &task).await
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

pub async fn cancel(ctx: &Ctx, id: &str) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.cancel(id).await {
        Ok(task) => {
            if ctx.json {
                println!("{}", serde_json::to_string(&task).unwrap());
            } else {
                println!("cancelling task {}", task.id.short());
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
                Ok(f) if ctx.json => println!("{}", serde_json::to_string(&f).unwrap()),
                Ok(f) => println!("added factory `{}` from {}", f.name, f.path),
                Err(e) => return ctx.api_fail(&e),
            }
            OK
        }
        Err(e) => ctx.api_fail(&e),
    }
}

pub async fn factory_ls(ctx: &Ctx) -> u8 {
    let client = match connect(ctx).await {
        Ok(c) => c,
        Err(e) => return ctx.fail(&e),
    };
    match client.factories().await {
        Ok(list) if ctx.json => {
            println!("{}", serde_json::to_string(&list).unwrap());
            OK
        }
        Ok(list) => {
            if list.is_empty() {
                println!("no factories; add one with `ofr factory add DIR`");
            }
            for f in &list {
                println!("{}", factory_line(f));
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
    format!("{}\t{}\t{} workers\t{}", f.name, f.path, f.workers.len(), blueprint)
}

/// Stream a task's activity until its root run ends. Ctrl-C detaches.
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
    let mut printer = Printer::new(ctx.json);
    let detach = tokio::signal::ctrl_c();
    tokio::pin!(detach);
    loop {
        tokio::select! {
            item = stream.next() => match item {
                Some(Ok(a)) => {
                    printer.print(&a);
                    if let ActivityKind::RunState { state, .. } = &a.kind
                        && a.run == root
                        && state.is_final()
                    {
                        return if *state == RunState::Succeeded { OK } else { NOT_OK };
                    }
                }
                Some(Err(e)) => return ctx.fail(&e.to_string()),
                None => return ctx.fail("ofrd closed the activity stream"),
            },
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

/// Prints activity: readable lines by default, the stream's JSON with `--json`.
struct Printer {
    json: bool,
    color: bool,
    workers: HashMap<RunId, String>,
}

impl Printer {
    fn new(json: bool) -> Self {
        let color = std::io::stdout().is_terminal() && std::env::var_os("NO_COLOR").is_none();
        Self {
            json,
            color,
            workers: HashMap::new(),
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
            println!("{}", serde_json::to_string(a).unwrap());
            return;
        }
        if let ActivityKind::RunState { worker, .. } = &a.kind
            && let Some(run) = a.run
        {
            self.workers.insert(run, worker.clone());
        }
        let who = a
            .run
            .and_then(|r| self.workers.get(&r).cloned())
            .map(|w| self.dim(&format!("[{w}]")))
            .unwrap_or_default();
        let line = match &a.kind {
            ActivityKind::TaskSubmitted { target, .. } => {
                format!("task {} started for {target}", self.bold(&a.task.short()))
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
            ActivityKind::SandboxReady { runner, image } => format!("sandbox ready: runner {runner} ({image})"),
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
            ActivityKind::HarnessStarted { harness, model, .. } => {
                format!(
                    "{harness} started{}",
                    model.as_ref().map(|m| format!(" with {m}")).unwrap_or_default()
                )
            }
            ActivityKind::Message { text } => text.trim().to_string(),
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
                    } else {
                        "turn done"
                    },
                    self.dim(&parts.join(", "))
                )
            }
        };
        if who.is_empty() {
            println!("{line}");
        } else {
            for (i, l) in line.lines().enumerate() {
                if i == 0 {
                    println!("{who} {l}");
                } else {
                    println!(
                        "{} {l}",
                        " ".repeat(self.workers.get(&a.run.unwrap()).map_or(0, |w| w.len() + 2))
                    );
                }
            }
        }
    }
}

fn clip_line(s: &str, max: usize) -> String {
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

    fn factory(has_blueprint: bool) -> FactoryView {
        FactoryView {
            name: "demo".into(),
            path: "/srv/demo".into(),
            description: None,
            workers: vec!["foreman".into(), "coder".into()],
            foreman: "foreman".into(),
            has_blueprint,
            added_at: jiff::Timestamp::now(),
        }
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
