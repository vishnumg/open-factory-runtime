//! Sealed tasks: what they do reaches no forge (ofr's choice, for test runs).
//!
//! A sealed task's repositories are private copies in a folder every sandbox
//! of the task shares, each with only the commit the task starts from and what
//! came before it. Pushes go there, and `gh` is a stand-in that keeps pull
//! requests in a file next to them. The runs get the harness's login, and of
//! the factory's secrets only those a worker names in `x-test-secrets`; the
//! token of a code forge never. A try gets those a person chose instead.
//!
//! A sealed run still reaches the internet, within its `networkPolicy`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Read;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use anyhow::Context;
use ofr_ofs::RunSpec;
use ofr_ofs::model::AuthSource;
use ofr_types::{ActivityKind, SealedPullRequest, TaskId};
use rustix::fs::OFlags;
use serde::{Deserialize, Serialize};

use crate::Adapters;
use crate::adapters::{AgentUser, ExecOptions, Forge, Mount, Sandbox};
use crate::journal::Recovery;
use crate::runtime::{Inner, Runtime, RuntimeError, Stop, TaskCtx, tail};

/// The shared folder, in the task's sandboxes.
const PLACE: &str = "/ofr/sealed";

/// The stand-in for `gh`.
const GH: &str = include_str!("sealed/gh.py");

/// The most ofr reads of what the stand-in keeps.
const MOST: u64 = 20 * 1024 * 1024;

/// Copies `$ADDRESS`, up to `$COMMIT` or its default branch, to `$1`. The
/// whole clone stays in this sandbox, and goes: later work would give away
/// what a test asks for.
const COPY: &str = r#"set -e
place="$1"
[ -d "$place" ] && exit 0
umask 000
all=$(mktemp -d)
trap 'rm -rf "$all"' EXIT
git clone -q --bare -- "$ADDRESS" "$all/all.git"
cd "$all/all.git"
branch=$(git symbolic-ref --short HEAD)
if [ -n "$COMMIT" ]; then
  git cat-file -e "$COMMIT^{commit}" 2>/dev/null || git fetch -q origin "$COMMIT"
fi
commit=$(git rev-parse --verify "${COMMIT:-HEAD}^{commit}")
git update-ref refs/heads/ofr-start "$commit"
new="$place.new"
rm -rf "$new"
mkdir -p "$new"
git init -q --bare "$new"
cd "$new"
git config core.sharedRepository 0777
git -c safe.directory='*' fetch -q --no-tags "file://$all/all.git" "refs/heads/ofr-start:refs/heads/$branch"
git symbolic-ref HEAD "refs/heads/$branch"
rm -f FETCH_HEAD
printf '#!/bin/sh\nexec /usr/local/bin/gh refresh\n' > hooks/post-receive
chmod -R a+rwX "$new"
chmod a+x hooks/post-receive
mv "$new" "$place"
"#;

/// What the runs of a sealed task may have beside the harness's own login.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Seal {
    /// Secrets by worker.
    secrets: BTreeMap<String, BTreeSet<String>>,
    /// Secrets that log a harness in or pull a runner's image.
    logins: BTreeSet<String>,
    /// The task tries a factory that is not added (see `tries`).
    #[serde(default, rename = "try")]
    pub is_try: bool,
}

/// Secrets no sealed run gets: they open a code forge.
fn never(forges: &HashMap<String, Arc<dyn Forge>>) -> BTreeSet<&str> {
    let tokens = forges.values().filter_map(|f| f.token_secret());
    tokens.chain(["GITHUB_TOKEN", "GH_TOKEN"]).collect()
}

impl Seal {
    /// What `factory` allows. For a changed version of a factory this is the
    /// one in use, so that a change cannot ask for more.
    pub fn of(factory: &ofr_ofs::Factory, forges: &HashMap<String, Arc<dyn Forge>>) -> Self {
        let never = never(forges);
        let mut specs = vec![];
        for worker in factory.workers.keys() {
            specs.push(factory.worker_run_spec(worker));
            for (suite, s) in &factory.suites {
                let configured = s.file.configurations.iter();
                specs.extend(configured.map(|c| factory.configured_run_spec(worker, suite, &c.name)));
            }
        }
        specs.extend(factory.scorers.keys().map(|s| factory.scorer_run_spec(s)));
        specs.extend(factory.suites.keys().map(|s| factory.correctness_run_spec(s, "")));
        let logins = specs.iter().flat_map(|s| login(s).into_iter().chain(registry(s)));
        Self {
            secrets: factory
                .workers
                .iter()
                .map(|(name, w)| {
                    let names = w.file.test_secrets().unwrap_or_default();
                    (
                        name.clone(),
                        names.into_iter().filter(|n| !never.contains(n.as_str())).collect(),
                    )
                })
                .collect(),
            logins: logins.filter(|n| !never.contains(n.as_str())).collect(),
            is_try: false,
        }
    }

    /// The seal of a try: the secrets a person chose for it, and no others.
    /// What the factory itself says it may have in tests counts for nothing.
    pub fn for_try(factory: &ofr_ofs::Factory, a: &Adapters, chosen: &BTreeSet<String>) -> Result<Self, String> {
        let never = never(&a.forges);
        if let Some(name) = chosen.iter().find(|n| never.contains(n.as_str())) {
            return Err(format!(
                "a try never gets `{name}`: nothing it does may reach a code forge"
            ));
        }
        let workers: Vec<RunSpec> = factory.workers.keys().map(|w| factory.worker_run_spec(w)).collect();
        let judges: Vec<RunSpec> = factory.scorers.keys().map(|s| factory.scorer_run_spec(s)).collect();
        let mut logins = BTreeSet::new();
        for spec in workers.iter().chain(&judges) {
            let own = a.harnesses.get(&spec.harness.kind);
            let own = own.map(|h| h.login_secrets(&spec.harness)).unwrap_or_default();
            // A factory could name any secret as its login.
            for name in login(spec).into_iter().chain(registry(spec)) {
                if !own.contains(&name) && !chosen.contains(&name) {
                    return Err(format!(
                        "this factory logs in with the secret `{name}`, which this try may not have: allow it, or change the factory"
                    ));
                }
                logins.insert(name);
            }
        }
        let known = |n: &&String| !logins.contains(*n) && !workers.iter().any(|w| w.secrets.contains(*n));
        if let Some(name) = chosen.iter().find(known) {
            return Err(format!("this factory does not use a secret `{name}`"));
        }
        let workers = factory.workers.keys().map(|w| (w.clone(), chosen.clone()));
        Ok(Self {
            secrets: workers.collect(),
            logins,
            is_try: true,
        })
    }

    /// The seal for a changed version of the factory this one is for: a worker
    /// gets what its own `x-test-secrets` names, but nothing that no worker
    /// gets now, so a change cannot ask for more.
    pub fn for_change(&self, changed: &ofr_ofs::Factory) -> Self {
        let now: BTreeSet<&String> = self.secrets.values().flatten().collect();
        let names = |w: &ofr_ofs::Worker| {
            let own = w.file.test_secrets().unwrap_or_default().into_iter();
            own.filter(|n| now.contains(n)).collect()
        };
        Self {
            secrets: changed
                .workers
                .iter()
                .map(|(name, w)| (name.clone(), names(w)))
                .collect(),
            logins: self.logins.clone(),
            is_try: self.is_try,
        }
    }

    /// The run spec without what a sealed run does not get, and a line about each.
    fn apply(&self, spec: &RunSpec) -> Result<(RunSpec, Vec<String>), String> {
        let mut spec = spec.clone();
        for name in login(&spec).into_iter().chain(registry(&spec)) {
            if !self.logins.contains(&name) {
                return Err(format!(
                    "a sealed run does not get the secret `{name}`, which this factory uses to log in, \
                     because the version in use does not"
                ));
            }
        }
        let mut left_out = vec![];
        let none = BTreeSet::new();
        let allowed = self.secrets.get(&spec.worker).unwrap_or(&none);
        let withheld: BTreeSet<String> = spec.secrets.iter().filter(|s| !allowed.contains(*s)).cloned().collect();
        spec.secrets.retain(|s| allowed.contains(s));
        for name in &withheld {
            left_out.push(format!("a sealed run does not get the secret `{name}`"));
        }
        spec.mcp_servers.retain(|server, entry| {
            let entry = entry.to_string();
            let needs = withheld.iter().find(|s| entry.contains(&format!("${{{s}}}")));
            if let Some(secret) = needs {
                left_out.push(format!(
                    "a sealed run does not get the MCP server `{server}`, which needs `{secret}`"
                ));
            }
            needs.is_none()
        });
        if spec.cloud_providers.take().is_some() {
            left_out.push("a sealed run gets no cloud identity".into());
        }
        Ok((spec, left_out))
    }
}

/// The secret a run's harness logs in with, when the factory names one.
fn login(spec: &RunSpec) -> Option<String> {
    let auth = spec.harness.auth.as_ref()?;
    (auth.source == AuthSource::Secret).then(|| auth.secret_name.clone().unwrap_or_default())
}

/// The secret a run's image is pulled with.
fn registry(spec: &RunSpec) -> Option<String> {
    let linux = spec.runner.as_ref()?.spec.platform.as_ref()?.linux.as_ref()?;
    linux.registry_credential_secret_name.clone()
}

/// The spec a run of the task opens with, and what a sealed one goes without.
pub(crate) fn spec(ctx: &TaskCtx, spec: &RunSpec) -> Result<(RunSpec, Vec<String>), Stop> {
    match &ctx.sealed {
        None => Ok((spec.clone(), vec![])),
        Some(seal) => seal.apply(spec).map_err(Stop::error),
    }
}

fn dir(inner: &Inner, task: TaskId) -> PathBuf {
    let sealed = inner.adapters.store.blob_dir().join("sealed");
    sealed.join(task.to_string())
}

/// The folder the task's sandboxes share, made when it is not there.
pub(crate) fn mount(inner: &Inner, ctx: &TaskCtx) -> anyhow::Result<Mount> {
    let shared = dir(inner, ctx.id).join("shared");
    let open = |path: &PathBuf, mode| std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode));
    if !shared.is_dir() {
        // Any user of a sandbox writes here. Its parent keeps others out.
        std::fs::create_dir_all(shared.join("github"))?;
        open(&dir(inner, ctx.id), 0o700)?;
        std::fs::write(shared.join("pulls.lock"), "")?;
        open(&shared.join("pulls.lock"), 0o666)?;
        open(&shared.join("github"), 0o777)?;
        open(&shared, 0o777)?;
    }
    Ok(Mount {
        host: shared,
        container: PLACE.into(),
        read_only: false,
    })
}

/// Put the stand-in for `gh` into a sandbox.
pub(crate) async fn install(sandbox: &dyn Sandbox) -> Result<(), Stop> {
    let script = "command -v git && command -v python3 && git config --system --add safe.directory '*'";
    let out = sandbox
        .exec(&["sh".into(), "-c".into(), script.into()], &ExecOptions::default())
        .await
        .map_err(|e| Stop::error(format!("could not prepare a sealed run: {e:#}")))?;
    if out.exit_code != 0 {
        return Err(Stop::error(
            "a sealed run needs git and python3 in its image, for its stand-in for GitHub; use a runner image with both",
        ));
    }
    sandbox
        .write_file("/usr/local/bin/gh", GH.as_bytes(), 0o755, None)
        .await
        .map_err(|e| Stop::error(format!("could not write the stand-in for gh: {e:#}")))
}

/// The address of the task's own copy of a repository, copied from the forge
/// the first time. `token` stays in this one command.
pub(crate) async fn copy(
    ctx: &TaskCtx,
    sandbox: &dyn Sandbox,
    user: &AgentUser,
    forge: &dyn Forge,
    (owner, name): (&str, &str),
    commit: Option<&str>,
    token: Option<&str>,
) -> Result<String, String> {
    let place = format!("{PLACE}/github/{owner}/{name}.git");
    let address = forge.clone_url(owner, name);
    // One at a time, so two runs that open together do not both copy.
    let _one = ctx.copying.lock().await;
    let mut env = forge.clone_env(token);
    env.push(("ADDRESS".into(), address.clone()));
    env.push(("COMMIT".into(), commit.unwrap_or_default().into()));
    let options = ExecOptions {
        user: Some(user.name.clone()),
        workdir: None,
        env,
    };
    let argv = ["sh", "-c", COPY, "sh", &place].map(String::from);
    let out = sandbox.exec(&argv, &options).await.map_err(|e| format!("{e:#}"))?;
    if out.exit_code != 0 {
        return Err(out.output.trim().to_string());
    }
    // Agents that name the real address reach the copy.
    let script = "git config --system \"url.$1.insteadOf\" \"$2\"";
    let argv = [
        "sh",
        "-c",
        script,
        "sh",
        place.trim_end_matches(".git"),
        address.trim_end_matches(".git"),
    ];
    let out = sandbox
        .exec(&argv.map(String::from), &ExecOptions::default())
        .await
        .map_err(|e| format!("{e:#}"))?;
    match out.exit_code {
        0 => Ok(place),
        _ => Err(tail(out.output.trim(), 2000)),
    }
}

/// The pull requests of a sealed task. The file is an agent's to write, so it
/// is read with care: no links, and not without end.
pub(crate) fn pulls(inner: &Inner, task: TaskId) -> anyhow::Result<Vec<SealedPullRequest>> {
    let kept = dir(inner, task).join("pull-requests.json");
    let live = dir(inner, task).join("shared/pulls.json");
    for path in [kept, live] {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32)
            .open(&path);
        let file = match file {
            Ok(f) if f.metadata()?.is_file() => f,
            _ => continue,
        };
        let mut text = String::new();
        file.take(MOST).read_to_string(&mut text)?;
        return serde_json::from_str(&text).context("the list of pull requests is damaged");
    }
    Ok(vec![])
}

/// The task ended, and its sandboxes are gone: keep its pull requests, and
/// drop the copies.
pub(crate) fn finish(inner: &Inner, ctx: &TaskCtx) {
    if ctx.sealed.is_none() || ctx.judge.is_some() {
        return;
    }
    // A judge still has to check what is in them. Whoever started the trial
    // drops them after it.
    let checked = ctx.trial.as_ref().is_some_and(|t| t.check.is_some())
        && inner
            .adapters
            .store
            .task(ctx.id)
            .is_ok_and(|t| t.is_some_and(|t| t.state == ofr_types::RunState::Succeeded));
    let dir = dir(inner, ctx.id);
    let keep = || -> anyhow::Result<()> {
        let pulls = pulls(inner, ctx.id)?;
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join("pull-requests.json"), serde_json::to_vec(&pulls)?)?;
        Ok(())
    };
    if let Err(e) = keep() {
        tracing::warn!(task = %ctx.id, error = %format!("{e:#}"), "could not keep a sealed task's pull requests");
    }
    if !checked {
        forget(inner, ctx.id);
    }
}

/// Drop the copies a task that ended worked on.
pub(crate) fn forget(inner: &Inner, task: TaskId) {
    if let Err(e) = std::fs::remove_dir_all(dir(inner, task).join("shared"))
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(%task, error = %e, "could not remove a sealed task's copies");
    }
}

/// Where a check finds what the trial made, and leaves files for the judge.
pub(crate) const CHECKED: &str = "/tmp/evidence";

/// How long a check may take.
const CHECK_LIMIT: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// A benchmark task's `x-check`, run in its judge's sandbox before the judge.
pub(crate) struct Check {
    script: String,
    /// The repository's copy the trial's work is in, and the branch.
    project: Option<(String, String)>,
    /// What a check that did not succeed printed.
    pub failed: Mutex<Option<String>>,
}

impl Check {
    /// The check of a sealed trial. Its work is on the branch of the last pull
    /// request it left open, else on the branch the last one merged into, else
    /// on the default branch of the repository it started from.
    pub fn of(inner: &Inner, task: TaskId) -> anyhow::Result<Option<Self>> {
        let Some(recovery) = inner.adapters.store.recovery(task)? else {
            return Ok(None);
        };
        let Some(trial) = serde_json::from_value::<Recovery>(recovery)?.trial else {
            return Ok(None);
        };
        let Some(script) = trial.check else { return Ok(None) };
        let pulls = pulls(inner, task)?;
        let last = |state: &str| pulls.iter().rev().find(|p| p.state == state);
        let project = match (last("OPEN"), last("MERGED")) {
            (Some(p), _) => Some((p.repository.clone(), p.branch.clone())),
            (None, Some(p)) => Some((p.repository.clone(), p.base.clone())),
            (None, None) => trial
                .pins
                .first()
                .map(|(r, _)| (format!("{}/{}", r.owner, r.name), "HEAD".into())),
        };
        Ok(Some(Self {
            script,
            project,
            failed: Default::default(),
        }))
    }

    /// Get what the trial made and run the script there. A script that does
    /// not succeed is the trial's failure; `failed` has what it printed.
    pub async fn run(&self, sandbox: &dyn Sandbox, user: &AgentUser) -> Result<(), Stop> {
        const CLONE: &str = r#"set -e
mkdir -p "$1/project"
git config --global --add safe.directory '*'
[ -z "$2" ] && exit 0
branch=$3
[ "$branch" = HEAD ] && branch=$(git -C "$2" symbolic-ref --short HEAD)
git clone -q --branch "$branch" -- "$2" "$1/project""#;
        const RUN: &str = r#"timeout "$2" sh -c "$3" > "$1/check.txt" 2>&1; code=$?
tail -c 4000 "$1/check.txt"; exit $code"#;
        let options = |workdir: Option<String>| ExecOptions {
            user: Some(user.name.clone()),
            workdir,
            env: vec![],
        };
        let broken = |e: String| Stop::error(format!("could not check what the trial made: {e}"));
        let (place, branch) = match &self.project {
            Some((repository, branch)) => (format!("{PLACE}/github/{repository}.git"), branch.as_str()),
            None => (String::new(), ""),
        };
        let argv = ["sh", "-c", CLONE, "sh", CHECKED, &place, branch].map(String::from);
        let out = sandbox.exec(&argv, &options(None)).await;
        let out = out.map_err(|e| broken(format!("{e:#}")))?;
        if out.exit_code != 0 {
            return Err(broken(tail(out.output.trim(), 2000)));
        }
        let limit = CHECK_LIMIT.as_secs().to_string();
        let argv = ["sh", "-c", RUN, "sh", CHECKED, &limit, &self.script].map(String::from);
        let run = sandbox.exec(&argv, &options(Some(format!("{CHECKED}/project")))).await;
        let run = run.map_err(|e| broken(format!("{e:#}")))?;
        if run.exit_code == 0 {
            return Ok(());
        }
        *self.failed.lock().unwrap() = Some(run.output.trim().to_string());
        Err(Stop::failed("the benchmark task's check did not succeed"))
    }
}

/// What a task's judges are held to, when it is sealed.
pub(crate) fn of_task(inner: &Inner, task: TaskId) -> Option<Seal> {
    let recovery = inner.adapters.store.recovery(task).ok()??;
    serde_json::from_value::<Recovery>(recovery).ok()?.sealed
}

pub(crate) fn notices(lines: Vec<String>) -> impl Iterator<Item = ActivityKind> {
    lines.into_iter().map(|message| ActivityKind::Notice { message })
}

impl Runtime {
    /// The pull requests a sealed task opened, oldest first.
    pub fn sealed_pull_requests(&self, id: &str) -> Result<Vec<SealedPullRequest>, RuntimeError> {
        let task = self.task(id)?;
        if !task.sealed {
            return Err(RuntimeError::NotFound(format!(
                "task {} is not sealed, so its pull requests are on its forge",
                task.id.short()
            )));
        }
        Ok(pulls(&self.inner, task.id)?)
    }
}
