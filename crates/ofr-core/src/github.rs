//! Factories that live on GitHub.
//!
//! The spec says how a factory is laid out, not where it comes from. ofr can
//! take one from a folder of a repository's branch (ofr's choice): ofrd keeps
//! a copy of the version in use, looks for a new one every
//! [`RuntimeConfig::update_every`](crate::RuntimeConfig) and before each task,
//! and takes it unless the factory's setting says not to. A version that is
//! not valid is never used: the factory goes on with the one it has and shows
//! why. The copy cannot be edited here, because changes arrive on GitHub.
//!
//! ofrd reads GitHub with its own `git` and the token runs clone with, taken
//! from the repository's secrets, then those for everyone.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use ofr_types::{FactoryView, GitHubFactory, GitHubFolder, UpdateProblem};

use crate::adapters::{Forge, OFRD_SECRETS};
use crate::files::{Scratch, no_symlinks};
use crate::runtime::{DEFAULT_FORGE, Inner, LoadedFactory, Origin, Runtime, RuntimeError};
use crate::secrets::ReadFor;

/// How long reading GitHub may take.
const PATIENCE: Duration = Duration::from_secs(120);

/// How long a task's start waits for the check before it. The check goes on
/// after that, for the next task.
pub(crate) const BEFORE_A_TASK: Duration = Duration::from_secs(10);

/// The same for an event, whose sender waits for an answer: Slack gives 3
/// seconds.
pub(crate) const BEFORE_AN_EVENT: Duration = Duration::from_secs(2);

/// What the last check of a factory saw. Not stored: ofrd checks when it starts.
#[derive(Debug, Clone, Default)]
pub(crate) struct Seen {
    checked_at: Option<Timestamp>,
    new_commit: Option<String>,
    problem: Option<UpdateProblem>,
}

pub(crate) type SeenByFactory = HashMap<String, Seen>;

/// Why a version is looked for.
#[derive(Clone, Copy, PartialEq)]
enum Why {
    /// A person asked for it, so it is taken whatever the setting says.
    Asked,
    /// It was time.
    Time,
    /// A task is about to start. A version known to be bad is not read again.
    Task,
}

/// A version of a factory, copied from GitHub. Removed unless it is kept.
struct Copy {
    /// Git's name for the folder in the commit.
    tree: String,
    commit: String,
    dir: Scratch,
}

/// A repository's name parts, a folder and a branch that are safe to give to
/// git and to look up in a checkout.
fn check(place: &GitHubFolder) -> Result<(&str, &str), RuntimeError> {
    let name = |s: &str| {
        !s.is_empty() && !s.starts_with(['-', '.']) && s.chars().all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
    };
    let Some((owner, repo)) = place.repo.split_once('/').filter(|(o, n)| name(o) && name(n)) else {
        return Err(RuntimeError::Invalid(format!(
            "`{}` is not a GitHub repository; write owner/name",
            place.repo
        )));
    };
    if let Some(folder) = &place.folder
        && (folder.contains(['\\', '\0']) || folder.split('/').any(|p| matches!(p, "" | "." | ".." | ".git")))
    {
        return Err(RuntimeError::Invalid(format!(
            "`{folder}` is not a folder in a repository"
        )));
    }
    if let Some(branch) = &place.branch
        && (branch.is_empty()
            || branch.starts_with(['-', '/'])
            || branch.contains("..")
            || branch
                .chars()
                .any(|c| c.is_whitespace() || c.is_control() || "~^:?*[\\".contains(c)))
    {
        return Err(RuntimeError::Invalid(format!("`{branch}` is not a branch name")));
    }
    Ok((owner, repo))
}

/// GitHub names do not differ by case; folders and branches do.
fn same(a: &GitHubFolder, b: &GitHubFolder) -> bool {
    a.repo.eq_ignore_ascii_case(&b.repo) && a.folder == b.folder && a.branch == b.branch
}

/// Reads one repository.
struct Remote {
    place: GitHubFolder,
    url: String,
    env: Vec<(String, String)>,
    /// Values that must not be shown.
    hidden: Vec<String>,
    token_secret: Option<String>,
    has_token: bool,
}

impl Remote {
    async fn git(&self, dir: Option<&Path>, args: &[&str]) -> Result<String, RuntimeError> {
        let mut cmd = tokio::process::Command::new("git");
        cmd.args(["-c", "credential.helper=", "-c", "core.hooksPath=/dev/null"]);
        if let Some(dir) = dir {
            cmd.arg("-C").arg(dir);
        }
        for name in ["GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"] {
            cmd.env_remove(name);
        }
        let out = cmd
            .args(args)
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_ASKPASS", "true")
            .envs(self.env.iter().cloned())
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true)
            .output();
        let out = match tokio::time::timeout(PATIENCE, out).await {
            Ok(Ok(out)) => out,
            Ok(Err(e)) => return Err(RuntimeError::Internal(anyhow::anyhow!("could not run git: {e}"))),
            Err(_) => return Err(self.unreadable("it did not answer in time")),
        };
        if out.status.success() {
            return Ok(String::from_utf8_lossy(&out.stdout).trim().to_string());
        }
        let mut said = String::from_utf8_lossy(&out.stderr).trim().to_string();
        for value in &self.hidden {
            said = said.replace(value, "[redacted]");
        }
        Err(self.unreadable(&said))
    }

    fn unreadable(&self, why: &str) -> RuntimeError {
        let token = match (&self.token_secret, self.has_token) {
            (Some(name), false) => format!(". For a private repository, set {name}"),
            (Some(name), true) => format!(". Check that {name} may read it"),
            (None, _) => String::new(),
        };
        RuntimeError::Invalid(format!("could not read {} from GitHub: {why}{token}", self.place.repo))
    }

    /// The branch new clones get.
    async fn default_branch(&self) -> Result<String, RuntimeError> {
        let refs = self.git(None, &["ls-remote", "--symref", &self.url, "HEAD"]).await?;
        refs.lines()
            .find_map(|l| l.strip_prefix("ref: refs/heads/")?.split('\t').next())
            .map(String::from)
            .ok_or_else(|| RuntimeError::Invalid(format!("{} has no default branch", self.place.repo)))
    }

    fn branch(&self) -> &str {
        self.place.branch.as_deref().unwrap_or("HEAD")
    }

    fn full_ref(&self) -> String {
        format!("refs/heads/{}", self.branch())
    }

    /// The branch's commit.
    async fn newest(&self) -> Result<String, RuntimeError> {
        let full = self.full_ref();
        let refs = self.git(None, &["ls-remote", &self.url, &full]).await?;
        refs.lines()
            .find_map(|l| l.split_once('\t').filter(|(_, r)| *r == full))
            .map(|(commit, _)| commit.to_string())
            .ok_or_else(|| self.no_branch())
    }

    fn no_branch(&self) -> RuntimeError {
        RuntimeError::Invalid(format!("{} has no branch `{}`", self.place.repo, self.branch()))
    }

    /// Copy the branch's version of the factory.
    async fn copy(&self, inner: &Inner) -> Result<Copy, RuntimeError> {
        self.newest().await?;
        let id = uuid::Uuid::new_v4().simple().to_string();
        let blobs = inner.adapters.store.blob_dir();
        let checkout = Scratch(blobs.join("scratch").join(&id));
        let dir = checkout.0.as_path();
        std::fs::create_dir_all(dir).map_err(|e| anyhow::anyhow!("making {}: {e}", dir.display()))?;
        self.git(Some(dir), &["init", "-q"]).await?;
        self.git(Some(dir), &["fetch", "-q", "--depth=1", &self.url, &self.full_ref()])
            .await?;
        self.git(Some(dir), &["checkout", "-q", "--detach", "FETCH_HEAD"])
            .await?;
        let commit = self.git(Some(dir), &["rev-parse", "HEAD"]).await?;
        let folder = Path::new(self.place.folder.as_deref().unwrap_or(""));
        no_symlinks(dir, folder).map_err(RuntimeError::Invalid)?;
        let from = dir.join(folder);
        if !from.is_dir() {
            return Err(RuntimeError::Invalid(format!(
                "{} has no folder `{}` on `{}`",
                self.place.repo,
                folder.display(),
                self.branch()
            )));
        }
        let to = Scratch(github_dir(inner).join(&id));
        crate::journal::copy_factory(&from, &to.0)
            .map_err(|e| anyhow::anyhow!("copying the factory to {}: {e}", to.0.display()))?;
        let tree = self.git(Some(&from), &["rev-parse", "HEAD:./"]).await?;
        Ok(Copy { commit, tree, dir: to })
    }
}

/// Where the versions in use are kept.
fn github_dir(inner: &Inner) -> PathBuf {
    inner.adapters.store.blob_dir().join("github")
}

/// Remove copies no factory uses, left by an ofrd that stopped in between.
pub(crate) fn sweep(inner: &Inner, factories: &[FactoryView]) {
    for entry in std::fs::read_dir(github_dir(inner)).into_iter().flatten().flatten() {
        if !factories.iter().any(|f| Path::new(&f.path) == entry.path()) {
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
}

/// Remove the copy of a factory that is not used any more.
pub(crate) fn forget(inner: &Inner, view: &FactoryView) {
    inner.github.lock().unwrap().remove(&view.name);
    if view.github.is_some() {
        let _ = std::fs::remove_dir_all(&view.path);
    }
}

/// Add what the last check saw to a factory's view.
pub(crate) fn with_seen(inner: &Inner, mut view: FactoryView) -> FactoryView {
    if let Some(github) = &mut view.github
        && let Some(seen) = inner.github.lock().unwrap().get(&view.name)
    {
        github.checked_at = seen.checked_at;
        github.new_commit = seen.new_commit.clone();
        github.problem = seen.problem.clone();
    }
    view
}

/// Look for new versions now and then.
pub(crate) async fn update_loop(inner: Arc<Inner>) {
    let mut tick = tokio::time::interval(inner.config.update_every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let rt = Runtime::from_inner(inner.clone());
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = inner.shutdown.cancelled() => return,
        }
        for f in rt.factories().into_iter().filter(|f| f.github.is_some()) {
            tokio::select! {
                // What went wrong is kept with the factory.
                _ = rt.update(&f.name, Why::Time) => {}
                _ = inner.shutdown.cancelled() => return,
            }
        }
    }
}

impl Runtime {
    async fn remote(&self, place: GitHubFolder) -> Result<Remote, RuntimeError> {
        let (owner, name) = check(&place)?;
        let forge: Arc<dyn Forge> = self
            .inner
            .adapters
            .forges
            .get(DEFAULT_FORGE)
            .cloned()
            .ok_or_else(|| RuntimeError::Invalid("this ofrd has no `github` code forge".into()))?;
        let token = match forge.token_secret() {
            Some(secret) => {
                let projects = [place.repo.to_ascii_lowercase()];
                let by = ReadFor {
                    factory: OFRD_SECRETS,
                    projects: &projects,
                };
                let read = self.inner.secrets.get(by, secret).await;
                read.map_err(|e| RuntimeError::Invalid(format!("could not read the secret {secret}: {e:#}")))?
            }
            None => None,
        };
        Ok(Remote {
            url: forge.clone_url(owner, name),
            env: forge.clone_env(token.as_deref()),
            hidden: forge.secret_values(token.as_deref()),
            token_secret: forge.token_secret().map(String::from),
            has_token: token.is_some(),
            place,
        })
    }

    /// Add a factory from GitHub, or update it if that place is already added.
    pub async fn add_github_factory(&self, place: GitHubFolder) -> Result<FactoryView, RuntimeError> {
        let mut remote = self.remote(place).await?;
        if remote.place.branch.is_none() {
            remote.place.branch = Some(remote.default_branch().await?);
        }
        let copy = remote.copy(&self.inner).await?;
        let _changing = self.inner.changes.lock().await;
        self.take(&remote.place, copy, None).await
    }

    /// Use a version from now on. `name` is the factory it has to be.
    async fn take(&self, place: &GitHubFolder, copy: Copy, name: Option<&str>) -> Result<FactoryView, RuntimeError> {
        let origin = Origin::GitHub {
            place: place.clone(),
            commit: Some(copy.commit.clone()),
            tree: Some(copy.tree.clone()),
        };
        let before = self.inner.factories.read().unwrap().clone();
        let view = self
            .load_from(&copy.dir.0, origin, None, true, |new, old| {
                if let Some(name) = name.filter(|n| *n != new) {
                    return Err(RuntimeError::Invalid(format!(
                        "factory.yaml renames the factory from `{name}` to `{new}`. Add it again under the new name \
                         and remove the old one"
                    )));
                }
                match old {
                    Some(old) if !old.github.as_ref().is_some_and(|g| same(&g.place, place)) => {
                        Err(RuntimeError::Conflict(format!(
                            "a factory named `{new}` is already added from {}",
                            old.github
                                .as_ref()
                                .map_or(old.path.clone(), |g| format!("{} on GitHub", g.place))
                        )))
                    }
                    _ => Ok(()),
                }
            })
            .await?;
        copy.dir.keep();
        if let Some(old) = before.get(&view.name) {
            let _ = std::fs::remove_dir_all(&old.view.path);
        }
        let seen = Seen {
            checked_at: Some(Timestamp::now()),
            ..Seen::default()
        };
        self.inner.github.lock().unwrap().insert(view.name.clone(), seen);
        tracing::info!(factory = %view.name, from = %place, commit = %copy.commit, "factory taken from GitHub");
        Ok(with_seen(&self.inner, view))
    }

    /// Use the newest version of a factory from GitHub now, also when it does
    /// not update by itself.
    pub async fn update_factory(&self, name: &str) -> Result<FactoryView, RuntimeError> {
        self.update(name, Why::Asked).await?;
        self.factory(name)
    }

    async fn update(&self, name: &str, why: Why) -> Result<(), RuntimeError> {
        let view = self.factory(name)?;
        let Some(github) = &view.github else {
            return Err(RuntimeError::Invalid(format!(
                "factory `{name}` is not from GitHub; it is in {}, and `ofr factory add` reloads it",
                view.path
            )));
        };
        let mut found = None;
        let done = self.update_from(&view, github, why, &mut found).await;
        if let Err(e) = &done {
            let mut all = self.inner.github.lock().unwrap();
            let seen = all.entry(name.to_string()).or_default();
            let problem = UpdateProblem {
                commit: found,
                message: e.to_string(),
                diagnostics: match e {
                    RuntimeError::Refused { diagnostics, .. } => diagnostics.clone(),
                    _ => vec![],
                },
            };
            if seen.problem.as_ref() != Some(&problem) {
                tracing::warn!(factory = %name, error = %e, "could not update a factory from GitHub");
            }
            seen.problem = Some(problem);
        }
        done
    }

    /// `found` is set to a version that cannot be used.
    async fn update_from(
        &self,
        view: &FactoryView,
        github: &GitHubFactory,
        why: Why,
        found: &mut Option<String>,
    ) -> Result<(), RuntimeError> {
        let remote = self.remote(github.place.clone()).await?;
        let newest = remote.newest().await?;
        let current = view.commit.as_ref() == Some(&newest);
        {
            let mut all = self.inner.github.lock().unwrap();
            let seen = all.entry(view.name.clone()).or_default();
            seen.checked_at = Some(Timestamp::now());
            seen.new_commit = (!current).then(|| newest.clone());
            let known_bad = seen
                .problem
                .as_ref()
                .is_some_and(|p| p.commit.as_ref() == Some(&newest));
            if !known_bad {
                seen.problem = None;
            }
            if current || (known_bad && why == Why::Task) {
                return Ok(());
            }
        }
        if why != Why::Asked && !self.inner.adapters.store.factory_settings(&view.name)?.auto_update {
            return Ok(());
        }
        let copy = remote.copy(&self.inner).await?;
        let commit = copy.commit.clone();
        let _changing = self.inner.changes.lock().await;
        // It may have been removed, or updated by another check, meanwhile.
        let now = self.factory(&view.name)?;
        if now.commit.as_ref() == Some(&commit) || now.path != view.path {
            return Ok(());
        }
        let taken = self.take(&github.place, copy, Some(&view.name)).await;
        if taken.is_err() {
            *found = Some(commit);
        }
        taken.map(|_| ())
    }

    /// Look for a new version of a factory before it is used, for as long as
    /// `wait`. Whatever goes wrong, the version it has is used.
    pub(crate) async fn freshen(&self, name: &str, wait: Duration) {
        if !self.loaded(name).is_ok_and(|f| f.view.github.is_some()) {
            return;
        }
        let (rt, name) = (self.clone(), name.to_string());
        let checking = tokio::spawn(async move {
            let _ = rt.update(&name, Why::Task).await;
        });
        let _ = tokio::time::timeout(wait, checking).await;
    }

    /// The newest version of a loaded factory, for an event it wants.
    pub(crate) async fn freshened(&self, loaded: &Arc<LoadedFactory>, wait: Duration) -> Arc<LoadedFactory> {
        self.freshen(&loaded.view.name, wait).await;
        self.loaded(&loaded.view.name).unwrap_or_else(|_| loaded.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn places() {
        let place: GitHubFolder = "acme/plants/factories/book@feature/x".parse().unwrap();
        assert_eq!(place.folder.as_deref(), Some("factories/book"));
        assert_eq!(place.branch.as_deref(), Some("feature/x"));
        assert_eq!(place.to_string(), "acme/plants/factories/book@feature/x");
        assert!(check(&place).is_ok());
        assert!("acme".parse::<GitHubFolder>().is_err());
        for bad in [
            "a/..", "-a/b", "a/b/../c", "a/b/.git", "a/b/c//d", "a/b@-x", "a/b@x y", "a/b@a..b", "a/b@",
        ] {
            let place = bad.parse::<GitHubFolder>().unwrap();
            assert!(check(&place).is_err(), "{bad} should be refused");
        }
    }
}
