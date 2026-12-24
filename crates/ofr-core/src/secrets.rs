//! Secret values: those a person set through the API, then the adapter's.
//!
//! The spec leaves to the runtime where values come from (§5.1 names them
//! only), so the levels are ofr's choice. A value set through the API belongs
//! to a project, which is a repository, to a factory, or to everyone. A run
//! takes the first that exists: its task's project, its factory, everyone,
//! then the secrets adapter, which is ofrd's environment and then the store
//! ofrd.toml names. A level that cannot be read is an error, never a reason
//! to take a wider value.
//!
//! They are kept in one file that only ofrd's user can read, rather than in a
//! desktop keychain, because ofrd also runs when nobody is logged in.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use anyhow::{Context, anyhow, bail};
use async_trait::async_trait;
use jiff::Timestamp;
use ofr_types::{RepoRequest, SecretScope, SecretSource, SecretView, SetSecret};
use serde::{Deserialize, Serialize};

use crate::adapters::{ExecOptions, ExecOutput, OFRD_SECRETS, Process, Sandbox, Secrets};
use crate::runtime::{DEFAULT_FORGE, Runtime, RuntimeError};

/// The longest value ofr keeps.
const MAX_VALUE: usize = 64 * 1024;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Kept {
    #[serde(default)]
    everyone: Values,
    #[serde(default)]
    factories: BTreeMap<String, Values>,
    #[serde(default)]
    projects: BTreeMap<String, Values>,
}

type Values = BTreeMap<String, KeptValue>;

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct KeptValue {
    value: String,
    set_at: Timestamp,
}

impl std::fmt::Debug for KeptValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("KeptValue(..)")
    }
}

impl Kept {
    fn level(&mut self, scope: &SecretScope) -> &mut Values {
        match (&scope.project, &scope.factory) {
            (Some(p), _) => self.projects.entry(p.clone()).or_default(),
            (_, Some(f)) => self.factories.entry(f.clone()).or_default(),
            _ => &mut self.everyone,
        }
    }

    fn views(&self) -> Vec<SecretView> {
        let view = |values: &Values, project: Option<&String>, factory: Option<&String>| -> Vec<SecretView> {
            let one = |(name, v): (&String, &KeptValue)| SecretView {
                name: name.clone(),
                project: project.cloned(),
                factory: factory.cloned(),
                set_at: v.set_at,
            };
            values.iter().map(one).collect()
        };
        let mut out = view(&self.everyone, None, None);
        out.extend(self.factories.iter().flat_map(|(f, v)| view(v, None, Some(f))));
        out.extend(self.projects.iter().flat_map(|(p, v)| view(v, Some(p), None)));
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }
}

/// Whose secrets are read: a factory's, or ofrd's own ([`OFRD_SECRETS`]), for
/// a task on these projects.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReadFor<'a> {
    pub factory: &'a str,
    pub projects: &'a [String],
}

impl<'a> ReadFor<'a> {
    pub fn factory(factory: &'a str) -> Self {
        Self { factory, projects: &[] }
    }

    pub fn ofrd() -> ReadFor<'static> {
        ReadFor::factory(OFRD_SECRETS)
    }
}

/// Reads secrets at every level, and keeps those set through the API.
pub(crate) struct SecretValues {
    adapter: Arc<dyn Secrets>,
    file: Option<PathBuf>,
    /// Held while the file is changed.
    changing: Mutex<()>,
}

impl SecretValues {
    pub fn new(adapter: Arc<dyn Secrets>, file: Option<PathBuf>) -> Self {
        Self {
            adapter,
            file,
            changing: Mutex::new(()),
        }
    }

    /// The value of `name` and where it is from, or `None` when no level has one.
    pub async fn find(&self, by: ReadFor<'_>, name: &str) -> anyhow::Result<Option<(String, SecretSource)>> {
        let kept = self.kept()?;
        let mut own: Option<(&str, &str)> = None;
        for p in by.projects {
            let Some(v) = kept.projects.get(p).and_then(|values| values.get(name)) else {
                continue;
            };
            match own {
                Some((first, value)) if value != v.value => bail!(
                    "the projects `{first}` and `{p}` have different values for it, and this task works on both; \
                     give them the same one, or start a task for each"
                ),
                Some(_) => {}
                None => own = Some((p, &v.value)),
            }
        }
        if let Some((_, value)) = own {
            return Ok(Some((value.to_string(), SecretSource::Project)));
        }
        if let Some(v) = kept.factories.get(by.factory).and_then(|values| values.get(name)) {
            return Ok(Some((v.value.clone(), SecretSource::Factory)));
        }
        if let Some(v) = kept.everyone.get(name) {
            return Ok(Some((v.value.clone(), SecretSource::Everyone)));
        }
        let Some(value) = self.adapter.get(by.factory, name).await? else {
            return Ok(None);
        };
        let source = self.adapter.source(by.factory, name).await?;
        Ok(Some((value, source.unwrap_or(SecretSource::Environment))))
    }

    pub async fn get(&self, by: ReadFor<'_>, name: &str) -> anyhow::Result<Option<String>> {
        Ok(self.find(by, name).await?.map(|(value, _)| value))
    }

    pub async fn source(&self, by: ReadFor<'_>, name: &str) -> anyhow::Result<Option<SecretSource>> {
        Ok(self.find(by, name).await?.map(|(_, source)| source))
    }

    /// The value of a secret, for a caller that carries on without it: a store
    /// that cannot be read counts as missing, and is logged.
    pub async fn get_or_none(&self, by: ReadFor<'_>, name: &str) -> Option<String> {
        self.get(by, name).await.unwrap_or_else(|e| {
            tracing::warn!(factory = by.factory, secret = name, error = %format!("{e:#}"), "could not read a secret");
            None
        })
    }

    /// Those of `names` that have a value at the narrowest level any of them
    /// has one: a harness's logins, of which it may prefer the wider one.
    pub async fn of_one_level(&self, by: ReadFor<'_>, names: &[String]) -> Result<Vec<(String, String)>, Unreadable> {
        let mut found = vec![];
        for name in names {
            let one = self.find(by, name).await.map_err(|why| Unreadable {
                name: name.to_string(),
                why,
            })?;
            found.extend(one.map(|(value, source)| (source, name.to_string(), value)));
        }
        let narrowest = found.iter().map(|(source, ..)| *source).min();
        found.retain(|(source, ..)| Some(*source) == narrowest);
        Ok(found.into_iter().map(|(_, name, value)| (name, value)).collect())
    }

    fn kept(&self) -> anyhow::Result<Kept> {
        let Some(path) = &self.file else {
            return Ok(Kept::default());
        };
        let bytes = match std::fs::read(path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Kept::default()),
            Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        };
        // The parser's message could quote a value.
        serde_json::from_slice(&bytes)
            .map_err(|e| anyhow!("{} is not as ofrd wrote it, at line {}", path.display(), e.line()))
    }

    /// Change what is kept: all of it is written to a new file, which then
    /// takes the old one's place.
    fn change<T>(&self, change: impl FnOnce(&mut Kept) -> Result<T, RuntimeError>) -> Result<T, RuntimeError> {
        let path = self
            .file
            .as_ref()
            .ok_or_else(|| RuntimeError::Invalid("this ofrd keeps no secrets".into()))?;
        let _changing = self.changing.lock().unwrap();
        let mut kept = self.kept()?;
        let out = change(&mut kept)?;
        kept.factories.retain(|_, v| !v.is_empty());
        kept.projects.retain(|_, v| !v.is_empty());
        let new = path.with_extension("json.new");
        let write = || -> anyhow::Result<()> {
            use std::os::unix::fs::OpenOptionsExt;
            let _ = std::fs::remove_file(&new);
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&new)?;
            f.write_all(&serde_json::to_vec_pretty(&kept)?)?;
            f.sync_all()?;
            Ok(std::fs::rename(&new, path)?)
        };
        write().with_context(|| format!("writing {}", path.display()))?;
        Ok(out)
    }
}

/// A secret that could not be read, and why.
#[derive(Debug)]
pub(crate) struct Unreadable {
    pub name: String,
    pub why: anyhow::Error,
}

/// How a repository is named as a project: `forge:owner/name` in small
/// letters, or `owner/name` on GitHub.
pub(crate) fn project(repo: &RepoRequest) -> String {
    let forge = repo.code_forge.as_deref().unwrap_or(DEFAULT_FORGE).to_lowercase();
    let name = format!("{}/{}", repo.owner, repo.name).to_lowercase();
    if forge == DEFAULT_FORGE {
        name
    } else {
        format!("{forge}:{name}")
    }
}

/// Whether `name` can be an environment variable, which is how runs get it.
fn check_name(name: &str) -> Result<(), RuntimeError> {
    let first = name.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    let rest = name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if first && rest && name.len() <= 200 {
        return Ok(());
    }
    Err(RuntimeError::Invalid(format!(
        "`{name}` cannot name a secret: use letters, digits and `_`, and do not start with a digit"
    )))
}

fn check_scope(scope: SecretScope) -> Result<SecretScope, RuntimeError> {
    match scope {
        SecretScope {
            project: Some(_),
            factory: Some(_),
        } => Err(RuntimeError::Invalid(
            "a secret is for a project or a factory, not both".into(),
        )),
        SecretScope { project: Some(p), .. } => Ok(SecretScope {
            project: Some(project_named(&p)?),
            factory: None,
        }),
        scope => Ok(scope),
    }
}

/// The project a person names, as it is kept.
pub(crate) fn project_named(name: &str) -> Result<String, RuntimeError> {
    let repo: RepoRequest = name.parse().map_err(RuntimeError::Invalid)?;
    Ok(project(&repo))
}

impl Runtime {
    /// The values set through the API, without the values.
    pub fn secrets(&self) -> Result<Vec<SecretView>, RuntimeError> {
        Ok(self.inner.secrets.kept()?.views())
    }

    /// Set a value for a project, a factory or everyone. Runs that start from
    /// now on read it.
    pub fn set_secret(&self, name: &str, scope: SecretScope, set: SetSecret) -> Result<SecretView, RuntimeError> {
        check_name(name)?;
        let scope = check_scope(scope)?;
        if let Some(f) = &scope.factory {
            self.loaded(f)?;
        }
        let bad = match set.value.as_str() {
            "" => Some("the value is empty; remove the secret instead".to_string()),
            v if v.len() > MAX_VALUE => Some(format!("the value is longer than {} KB", MAX_VALUE / 1024)),
            v if v.contains('\0') => Some("the value holds a zero byte, which no variable can".to_string()),
            _ => None,
        };
        if let Some(why) = bad {
            return Err(RuntimeError::Invalid(why));
        }
        let set_at = Timestamp::now();
        self.inner.secrets.change(|kept| {
            let value = KeptValue {
                value: set.value,
                set_at,
            };
            kept.level(&scope).insert(name.to_string(), value);
            Ok(())
        })?;
        tracing::info!(secret = name, project = ?scope.project, factory = ?scope.factory, "secret set");
        Ok(view(name, scope, set_at))
    }

    /// Remove a value set through the API. A wider one, if any, then applies.
    pub fn remove_secret(&self, name: &str, scope: SecretScope) -> Result<SecretView, RuntimeError> {
        let scope = check_scope(scope)?;
        let removed = self.inner.secrets.change(|kept| {
            kept.level(&scope).remove(name).ok_or_else(|| {
                let whom = match (&scope.project, &scope.factory) {
                    (Some(p), _) => format!("the project `{p}`"),
                    (_, Some(f)) => format!("the factory `{f}`"),
                    _ => "everyone".into(),
                };
                RuntimeError::NotFound(format!("no secret `{name}` is set for {whom}"))
            })
        })?;
        tracing::info!(secret = name, project = ?scope.project, factory = ?scope.factory, "secret removed");
        Ok(view(name, scope, removed.set_at))
    }
}

fn view(name: &str, scope: SecretScope, set_at: Timestamp) -> SecretView {
    SecretView {
        name: name.into(),
        project: scope.project,
        factory: scope.factory,
        set_at,
    }
}

/// A sandbox whose processes get these variables, over those it was created
/// with: the secrets of a session that resumes, as they are now.
pub(crate) struct WithEnv {
    pub sandbox: Arc<dyn Sandbox>,
    pub env: Vec<(String, String)>,
}

impl WithEnv {
    fn options(&self, options: &ExecOptions) -> ExecOptions {
        let mut env = self.env.clone();
        env.extend(options.env.iter().cloned());
        ExecOptions { env, ..options.clone() }
    }
}

#[async_trait]
impl Sandbox for WithEnv {
    fn id(&self) -> &str {
        self.sandbox.id()
    }
    fn image(&self) -> &str {
        self.sandbox.image()
    }
    fn workspace(&self) -> &str {
        self.sandbox.workspace()
    }
    async fn exec(&self, argv: &[String], options: &ExecOptions) -> anyhow::Result<ExecOutput> {
        self.sandbox.exec(argv, &self.options(options)).await
    }
    async fn spawn(&self, argv: &[String], options: &ExecOptions) -> anyhow::Result<Process> {
        self.sandbox.spawn(argv, &self.options(options)).await
    }
    async fn write_file(&self, path: &str, contents: &[u8], mode: u32, owner: Option<&str>) -> anyhow::Result<()> {
        self.sandbox.write_file(path, contents, mode, owner).await
    }
    async fn copy_dir(&self, host: &std::path::Path, path: &str, owner: Option<&str>) -> anyhow::Result<()> {
        self.sandbox.copy_dir(host, path, owner).await
    }
    async fn agent_user(&self) -> anyhow::Result<crate::adapters::AgentUser> {
        self.sandbox.agent_user().await
    }
    async fn release(&self) -> anyhow::Result<()> {
        self.sandbox.release().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projects_are_named_alike() {
        for (given, kept) in [
            ("Acme/App", "acme/app"),
            ("github:acme/app", "acme/app"),
            ("GitLab:acme/app", "gitlab:acme/app"),
        ] {
            assert_eq!(project_named(given).unwrap(), kept);
        }
        assert!(project_named("acme").is_err());
    }

    #[test]
    fn names_are_those_of_variables() {
        for ok in ["GITHUB_TOKEN", "_x", "a1"] {
            assert!(check_name(ok).is_ok(), "{ok}");
        }
        for bad in ["", "1A", "A-B", "A=B", "É"] {
            assert!(check_name(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_broken_file_is_not_quoted() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("secrets.json");
        std::fs::write(&file, r#"{"everyone": {"A": "s3cret-value"}}"#).unwrap();
        struct Nothing;
        #[async_trait]
        impl Secrets for Nothing {
            async fn get(&self, _: &str, _: &str) -> anyhow::Result<Option<String>> {
                Ok(None)
            }
            async fn source(&self, _: &str, _: &str) -> anyhow::Result<Option<SecretSource>> {
                Ok(None)
            }
        }
        let values = SecretValues::new(Arc::new(Nothing), Some(file));
        let err = format!("{:#}", values.kept().unwrap_err());
        assert!(err.contains("line 1") && !err.contains("s3cret"), "{err}");
    }
}
