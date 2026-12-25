//! A factory's files, read and changed through ofrd (ofr's choice; the spec
//! defines the tree, §2, not how it is edited).
//!
//! The files in the factory's directory stay the source of truth: a change
//! set is applied to a scratch copy first and checked as `factory add` checks
//! a factory, and only then written in place and the factory reloaded. ofr does
//! no git work here; what happens to the directory afterwards is the owner's
//! business.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use ofr_ofs::model::AuthSource;
use ofr_types::{
    CheckStart, DiagnosticSeverity, DiagnosticView, FactoryChanges, FactoryConfig, FactoryFileContent, FactoryFileView,
    FactoryView, MissingSecret, SecretRole, SecretStatus, StartCheck, Validation,
};
use sha2::{Digest, Sha256};

use crate::journal::FACTORY_ENTRIES;
use crate::runtime::{DEFAULT_FORGE, Runtime, RuntimeError};
use crate::secrets::ReadFor;

/// The largest file a change may write.
pub const MAX_FILE_BYTES: usize = 1024 * 1024;

impl Runtime {
    /// Every file of a factory's tree (§2), as its directory holds them now.
    pub fn factory_files(&self, name: &str) -> Result<Vec<FactoryFileView>, RuntimeError> {
        let root = PathBuf::from(self.factory(name)?.path);
        let mut files = vec![];
        for entry in FACTORY_ENTRIES {
            walk(&root, Path::new(entry), &mut files)
                .map_err(|e| anyhow::anyhow!("reading {}: {e}", root.display()))?;
        }
        files.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(files)
    }

    /// One file of a factory's tree.
    pub fn factory_file(&self, name: &str, path: &str) -> Result<FactoryFileContent, RuntimeError> {
        let root = PathBuf::from(self.factory(name)?.path);
        let rel = tree_path(path).map_err(RuntimeError::Invalid)?;
        no_symlinks(&root, &rel).map_err(RuntimeError::Invalid)?;
        let bytes = match std::fs::read(root.join(&rel)) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(RuntimeError::NotFound(format!("factory `{name}` has no file {path}")));
            }
            Err(e) => return Err(anyhow::anyhow!("reading {path}: {e}").into()),
        };
        let sha256 = sha256(&bytes);
        let content =
            String::from_utf8(bytes).map_err(|_| RuntimeError::Invalid(format!("{path} is not UTF-8 text")))?;
        Ok(FactoryFileContent {
            path: path.to_string(),
            content,
            sha256,
        })
    }

    /// Apply a change set to a factory's directory: every path checked, every
    /// base matched against the file on disk, the factory as changed checked
    /// in a scratch copy, then the files written and the factory reloaded. If
    /// the reload fails, the writes are undone.
    pub async fn change_factory(&self, name: &str, changes: FactoryChanges) -> Result<FactoryView, RuntimeError> {
        let _changing = self.inner.changes.lock().await;
        let view = self.factory(name)?;
        if let Some(github) = &view.github {
            return Err(RuntimeError::Invalid(format!(
                "factory `{name}` is from GitHub ({}); change it there, and ofr takes the new version",
                github.place
            )));
        }
        let root = PathBuf::from(&view.path);
        let ops = plan(&root, &changes)?;

        let scratch = Scratch(
            self.inner
                .adapters
                .store
                .blob_dir()
                .join("scratch")
                .join(uuid::Uuid::new_v4().simple().to_string()),
        );
        crate::journal::copy_factory(&root, &scratch.0)
            .map_err(|e| anyhow::anyhow!("copying the factory to {}: {e}", scratch.0.display()))?;
        for op in &ops {
            op.apply(&scratch.0)
                .map_err(|e| anyhow::anyhow!("applying the change to a scratch copy: {e}"))?;
        }
        let (changed, _) = self.check(&scratch.0, &root, true).await?;
        if changed.manifest().name != name {
            return Err(RuntimeError::Invalid(format!(
                "factory.yaml renames the factory from `{name}` to `{}`; a factory cannot be renamed in place. \
                 Add the directory again under the new name and remove the old one",
                changed.manifest().name
            )));
        }
        drop(scratch);

        let mut undo: Vec<(PathBuf, Option<Vec<u8>>)> = vec![];
        for op in &ops {
            undo.push((op.rel.clone(), std::fs::read(root.join(&op.rel)).ok()));
            if let Err(e) = op.apply(&root) {
                restore(&root, undo);
                return Err(anyhow::anyhow!("writing {}: {e}", op.rel.display()).into());
            }
        }
        match self.load(&view.path, None, true).await {
            Ok(view) => {
                tracing::info!(
                    factory = %name,
                    by = changes.by.as_deref().unwrap_or("unknown"),
                    writes = ?changes.writes.iter().map(|w| &w.path).collect::<Vec<_>>(),
                    deletes = ?changes.deletes.iter().map(|d| &d.path).collect::<Vec<_>>(),
                    "factory changed"
                );
                Ok(view)
            }
            Err(e) => {
                restore(&root, undo);
                Err(e)
            }
        }
    }

    /// Write the starter factory (`ofr init`'s files) into a directory that is
    /// empty or missing, and add it.
    pub async fn new_factory(&self, path: &str, name: &str) -> Result<FactoryView, RuntimeError> {
        let _changing = self.inner.changes.lock().await;
        if name.trim().is_empty() {
            return Err(RuntimeError::Invalid("the factory name must not be empty".into()));
        }
        let root = std::path::absolute(path).map_err(|e| RuntimeError::Invalid(format!("{path}: {e}")))?;
        match std::fs::read_dir(&root) {
            Ok(mut entries) => {
                if entries.next().is_some() {
                    return Err(RuntimeError::Conflict(format!(
                        "{} is not empty; a new factory needs an empty or missing directory",
                        root.display()
                    )));
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(RuntimeError::Invalid(format!("{}: {e}", root.display()))),
        }
        if self.factory(name).is_ok() {
            return Err(RuntimeError::Conflict(format!(
                "a factory named `{name}` is already added"
            )));
        }
        let written = (|| -> std::io::Result<()> {
            for (rel, text) in ofr_ofs::starter(name) {
                write_file(&root, Path::new(rel), text.as_bytes())?;
            }
            Ok(())
        })();
        let added = match written {
            Ok(()) => self.load(&root.to_string_lossy(), None, true).await,
            Err(e) => Err(anyhow::anyhow!("writing the starter factory to {}: {e}", root.display()).into()),
        };
        if added.is_err() {
            // The directory was empty: leave it so.
            if let Ok(entries) = std::fs::read_dir(&root) {
                for entry in entries.flatten() {
                    let p = entry.path();
                    let _ = if p.is_dir() {
                        std::fs::remove_dir_all(&p)
                    } else {
                        std::fs::remove_file(&p)
                    };
                }
            }
        }
        added
    }

    /// Stop hosting a factory. Its files stay where they are. Refused while
    /// any of its tasks is open.
    pub async fn remove_factory(&self, name: &str) -> Result<FactoryView, RuntimeError> {
        let _changing = self.inner.changes.lock().await;
        let removed = {
            let mut factories = self.inner.factories.write().unwrap();
            if !factories.contains_key(name) {
                return Err(RuntimeError::NotFound(format!("no factory named `{name}`")));
            }
            let open = self
                .inner
                .tasks
                .lock()
                .unwrap()
                .values()
                .filter(|t| t.factory.view.name == name && !t.is_try())
                .count();
            if open > 0 {
                return Err(RuntimeError::Conflict(format!(
                    "factory `{name}` has {open} open task(s); cancel them or let them end first"
                )));
            }
            self.inner.adapters.store.delete_factory(name)?;
            factories.remove(name).expect("checked above")
        };
        self.inner.drop_schedules(|(factory, ..)| factory == name);
        crate::github::forget(&self.inner, &removed.view);
        self.inner.prune_copies();
        self.inner.schedule_wake.notify_one();
        tracing::info!(factory = %name, path = %removed.view.path, "factory removed");
        Ok(removed.view.clone())
    }

    /// What AWS and GCP need to trust the factory's runs.
    pub fn factory_identity(&self, name: &str) -> Result<ofr_types::IdentityView, RuntimeError> {
        let loaded = self.loaded(name)?;
        let m = loaded.factory.manifest();
        let issuer = self.inner.issuer.as_ref();
        let mut subjects: Vec<String> = loaded
            .factory
            .resolve()
            .workers
            .keys()
            .map(|w| crate::identity::subject(name, w))
            .collect();
        subjects.sort();
        let p = m.cloud_providers.as_ref();
        Ok(ofr_types::IdentityView {
            issuer: issuer.and_then(|i| i.url()).map(String::from),
            jwks: issuer.map(|i| i.jwks()).unwrap_or(serde_json::json!({"keys": []})),
            subjects,
            aws_role_arn: p.and_then(|p| p.aws.as_ref()).map(|a| a.role_arn.clone()),
            gcp_audience: p.and_then(|p| p.gcp.as_ref()).map(crate::identity::gcp_audience),
        })
    }

    /// Every secret the factory's runs read: those factory.yaml declares, the
    /// logins of the harnesses its workers use, and the clone tokens of the
    /// forges its repositories are on. Whether each has a value and where
    /// from; never the values.
    /// With a `project`, as a task started on that repository reads them.
    pub async fn factory_secrets(&self, name: &str, project: Option<&str>) -> Result<Vec<SecretStatus>, RuntimeError> {
        let loaded = self.loaded(name)?;
        let project = project.map(crate::secrets::project_named).transpose()?;
        let reads = ReadFor {
            factory: name,
            projects: project.as_slice(),
        };
        let a = &self.inner.adapters;
        let m = loaded.factory.manifest();
        let mut wanted: Vec<(String, SecretRole)> =
            m.secrets.iter().map(|s| (s.clone(), SecretRole::Declared)).collect();
        let resolved = loaded.factory.resolve();
        let mut logins: Vec<String> = resolved
            .workers
            .values()
            .chain(resolved.stages.values())
            .map(|s| &s.harness)
            .filter(|h| h.auth.as_ref().is_none_or(|a| a.source != AuthSource::Secret))
            .filter_map(|h| Some(a.harnesses.get(&h.kind)?.login_secrets(h)))
            .flatten()
            .collect();
        // Workers share logins: each is listed once, in its harness's order.
        let mut seen = std::collections::HashSet::new();
        logins.retain(|n| seen.insert(n.clone()));
        wanted.extend(logins.into_iter().map(|n| (n, SecretRole::HarnessLogin)));
        for r in &m.repositories {
            let forge = r.code_forge.as_deref().unwrap_or(DEFAULT_FORGE).to_ascii_lowercase();
            if let Some(t) = a.forges.get(&forge).and_then(|f| f.token_secret()) {
                wanted.push((t.to_string(), SecretRole::CloneToken));
            }
        }
        for r in loaded.factory.runners.values() {
            if let Some(n) = r
                .platform
                .as_ref()
                .and_then(|p| p.linux.as_ref())
                .and_then(|l| l.registry_credential_secret_name.as_ref())
            {
                wanted.push((n.clone(), SecretRole::RegistryCredential));
            }
        }
        let mut seen = HashSet::new();
        let mut out = vec![];
        for (n, role) in wanted.into_iter().filter(|(n, _)| seen.insert(n.clone())) {
            let (source, error) = match self.inner.secrets.source(reads, &n).await {
                Ok(source) => (source, None),
                Err(e) => (None, Some(format!("{e:#}"))),
            };
            out.push(SecretStatus {
                set: source.is_some(),
                source,
                role,
                name: n,
                error,
            });
        }
        Ok(out)
    }

    /// Check the factory at `path` as adding it would: the spec's rules, then
    /// ofr's event sources and the names in alias keys. Nothing is added.
    pub async fn validate(&self, path: &str) -> Result<Validation, RuntimeError> {
        let root = std::path::absolute(path).map_err(|e| RuntimeError::Invalid(format!("{path}: {e}")))?;
        let mut report = ofr_ofs::load(&root).map_err(|e| RuntimeError::Invalid(e.to_string()))?;
        if let Some(f) = &report.factory {
            let mut own = crate::triggers::check(f);
            if own.is_empty() {
                own = self.look_up_aliases(f, true).await.err().unwrap_or_default();
            }
            report.diagnostics.extend(own);
        }
        let valid = report.errors() == 0;
        Ok(Validation {
            valid,
            resolved: report
                .factory
                .filter(|_| valid)
                .map(|f| serde_json::to_value(f.resolve()))
                .transpose()
                .map_err(anyhow::Error::from)?,
            manifest: report.manifest,
            diagnostics: report.diagnostics.iter().map(diagnostic_view).collect(),
        })
    }

    /// The secrets a task with this target and these repositories would miss.
    /// Nothing is started, and no value is returned.
    pub async fn check_start(&self, name: &str, start: &CheckStart) -> Result<StartCheck, RuntimeError> {
        let loaded = self.loaded(name)?;
        let a = &self.inner.adapters;
        let (root, entry) = crate::runtime::plan(&loaded, &start.target, "")?;
        let repos = crate::runtime::launch_repos(&loaded.factory, &start.repos)?;
        let projects = crate::runtime::projects(&repos, None, None);
        let reads = ReadFor {
            factory: name,
            projects: &projects,
        };
        let resolved = loaded.factory.resolve();

        // Every secret some worker's run reads, with the names that would do.
        let mut wanted: Vec<MissingSecret> = vec![];
        let mut want = |names: Vec<String>, role: SecretRole, worker: Option<&str>, required: bool| {
            let i = wanted.iter().position(|w| w.names == names).unwrap_or_else(|| {
                wanted.push(MissingSecret {
                    names,
                    role,
                    required: false,
                    workers: vec![],
                    error: None,
                });
                wanted.len() - 1
            });
            wanted[i].required |= required;
            if let Some(w) = worker
                && !wanted[i].workers.iter().any(|x| x == w)
            {
                wanted[i].workers.push(w.to_string());
            }
        };
        // The task's own runs are the root's and, in a blueprint, its stages';
        // any other worker runs only if an agent spawns it.
        let stages: HashSet<&str> = resolved
            .stages
            .values()
            .filter(|_| entry.is_some())
            .map(|s| s.worker.as_str())
            .collect();
        for spec in resolved.workers.values() {
            let worker = spec.worker.as_str();
            let own = worker == root || stages.contains(worker);
            for n in &spec.secrets {
                want(vec![n.clone()], SecretRole::Declared, Some(worker), own);
            }
            let login: Vec<String> = match &spec.harness.auth {
                Some(auth) if auth.source == AuthSource::Secret => auth.secret_name.iter().cloned().collect(),
                _ => a
                    .harnesses
                    .get(&spec.harness.kind)
                    .map(|h| h.login_secrets(&spec.harness))
                    .unwrap_or_default(),
            };
            if !login.is_empty() {
                want(login, SecretRole::HarnessLogin, Some(worker), own);
            }
            if let Some(n) = spec
                .runner
                .as_ref()
                .and_then(|r| r.spec.platform.as_ref())
                .and_then(|p| p.linux.as_ref())
                .and_then(|l| l.registry_credential_secret_name.as_ref())
            {
                want(vec![n.clone()], SecretRole::RegistryCredential, Some(worker), own);
            }
        }
        for r in repos
            .iter()
            .chain(resolved.workers.get(&root).into_iter().flat_map(|s| &s.repositories))
        {
            let forge = r.code_forge.as_deref().unwrap_or(DEFAULT_FORGE).to_ascii_lowercase();
            if let Some(t) = a.forges.get(&forge).and_then(|f| f.token_secret()) {
                want(vec![t.to_string()], SecretRole::CloneToken, None, false);
            }
        }

        let mut missing = vec![];
        for mut w in wanted {
            let mut set = false;
            for n in &w.names {
                match self.inner.secrets.source(reads, n).await {
                    Ok(source) => set |= source.is_some(),
                    // A run that cannot read the store ends, whatever else is set.
                    Err(e) => w.error = Some(format!("{e:#}")),
                }
            }
            if !set || w.error.is_some() {
                missing.push(w);
            }
        }
        missing.sort_by_key(|m| !m.required);
        Ok(StartCheck {
            ready: !missing.iter().any(|m| m.required),
            missing,
        })
    }

    /// factory.yaml as parsed, and the resolved factory (`ofr config`).
    pub fn factory_config(&self, name: &str) -> Result<FactoryConfig, RuntimeError> {
        let loaded = self.loaded(name)?;
        let f = &loaded.factory;
        Ok(FactoryConfig {
            manifest: f.document("factory.yaml").cloned().unwrap_or_default(),
            resolved: serde_json::to_value(f.resolve()).map_err(anyhow::Error::from)?,
        })
    }
}

fn diagnostic_view(d: &ofr_ofs::Diagnostic) -> DiagnosticView {
    DiagnosticView {
        severity: if d.is_error() {
            DiagnosticSeverity::Error
        } else {
            DiagnosticSeverity::Warning
        },
        file: d.file.to_string_lossy().replace('\\', "/"),
        line: d.line,
        column: d.column,
        rule: d.rule.clone(),
        message: d.message.clone(),
        help: d.help.clone(),
    }
}

/// One file to write (`Some`) or delete (`None`), relative to the root.
struct Op {
    rel: PathBuf,
    content: Option<Vec<u8>>,
}

impl Op {
    fn apply(&self, root: &Path) -> std::io::Result<()> {
        match &self.content {
            Some(c) => write_file(root, &self.rel, c),
            None => remove_file(root, &self.rel),
        }
    }
}

/// Check a change set's paths and bases against the factory at `root`.
fn plan(root: &Path, changes: &FactoryChanges) -> Result<Vec<Op>, RuntimeError> {
    if changes.writes.is_empty() && changes.deletes.is_empty() {
        return Err(RuntimeError::Invalid("the change writes and deletes nothing".into()));
    }
    let mut seen = HashSet::new();
    let mut ops = vec![];
    let paths = changes
        .writes
        .iter()
        .map(|w| (&w.path, w.base.as_deref(), Some(&w.content)))
        .chain(changes.deletes.iter().map(|d| (&d.path, Some(d.base.as_str()), None)));
    for (path, base, content) in paths {
        let rel = tree_path(path).map_err(RuntimeError::Invalid)?;
        if !seen.insert(rel.clone()) {
            return Err(RuntimeError::Invalid(format!(
                "{path} appears more than once in the change"
            )));
        }
        no_symlinks(root, &rel).map_err(RuntimeError::Invalid)?;
        if let Some(c) = content
            && c.len() > MAX_FILE_BYTES
        {
            return Err(RuntimeError::Invalid(format!(
                "{path} is {} bytes; files are at most {MAX_FILE_BYTES}",
                c.len()
            )));
        }
        let full = root.join(&rel);
        if full.is_dir() {
            return Err(RuntimeError::Invalid(format!("{path} is a directory")));
        }
        let now = match std::fs::read(&full) {
            Ok(b) => Some(sha256(&b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(anyhow::anyhow!("reading {path}: {e}").into()),
        };
        match (base, now) {
            (None, Some(_)) => {
                return Err(RuntimeError::Conflict(format!(
                    "{path} already exists; read it and send its sha256 as the base"
                )));
            }
            (Some(_), None) => {
                return Err(RuntimeError::Conflict(format!("{path} no longer exists")));
            }
            (Some(b), Some(n)) if !b.eq_ignore_ascii_case(&n) => {
                return Err(RuntimeError::Conflict(format!(
                    "{path} changed since it was read; read it again"
                )));
            }
            _ => {}
        }
        ops.push(Op {
            rel,
            content: content.map(|c| c.as_bytes().to_vec()),
        });
    }
    Ok(ops)
}

/// A path inside a factory tree (§2): relative, `/` between parts, no `.` or
/// `..`, under one of the tree's entries.
fn tree_path(path: &str) -> Result<PathBuf, String> {
    let bad = |why: &str| Err(format!("{path:?} is not a path in the factory tree: {why}"));
    if path.is_empty() {
        return bad("it is empty");
    }
    if path.contains('\\') || path.contains('\0') {
        return bad("it holds a backslash or NUL");
    }
    let parts: Vec<&str> = path.split('/').collect();
    if parts.iter().any(|p| p.is_empty() || *p == "." || *p == "..") {
        return bad("every part must be a name (no empty part, `.` or `..`, and no leading `/`)");
    }
    if !FACTORY_ENTRIES.contains(&parts[0]) {
        return bad(&format!("it must start with one of {}", FACTORY_ENTRIES.join(", ")));
    }
    match (parts[0], parts.len()) {
        ("factory.yaml", 1) => {}
        ("factory.yaml", _) => return bad("factory.yaml is a file"),
        (_, 1) => return bad("it names a directory, not a file"),
        _ => {}
    }
    Ok(parts.iter().collect())
}

/// Refuse a path that goes through a symlink (§2: symlinks SHOULD NOT be followed).
pub(crate) fn no_symlinks(root: &Path, rel: &Path) -> Result<(), String> {
    let mut p = root.to_path_buf();
    for part in rel.components() {
        p.push(part);
        if let Ok(m) = std::fs::symlink_metadata(&p)
            && m.file_type().is_symlink()
        {
            return Err(format!(
                "{} goes through a symlink, which ofr does not follow",
                rel.display()
            ));
        }
    }
    Ok(())
}

fn walk(root: &Path, rel: &Path, out: &mut Vec<FactoryFileView>) -> std::io::Result<()> {
    let full = root.join(rel);
    let Ok(meta) = std::fs::symlink_metadata(&full) else {
        return Ok(());
    };
    if meta.is_file() {
        let bytes = std::fs::read(&full)?;
        out.push(FactoryFileView {
            path: rel.to_string_lossy().replace('\\', "/"),
            size: bytes.len() as u64,
            sha256: sha256(&bytes),
        });
    } else if meta.is_dir() {
        for entry in std::fs::read_dir(&full)? {
            walk(root, &rel.join(entry?.file_name()), out)?;
        }
    }
    Ok(())
}

/// Write a file by writing a temporary file next to it and renaming it.
fn write_file(root: &Path, rel: &Path, content: &[u8]) -> std::io::Result<()> {
    let full = root.join(rel);
    let parent = full.parent().expect("a tree path has a parent");
    std::fs::create_dir_all(parent)?;
    let tmp = parent.join(format!(".ofr-{}.tmp", uuid::Uuid::new_v4().simple()));
    std::fs::write(&tmp, content)?;
    std::fs::rename(&tmp, &full).inspect_err(|_| {
        let _ = std::fs::remove_file(&tmp);
    })
}

/// Remove a file, and then any directories it leaves empty, up to the root.
fn remove_file(root: &Path, rel: &Path) -> std::io::Result<()> {
    let full = root.join(rel);
    match std::fs::remove_file(&full) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    let mut dir = full.parent();
    while let Some(d) = dir {
        if d == root || std::fs::remove_dir(d).is_err() {
            break;
        }
        dir = d.parent();
    }
    Ok(())
}

/// Put files back as they were before a change.
fn restore(root: &Path, undo: Vec<(PathBuf, Option<Vec<u8>>)>) {
    for (rel, old) in undo.into_iter().rev() {
        let r = match old {
            Some(bytes) => write_file(root, &rel, &bytes),
            None => remove_file(root, &rel),
        };
        if let Err(e) = r {
            tracing::error!(path = %root.join(&rel).display(), error = %e, "could not undo a factory change");
        }
    }
}

fn sha256(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}

/// A scratch directory, removed when dropped.
pub(crate) struct Scratch(pub PathBuf);

impl Scratch {
    /// Leave the directory where it is.
    pub fn keep(mut self) {
        self.0 = PathBuf::new();
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tree_paths() {
        assert!(tree_path("factory.yaml").is_ok());
        assert!(tree_path("workers/foreman.md").is_ok());
        assert!(tree_path("skills/review/SKILL.md").is_ok());
        for bad in [
            "",
            "/factory.yaml",
            "workers",
            "workers/../factory.yaml",
            "workers/./a.md",
            "workers//a.md",
            "README.md",
            ".git/config",
            "factory.yaml/x",
            "workers\\a.md",
        ] {
            assert!(tree_path(bad).is_err(), "{bad} should be refused");
        }
    }

    #[test]
    fn plans_check_bases() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("workers")).unwrap();
        std::fs::write(dir.path().join("workers/a.md"), "a").unwrap();
        let a = sha256(b"a");
        let write = |path: &str, base: Option<&str>| FactoryChanges {
            writes: vec![ofr_types::FileWrite {
                path: path.into(),
                content: "x".into(),
                base: base.map(Into::into),
            }],
            ..Default::default()
        };
        assert!(plan(dir.path(), &write("workers/a.md", Some(&a))).is_ok());
        assert!(matches!(
            plan(dir.path(), &write("workers/a.md", None)),
            Err(RuntimeError::Conflict(_))
        ));
        assert!(matches!(
            plan(dir.path(), &write("workers/a.md", Some("00"))),
            Err(RuntimeError::Conflict(_))
        ));
        assert!(plan(dir.path(), &write("workers/b.md", None)).is_ok());
        assert!(matches!(
            plan(dir.path(), &write("workers/b.md", Some(&a))),
            Err(RuntimeError::Conflict(_))
        ));
        assert!(matches!(
            plan(dir.path(), &FactoryChanges::default()),
            Err(RuntimeError::Invalid(_))
        ));
    }

    #[test]
    fn removing_a_file_removes_empty_directories() {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), Path::new("skills/x/SKILL.md"), b"hi").unwrap();
        remove_file(dir.path(), Path::new("skills/x/SKILL.md")).unwrap();
        assert!(!dir.path().join("skills").exists());
        assert!(dir.path().exists());
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), dir.path().join("workers")).unwrap();
        assert!(no_symlinks(dir.path(), Path::new("workers/a.md")).is_err());
    }
}
