//! ofr-secrets-local: secret values set through ofrd's API.
//!
//! Each factory's values are one JSON file, `<dir>/<factory>.json`, readable
//! by ofrd's user only (0600, in a 0700 directory), like Docker's and kubectl's
//! credential files. The store sits on top of another one, usually ofrd's
//! environment, which wins: a value set where ofrd starts is never shadowed.
//!
//! This is the first store that can be written; stores that keep values
//! elsewhere, such as a vault shared by several ofrd hosts, implement the same
//! [`Secrets`] slot.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::RwLock;

use anyhow::{Context, anyhow, bail};
use ofr_core::{SecretSource, Secrets};

/// Values kept per factory in a directory, under another store.
pub struct LocalSecrets {
    dir: PathBuf,
    under: Box<dyn Secrets>,
    values: RwLock<HashMap<String, BTreeMap<String, String>>>,
}

impl LocalSecrets {
    /// Open the store in `dir`, creating it, and read every factory's file.
    /// `under` is consulted first and wins.
    pub fn open(dir: &Path, under: impl Secrets + 'static) -> anyhow::Result<Self> {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .with_context(|| format!("creating {}", dir.display()))?;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
            .with_context(|| format!("restricting {}", dir.display()))?;
        let mut values = HashMap::new();
        for entry in fs::read_dir(dir).with_context(|| format!("reading {}", dir.display()))? {
            let path = entry?.path();
            let Some(factory) = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_suffix(".json"))
            else {
                continue;
            };
            let text = fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
            let map: BTreeMap<String, String> =
                serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
            values.insert(factory.to_string(), map);
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            under: Box::new(under),
            values: RwLock::new(values),
        })
    }

    fn file(&self, factory: &str) -> anyhow::Result<PathBuf> {
        let ok = !factory.is_empty()
            && !factory.starts_with('.')
            && factory.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c));
        if !ok {
            bail!("`{factory}` cannot name a secrets file");
        }
        Ok(self.dir.join(format!("{factory}.json")))
    }

    /// Write `map` for `factory` through a temporary file, so a crash leaves
    /// the old file or the new one; an empty map removes the file.
    fn save(&self, factory: &str, map: &BTreeMap<String, String>) -> anyhow::Result<()> {
        let path = self.file(factory)?;
        if map.is_empty() {
            return match fs::remove_file(&path) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    Err(e).with_context(|| format!("removing {}", path.display()))
                }
                _ => Ok(()),
            };
        }
        let tmp = path.with_extension("json.tmp");
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)
            .with_context(|| format!("writing {}", tmp.display()))?;
        f.write_all(&serde_json::to_vec_pretty(map)?)?;
        f.sync_all()?;
        fs::rename(&tmp, &path).with_context(|| format!("writing {}", path.display()))?;
        Ok(())
    }

    fn stored(&self, factory: &str, name: &str) -> Option<String> {
        self.values.read().unwrap().get(factory)?.get(name).cloned()
    }
}

impl Secrets for LocalSecrets {
    fn get(&self, factory: &str, name: &str) -> Option<String> {
        self.under.get(factory, name).or_else(|| self.stored(factory, name))
    }

    fn source(&self, factory: &str, name: &str) -> Option<SecretSource> {
        if let Some(s) = self.under.source(factory, name) {
            return Some(s);
        }
        self.stored(factory, name).map(|_| SecretSource::Stored)
    }

    fn put(&self, factory: &str, name: &str, value: Option<&str>) -> anyhow::Result<()> {
        if value.is_some_and(str::is_empty) {
            return Err(anyhow!("a secret's value cannot be empty"));
        }
        let mut all = self.values.write().unwrap();
        let mut map = all.get(factory).cloned().unwrap_or_default();
        match value {
            Some(v) => map.insert(name.to_string(), v.to_string()),
            None => map.remove(name),
        };
        self.save(factory, &map)?;
        if map.is_empty() {
            all.remove(factory);
        } else {
            all.insert(factory.to_string(), map);
        }
        Ok(())
    }

    fn forget(&self, factory: &str) -> anyhow::Result<()> {
        let mut all = self.values.write().unwrap();
        self.save(factory, &BTreeMap::new())?;
        all.remove(factory);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use ofr_secrets_env::EnvSecrets;

    use super::*;

    fn env(pairs: &[(&str, &str)]) -> EnvSecrets {
        EnvSecrets::from_map(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<HashMap<_, _>>(),
        )
    }

    #[test]
    fn stores_values_per_factory_and_keeps_them_across_opens() {
        let dir = tempfile::tempdir().unwrap();
        let s = LocalSecrets::open(dir.path(), env(&[])).unwrap();
        s.put("a", "TOKEN", Some("one")).unwrap();
        assert_eq!(s.get("a", "TOKEN").as_deref(), Some("one"));
        assert_eq!(s.get("b", "TOKEN"), None);
        assert_eq!(s.source("a", "TOKEN"), Some(SecretSource::Stored));
        let mode = fs::metadata(dir.path().join("a.json")).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);

        let again = LocalSecrets::open(dir.path(), env(&[])).unwrap();
        assert_eq!(again.get("a", "TOKEN").as_deref(), Some("one"));
        again.put("a", "TOKEN", None).unwrap();
        assert!(!dir.path().join("a.json").exists());
        assert_eq!(again.source("a", "TOKEN"), None);
    }

    #[test]
    fn the_store_underneath_wins() {
        let dir = tempfile::tempdir().unwrap();
        let s = LocalSecrets::open(dir.path(), env(&[("TOKEN", "from-env")])).unwrap();
        s.put("a", "TOKEN", Some("stored")).unwrap();
        assert_eq!(s.get("a", "TOKEN").as_deref(), Some("from-env"));
        assert_eq!(s.source("a", "TOKEN"), Some(SecretSource::Environment));
    }

    #[test]
    fn forgets_a_removed_factory_and_refuses_odd_names() {
        let dir = tempfile::tempdir().unwrap();
        let s = LocalSecrets::open(dir.path(), env(&[])).unwrap();
        s.put("a", "X", Some("1")).unwrap();
        s.forget("a").unwrap();
        assert_eq!(s.get("a", "X"), None);
        assert!(!dir.path().join("a.json").exists());
        assert!(s.put("../etc", "X", Some("1")).is_err());
        assert!(s.put("a", "X", Some("")).is_err());
    }
}
