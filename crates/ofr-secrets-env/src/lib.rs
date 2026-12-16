//! ofr-secrets-env: secret values from ofrd's own environment.
//!
//! A secret named `GITHUB_TOKEN` resolves to ofrd's `GITHUB_TOKEN` variable,
//! for every factory alike.
//! Tools that inject secrets into a process's environment work on top, for
//! example `varlock run -- ofrd`.

use std::collections::HashMap;

use async_trait::async_trait;
use ofr_core::Secrets;
use ofr_types::SecretSource;

/// Reads secrets from the process environment, or from a fixed map in tests.
#[derive(Debug, Default)]
pub struct EnvSecrets {
    fixed: Option<HashMap<String, String>>,
}

impl EnvSecrets {
    /// Secrets from ofrd's environment.
    pub fn new() -> Self {
        Self { fixed: None }
    }

    /// Secrets from a fixed map instead of the environment.
    pub fn from_map(map: HashMap<String, String>) -> Self {
        Self { fixed: Some(map) }
    }
}

impl EnvSecrets {
    /// The value of `name`; an empty value counts as missing.
    pub fn value(&self, name: &str) -> Option<String> {
        match &self.fixed {
            Some(m) => m.get(name).cloned(),
            None => std::env::var(name).ok(),
        }
        .filter(|v| !v.is_empty())
    }
}

#[async_trait]
impl Secrets for EnvSecrets {
    async fn get(&self, _factory: &str, name: &str) -> anyhow::Result<Option<String>> {
        Ok(self.value(name))
    }

    async fn source(&self, _factory: &str, name: &str) -> anyhow::Result<Option<SecretSource>> {
        Ok(self.value(name).map(|_| SecretSource::Environment))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_values_count_as_missing() {
        let s = EnvSecrets::from_map(HashMap::from([("A".into(), "x".into()), ("B".into(), String::new())]));
        assert_eq!(s.value("A").as_deref(), Some("x"));
        assert_eq!(s.value("B"), None);
        assert_eq!(s.value("C"), None);
    }
}
