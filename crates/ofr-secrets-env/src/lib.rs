//! ofr-secrets-env: secret values from ofrd's own environment.
//!
//! A secret named `GITHUB_TOKEN` resolves to ofrd's `GITHUB_TOKEN` variable,
//! for every factory alike.
//! Tools that inject secrets into a process's environment work on top, for
//! example `varlock run -- ofrd`.

use std::collections::HashMap;

use ofr_core::Secrets;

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

impl Secrets for EnvSecrets {
    fn get(&self, _factory: &str, name: &str) -> Option<String> {
        match &self.fixed {
            Some(m) => m.get(name).cloned(),
            None => std::env::var(name).ok(),
        }
        .filter(|v| !v.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_values_count_as_missing() {
        let s = EnvSecrets::from_map(HashMap::from([("A".into(), "x".into()), ("B".into(), String::new())]));
        assert_eq!(s.get("f", "A").as_deref(), Some("x"));
        assert_eq!(s.get("f", "B"), None);
        assert_eq!(s.get("f", "C"), None);
        assert!(s.put("f", "A", Some("y")).is_err());
    }
}
