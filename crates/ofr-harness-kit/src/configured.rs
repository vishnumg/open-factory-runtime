//! Agents ofr knows only from ofrd.toml, such as `[acp.<type>]`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::anyhow;
use ofr_core::{HarnessAuthValue, HarnessSession, Mount};
use ofr_types::ActivityKind;

/// What ofrd.toml says about any configured agent.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Configured {
    /// The `harness.type` factories use for it.
    pub kind: String,
    /// The command that starts it, in the sandbox.
    pub command: Vec<String>,
    /// Host paths mounted read-only at the same path in the sandbox.
    pub mounts: Vec<PathBuf>,
    /// The variables it logs in with. The first takes the value of the
    /// harness's `auth` secret.
    pub login_secrets: Vec<String>,
    /// The hosts it connects to.
    pub hosts: Vec<String>,
    /// Its other settings.
    pub env: BTreeMap<String, String>,
}

impl Configured {
    pub fn mounts(&self) -> Vec<Mount> {
        let same = |p: &PathBuf| Mount {
            host: p.clone(),
            container: p.to_string_lossy().into_owned(),
            read_only: true,
        };
        self.mounts.iter().map(same).collect()
    }

    /// The agent's environment: its settings, and its login from the harness's
    /// `auth` or ofrd's secrets.
    pub fn env(&self, s: &HarnessSession) -> anyhow::Result<Vec<(String, String)>> {
        let mut env = vec![("HOME".to_string(), s.user.home.clone())];
        env.extend(self.env.iter().map(|(k, v)| (k.clone(), v.clone())));
        match &s.auth {
            HarnessAuthValue::Secret(v) => {
                let name = self.login_secrets.first().ok_or_else(|| {
                    anyhow!(
                        "the harness's `auth` names a secret, but ofrd.toml does not say which variable `{}` logs \
                         in with; set login_secrets",
                        self.kind
                    )
                })?;
                env.push((name.clone(), v.clone()));
            }
            HarnessAuthValue::Environment(vars) => {
                if vars.is_empty() && !self.login_secrets.is_empty() {
                    (s.emit)(ActivityKind::Notice {
                        message: format!(
                            "no {} login for this factory: set {} where ofrd reads secrets (its environment), or \
                             give the harness `auth` a secret",
                            self.kind,
                            self.login_secrets.join(" or ")
                        ),
                    });
                }
                env.extend(vars.iter().cloned());
            }
        }
        Ok(env)
    }
}
