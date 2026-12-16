//! Network policy (§5.1): which hosts a run may reach.
//!
//! The runner enforces it; this module only decides. A run with no policy has
//! no [`EgressPolicy`] and its sandbox keeps its normal network. A run with one
//! reaches its platform hosts and what the policy allows, and nothing else.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex};

use ofr_ofs::model::NetworkPolicy;

/// The hosts one run may reach.
///
/// - `{}` allows platform hosts only (§5.1: "denies all non-platform egress").
/// - With `allowedHosts`, it allows platform hosts plus `allowedHosts` minus
///   `deniedHosts`.
/// - With only `deniedHosts`, it allows everything except `deniedHosts`
///   (Warp's reading; the spec is silent).
///
/// Platform hosts are always allowed, and `deniedHosts` cannot remove them
/// (Warp). Hosts match literally and case-insensitively: `github.com` does not
/// cover `api.github.com`, and an IP address matches only itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EgressPolicy {
    /// `None` allows every host not denied.
    allowed: Option<BTreeSet<String>>,
    denied: BTreeSet<String>,
    platform: BTreeSet<String>,
}

impl EgressPolicy {
    /// The rules for a resolved `networkPolicy` and the run's platform hosts.
    pub fn new(policy: &NetworkPolicy, platform: impl IntoIterator<Item = String>) -> Self {
        let set = |hosts: &Option<Vec<String>>| -> BTreeSet<String> {
            hosts.iter().flatten().map(|h| normalize(h)).collect()
        };
        let denied = set(&policy.denied_hosts);
        let allowed = match &policy.allowed_hosts {
            None if !denied.is_empty() => None,
            hosts => Some(set(hosts)),
        };
        Self {
            allowed,
            denied,
            platform: platform.into_iter().map(|h| normalize(&h)).collect(),
        }
    }

    /// Whether the run may connect to `host`.
    pub fn allows(&self, host: &str) -> bool {
        let host = normalize(host);
        if self.platform.contains(&host) {
            return true;
        }
        !self.denied.contains(&host) && self.allowed.as_ref().is_none_or(|a| a.contains(&host))
    }

    /// The platform hosts, for diagnostics.
    pub fn platform(&self) -> impl Iterator<Item = &str> {
        self.platform.iter().map(String::as_str)
    }
}

/// Lowercase, without IPv6 brackets or a trailing dot.
fn normalize(host: &str) -> String {
    let h = host.trim();
    let h = h.strip_prefix('[').and_then(|h| h.strip_suffix(']')).unwrap_or(h);
    h.trim_end_matches('.').to_ascii_lowercase()
}

/// The host of an `http(s)://` URL, such as an MCP server's.
pub fn url_host(url: &str) -> Option<String> {
    let rest = url.split_once("://")?.1;
    let authority = rest.split(['/', '?', '#']).next()?;
    let authority = authority.rsplit_once('@').map_or(authority, |(_, a)| a);
    let host = if let Some(v6) = authority.strip_prefix('[') {
        v6.split_once(']')?.0
    } else {
        authority.split(':').next()?
    };
    (!host.is_empty()).then(|| normalize(host))
}

/// A run's network policy as the runner receives it: the rules, and where to
/// report a refused host.
#[derive(Clone)]
pub struct Egress {
    pub policy: Arc<EgressPolicy>,
    blocked: Arc<dyn Fn(&str) + Send + Sync>,
    reported: Arc<Mutex<BTreeSet<String>>>,
}

impl Egress {
    pub fn new(policy: EgressPolicy, blocked: impl Fn(&str) + Send + Sync + 'static) -> Self {
        Self {
            policy: Arc::new(policy),
            blocked: Arc::new(blocked),
            reported: Arc::default(),
        }
    }

    /// Whether the run may connect to `host`. A refusal is reported once per host.
    pub fn check(&self, host: &str) -> bool {
        if self.policy.allows(host) {
            return true;
        }
        let host = normalize(host);
        if self.reported.lock().unwrap().insert(host.clone()) {
            (self.blocked)(&host);
        }
        false
    }
}

impl fmt::Debug for Egress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Egress")
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(allowed: Option<&[&str]>, denied: Option<&[&str]>) -> EgressPolicy {
        let v = |h: Option<&[&str]>| h.map(|h| h.iter().map(|s| s.to_string()).collect());
        EgressPolicy::new(
            &NetworkPolicy {
                allowed_hosts: v(allowed),
                denied_hosts: v(denied),
            },
            ["api.anthropic.com".to_string()],
        )
    }

    #[test]
    fn an_empty_policy_allows_platform_hosts_only() {
        let p = policy(None, None);
        assert!(p.allows("api.anthropic.com"));
        assert!(!p.allows("example.com"));
        let p = policy(Some(&[]), Some(&[]));
        assert!(!p.allows("example.com"));
    }

    #[test]
    fn allowed_hosts_add_to_platform_hosts_and_denied_hosts_win() {
        let p = policy(Some(&["crates.io", "example.com"]), Some(&["example.com"]));
        assert!(p.allows("crates.io"));
        assert!(p.allows("CRATES.IO."));
        assert!(!p.allows("example.com"));
        assert!(!p.allows("static.crates.io"));
        assert!(p.allows("api.anthropic.com"));
    }

    #[test]
    fn denied_hosts_alone_allow_everything_else() {
        let p = policy(None, Some(&["api.openai.com"]));
        assert!(!p.allows("api.openai.com"));
        assert!(p.allows("example.com"));
    }

    #[test]
    fn denied_hosts_cannot_remove_platform_hosts() {
        let p = policy(None, Some(&["api.anthropic.com"]));
        assert!(p.allows("api.anthropic.com"));
    }

    #[test]
    fn ip_addresses_match_literally() {
        let p = policy(Some(&["10.0.0.1", "::1"]), None);
        assert!(p.allows("10.0.0.1"));
        assert!(p.allows("[::1]"));
        assert!(!p.allows("10.0.0.2"));
    }

    #[test]
    fn url_hosts() {
        assert_eq!(
            url_host("https://mcp.example.com/sse").as_deref(),
            Some("mcp.example.com")
        );
        assert_eq!(url_host("http://u:p@Host.io:8080?x").as_deref(), Some("host.io"));
        assert_eq!(url_host("http://[::1]:9/").as_deref(), Some("::1"));
        assert_eq!(url_host("not a url"), None);
    }

    #[test]
    fn a_refused_host_is_reported_once() {
        let seen = Arc::new(Mutex::new(vec![]));
        let s = seen.clone();
        let e = Egress::new(policy(None, None), move |h| s.lock().unwrap().push(h.to_string()));
        assert!(!e.check("Example.com"));
        assert!(!e.check("example.com"));
        assert!(e.check("api.anthropic.com"));
        assert_eq!(*seen.lock().unwrap(), ["example.com"]);
    }
}
