//! ofrd's configuration: one TOML file, `$XDG_CONFIG_HOME/ofr/ofrd.toml`.
//!
//! Everything here is ofr's own setting; the spec defines none of it. Unknown
//! keys are rejected, and secret values never go in this file: secrets come
//! from ofrd's environment.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context, anyhow};
use serde::Deserialize;

/// A compute shape.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Shape {
    pub vcpus: u32,
    pub memory_gb: u32,
}

/// Settings for the code forges ofrd clones repositories from.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Forges {
    pub github: Option<GitHubForge>,
}

/// `[forges.github]`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitHubForge {
    /// The secret, by name, whose value authenticates clones of private
    /// repositories. Default: `GITHUB_TOKEN`.
    pub token_secret: Option<String>,
}

/// Where ofrd reads secrets besides its own environment.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretStores {
    pub infisical: Option<InfisicalStore>,
}

/// `[secrets.infisical]`: an Infisical project, read with a machine identity
/// whose Universal Auth client id and secret are in ofrd's environment.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InfisicalStore {
    /// The instance. Default: Infisical Cloud, `https://app.infisical.com`.
    pub url: Option<String>,
    /// The project's id.
    pub project_id: String,
    /// The environment's slug, such as `prod`.
    pub environment: String,
    /// The folder, where `{factory}` stands for the factory's name. Default: `/`.
    pub path: Option<String>,
}

/// `[acp.<type>]`: an agent that speaks the Agent Client Protocol, which
/// factories use as `harness: {type: <type>}`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcpAgent {
    /// The command that starts the agent in the sandbox, such as `["goose", "acp"]`.
    pub command: Vec<String>,
    /// Host paths mounted read-only at the same path in the sandbox. Default:
    /// none, for an agent in the runner's image.
    #[serde(default)]
    pub mounts: Vec<PathBuf>,
    /// The secrets, by name, the agent logs in with. The first is the variable
    /// that takes the value of a harness's `auth` secret.
    #[serde(default)]
    pub login_secrets: Vec<String>,
    /// The hosts the agent connects to: a run with a networkPolicy may always
    /// reach them.
    #[serde(default)]
    pub hosts: Vec<String>,
    /// The agent's other settings. Not for secrets.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// The ACP authentication method to use, for an agent that asks for one.
    pub auth_method: Option<String>,
}

/// `[uhp.<type>]`: a server that speaks the Unified Harness Protocol, which
/// factories use as `harness: {type: <type>}`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UhpServer {
    /// The command that starts the server in the sandbox.
    pub command: Vec<String>,
    /// The port the server listens on, in the sandbox.
    pub port: u16,
    /// The UHP base to configure each run's harness on, such as `hermes`.
    /// Default: the one harness the server has.
    pub base: Option<String>,
    /// The variable the server reads its API key from. ofr makes up a key for each run.
    pub token_env: Option<String>,
    /// As for `[acp.<type>]`.
    #[serde(default)]
    pub mounts: Vec<PathBuf>,
    #[serde(default)]
    pub login_secrets: Vec<String>,
    #[serde(default)]
    pub hosts: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

/// `[langfuse]`: export traces to a Langfuse instance. The keys come from
/// ofrd's environment under Langfuse's own names: `LANGFUSE_SECRET_KEY`, and
/// `LANGFUSE_PUBLIC_KEY` for an instance that predates Langfuse v4.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Langfuse {
    /// The instance, such as `http://localhost:3000` or `https://cloud.langfuse.com`.
    pub url: String,
    /// The project's id. With it, ofrd authenticates as Langfuse v4 asks: the
    /// secret key as a bearer token and the id in a header. Without it, with
    /// the public and secret keys as Basic credentials, as earlier versions ask.
    pub project_id: Option<String>,
}

/// The contents of ofrd.toml. Every key is optional.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The control socket. Default: `$OFR_SOCKET`, else `$XDG_RUNTIME_DIR/ofr/ofrd.sock`.
    pub socket: Option<PathBuf>,
    /// The store and blobs. Default: `$XDG_DATA_HOME/ofr`.
    pub data_dir: Option<PathBuf>,
    /// The claude binary mounted into sandboxes. Default: `claude` on PATH.
    pub claude_path: Option<PathBuf>,
    /// The codex mounted into sandboxes. Default: `codex` on PATH, if any.
    pub codex_path: Option<PathBuf>,
    /// The Gemini CLI mounted into sandboxes. Default: `gemini` on PATH, if any.
    pub gemini_path: Option<PathBuf>,
    /// The pi mounted into sandboxes. Default: `pi` on PATH, if any.
    pub pi_path: Option<PathBuf>,
    /// The Node.js mounted with agents that need it. Default: `node` on PATH.
    pub node_path: Option<PathBuf>,
    /// Other agents, by harness type, through the Agent Client Protocol.
    #[serde(default)]
    pub acp: BTreeMap<String, AcpAgent>,
    /// Other agents, by harness type, through the Unified Harness Protocol.
    #[serde(default)]
    pub uhp: BTreeMap<String, UhpServer>,
    /// The image for a run whose run spec names no runner. Default: `ubuntu:24.04`.
    pub default_image: Option<String>,
    /// The shape for a runner without `instanceShape`. Default: 2 vCPUs, 4 GB.
    pub default_shape: Option<Shape>,
    /// Where the agent control server listens. Default: Docker's bridge gateway, any port.
    pub control_listen: Option<SocketAddr>,
    /// The host name sandboxes use for it. Default: `host.docker.internal`.
    pub control_host: Option<String>,
    /// Code forges. Default: `github`, with the `GITHUB_TOKEN` secret when set.
    pub forges: Option<Forges>,
    /// Secret stores read after ofrd's environment. Default: none.
    pub secrets: Option<SecretStores>,
    /// Where the ingress listener accepts webhook deliveries (§5.6), such as
    /// `127.0.0.1:8088`. Off when absent. It serves only `/hooks/...`, never `/v1`.
    pub ingress_listen: Option<SocketAddr>,
    /// The public base URL senders use to reach the ingress, such as a tunnel's
    /// `https://ofr.example.com`. Default: `http://` and `ingress_listen`.
    pub ingress_url: Option<String>,
    /// Where the opt-in TCP listener serves the `/v1` API, such as
    /// `127.0.0.1:7420`, like dockerd's `-H tcp://`. Off when absent. Every
    /// request on it needs the token.
    pub api_listen: Option<SocketAddr>,
    /// The environment variable, by name, that holds the TCP listener's
    /// bearer token. Required with `api_listen`.
    pub api_token_secret: Option<String>,
    /// A PEM certificate chain: with `api_tls_key`, the TCP listener speaks TLS.
    pub api_tls_cert: Option<PathBuf>,
    /// The PEM private key for `api_tls_cert`.
    pub api_tls_key: Option<PathBuf>,
    /// Origins a browser app may call the TCP listener from, such as
    /// `http://localhost:5173`. Default: none, so no CORS headers.
    #[serde(default)]
    pub api_cors_origins: Vec<String>,
    /// Minutes a conversation with the foreman waits for your message before
    /// its sandbox sleeps (stopped, kept; your next message wakes it). Default: 30.
    pub conversation_sleep_minutes: Option<u64>,
    /// Days a conversation waits for your message before it ends SUCCEEDED. Default: 7.
    pub conversation_end_days: Option<u64>,
    /// Hours a turn may go without any output before it counts as cut off
    /// and asks whether to try again. Default: 2; 0 lets it wait forever.
    pub turn_silence_hours: Option<u64>,
    /// How many runs work at once; the rest wait. Default: 3; 0 sets no limit.
    pub runs_at_once: Option<usize>,
    /// The IPv4 range each run with a networkPolicy takes a /29 subnet
    /// from, skipping subnets already in use. Default: `10.213.0.0/16`.
    pub policy_subnets: Option<String>,
    /// Gigabytes to keep free on Docker's disk: below it, no new sandbox
    /// starts. Default: 10; 0 turns the check off.
    pub min_free_disk_gb: Option<u64>,
    /// Where traces go. Off when absent, unless the standard
    /// `OTEL_EXPORTER_OTLP_*` variables are set.
    pub langfuse: Option<Langfuse>,
}

fn home() -> PathBuf {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/"))
}

fn xdg(var: &str, fallback: &str) -> PathBuf {
    std::env::var_os(var)
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .unwrap_or_else(|| home().join(fallback))
}

/// `$XDG_CONFIG_HOME/ofr/ofrd.toml`.
pub fn default_config_path() -> PathBuf {
    xdg("XDG_CONFIG_HOME", ".config").join("ofr").join("ofrd.toml")
}

pub use ofr_types::default_socket_path;

/// `http(s)://host[:port]`, nothing more: what a browser sends as `Origin`.
fn is_origin(o: &str) -> bool {
    let Some(rest) = o.strip_prefix("https://").or_else(|| o.strip_prefix("http://")) else {
        return false;
    };
    let (host, port) = rest.split_once(':').map_or((rest, None), |(h, p)| (h, Some(p)));
    !host.is_empty()
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'))
        && port.is_none_or(|p| p.parse::<u16>().is_ok())
}

impl Config {
    /// Read a config file. A missing file at the default path is an empty config.
    pub fn load(path: Option<&Path>) -> anyhow::Result<Self> {
        let (path, explicit) = match path {
            Some(p) => (p.to_path_buf(), true),
            None => (default_config_path(), false),
        };
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && !explicit => return Ok(Self::default()),
            Err(e) => return Err(anyhow!("could not read {}: {e}", path.display())),
        };
        Self::parse(&text).with_context(|| format!("in {}", path.display()))
    }

    pub fn parse(text: &str) -> anyhow::Result<Self> {
        let config: Self = toml::from_str(text).map_err(|e| anyhow!("{}", e.to_string().trim_end()))?;
        if config.ingress_url.is_some() && config.ingress_listen.is_none() {
            return Err(anyhow!("ingress_url needs ingress_listen: the ingress listener is off"));
        }
        if let Some(u) = &config.ingress_url
            && !(u.starts_with("https://") || u.starts_with("http://"))
        {
            return Err(anyhow!("ingress_url must start with https:// or http://"));
        }
        config.check_api()?;
        config.check_secrets()?;
        config.check_agents()?;
        if let Some(l) = &config.langfuse {
            if !(l.url.starts_with("https://") || l.url.starts_with("http://")) {
                return Err(anyhow!("langfuse.url must start with https:// or http://"));
            }
            if l.project_id.as_deref().is_some_and(|p| p.trim().is_empty()) {
                return Err(anyhow!("langfuse.project_id is empty"));
            }
        }
        if let Some(s) = &config.default_shape
            && (s.vcpus == 0 || s.memory_gb == 0)
        {
            return Err(anyhow!("default_shape needs at least 1 vCPU and 1 GB"));
        }
        if let Some(r) = &config.policy_subnets {
            ofr_runner_docker::subnets::range(r).map_err(|e| anyhow!("policy_subnets: {e}"))?;
        }
        if config.conversation_sleep_minutes == Some(0) || config.conversation_end_days == Some(0) {
            return Err(anyhow!(
                "conversation_sleep_minutes and conversation_end_days are at least 1"
            ));
        }
        Ok(config)
    }

    /// The TCP listener's settings hang together, and it is never plain
    /// HTTP off this machine: a non-loopback address needs TLS.
    fn check_api(&self) -> anyhow::Result<()> {
        let tls = match (&self.api_tls_cert, &self.api_tls_key) {
            (Some(_), Some(_)) => true,
            (None, None) => false,
            _ => return Err(anyhow!("api_tls_cert and api_tls_key go together")),
        };
        let Some(addr) = self.api_listen else {
            if self.api_token_secret.is_some() || tls || !self.api_cors_origins.is_empty() {
                return Err(anyhow!(
                    "api_token_secret, api_tls_* and api_cors_origins need api_listen: the TCP listener is off"
                ));
            }
            return Ok(());
        };
        match self.api_token_secret.as_deref() {
            None => {
                return Err(anyhow!(
                    "api_listen needs api_token_secret: every TCP request must carry a token"
                ));
            }
            Some("") => return Err(anyhow!("api_token_secret names no variable")),
            Some(_) => {}
        }
        if !tls && !addr.ip().is_loopback() {
            return Err(anyhow!(
                "api_listen {addr} is reachable from other machines, so it needs api_tls_cert and api_tls_key; \
                 use a loopback address behind a TLS proxy or tunnel otherwise"
            ));
        }
        for o in &self.api_cors_origins {
            if !is_origin(o) {
                return Err(anyhow!(
                    "api_cors_origins: `{o}` is not an origin like http://localhost:5173 (scheme, host and optional port, no path)"
                ));
            }
        }
        Ok(())
    }

    /// A configured agent cannot take the name of one ofr supports itself, and
    /// its paths and hosts must be usable as they are.
    fn check_agents(&self) -> anyhow::Result<()> {
        let acp = self
            .acp
            .iter()
            .map(|(k, a)| ("acp", k, &a.command, &a.mounts, &a.hosts));
        let uhp = self
            .uhp
            .iter()
            .map(|(k, a)| ("uhp", k, &a.command, &a.mounts, &a.hosts));
        for (table, kind, command, mounts, hosts) in acp.chain(uhp) {
            if ofr_ofs::KNOWN_HARNESSES.contains(&kind.as_str()) {
                return Err(anyhow!(
                    "[{table}.{kind}]: `{kind}` is a harness type the spec names; give the agent another name, such as {kind}-{table}"
                ));
            }
            if table == "uhp" && self.acp.contains_key(kind) {
                return Err(anyhow!(
                    "[uhp.{kind}]: there is an [acp.{kind}] too; harness types are unique"
                ));
            }
            if command.is_empty() {
                return Err(anyhow!("[{table}.{kind}]: command is empty"));
            }
            for m in mounts {
                if !m.is_absolute() || !m.exists() {
                    return Err(anyhow!(
                        "[{table}.{kind}]: the mount {} must be an existing absolute path",
                        m.display()
                    ));
                }
            }
            if let Some(h) = hosts.iter().find(|h| h.contains(['/', ':', '*'])) {
                return Err(anyhow!(
                    "[{table}.{kind}]: the host `{h}` must be a host name alone, such as api.example.com"
                ));
            }
        }
        Ok(())
    }

    fn check_secrets(&self) -> anyhow::Result<()> {
        let Some(i) = self.secrets.as_ref().and_then(|s| s.infisical.as_ref()) else {
            return Ok(());
        };
        if i.project_id.trim().is_empty() || i.environment.trim().is_empty() {
            return Err(anyhow!("secrets.infisical needs a project_id and an environment"));
        }
        if let Some(u) = &i.url
            && !(u.starts_with("https://") || u.starts_with("http://"))
        {
            return Err(anyhow!("secrets.infisical.url must start with https:// or http://"));
        }
        if let Some(p) = &i.path
            && !p.starts_with('/')
        {
            return Err(anyhow!(
                "secrets.infisical.path must start with /, such as / or /{{factory}}"
            ));
        }
        Ok(())
    }

    pub fn socket(&self) -> PathBuf {
        self.socket.clone().unwrap_or_else(default_socket_path)
    }

    /// The secret that authenticates GitHub clones.
    pub fn github_token_secret(&self) -> &str {
        self.forges
            .as_ref()
            .and_then(|f| f.github.as_ref())
            .and_then(|g| g.token_secret.as_deref())
            .unwrap_or(ofr_forge_github::DEFAULT_TOKEN_SECRET)
    }

    /// The ingress listener's public base URL, when it is on.
    pub fn ingress_base_url(&self) -> Option<String> {
        let listen = self.ingress_listen?;
        Some(self.ingress_url.clone().unwrap_or_else(|| format!("http://{listen}")))
    }

    pub fn data_dir(&self) -> PathBuf {
        self.data_dir
            .clone()
            .unwrap_or_else(|| xdg("XDG_DATA_HOME", ".local/share").join("ofr"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unknown_keys() {
        let err = Config::parse("socket = \"/tmp/x.sock\"\nvalues = {}\n").unwrap_err();
        assert!(format!("{err:#}").contains("unknown field `values`"), "{err:#}");
    }

    #[test]
    fn configured_agents_are_checked() {
        let c = Config::parse(
            r#"
[acp.goose]
command = ["goose", "acp"]
login_secrets = ["OPENAI_API_KEY"]
hosts = ["api.openai.com"]
env = { GOOSE_PROVIDER = "openai" }

[uhp.hermes]
command = ["uhp-server"]
port = 8787
base = "hermes"
"#,
        )
        .unwrap();
        assert_eq!(c.acp["goose"].env["GOOSE_PROVIDER"], "openai");
        assert_eq!(c.uhp["hermes"].port, 8787);
        let err = |t: &str| format!("{:#}", Config::parse(t).unwrap_err());
        assert!(err("[acp.codex]\ncommand = [\"x\"]").contains("names; give the agent another name"));
        assert!(err("[acp.x]\ncommand = []").contains("command is empty"));
        assert!(err("[acp.x]\ncommand = [\"x\"]\nmounts = [\"relative\"]").contains("existing absolute path"));
        assert!(err("[acp.x]\ncommand = [\"x\"]\nhosts = [\"https://a.b\"]").contains("host name alone"));
        assert!(err("[acp.x]\ncommand = [\"x\"]\n[uhp.x]\ncommand = [\"x\"]\nport = 1").contains("types are unique"));
    }

    #[test]
    fn checks_the_infisical_store() {
        let err = |t: &str| format!("{:#}", Config::parse(t).unwrap_err());
        assert!(err("[secrets.infisical]\nproject_id = \"p\"\n").contains("missing field `environment`"));
        assert!(
            err("[secrets.infisical]\nproject_id = \" \"\nenvironment = \"prod\"\n").contains("needs a project_id")
        );
        assert!(
            err("[secrets.infisical]\nproject_id = \"p\"\nenvironment = \"prod\"\npath = \"x\"\n")
                .contains("must start with /")
        );
        assert!(
            err("[secrets.infisical]\nproject_id = \"p\"\nenvironment = \"prod\"\nurl = \"infisical.com\"\n")
                .contains("must start with https://")
        );
        assert!(
            Config::parse("[secrets]\n")
                .unwrap()
                .secrets
                .unwrap()
                .infisical
                .is_none()
        );
    }

    #[test]
    fn reads_every_key() {
        let c = Config::parse(
            r#"
socket = "/tmp/ofrd.sock"
data_dir = "/var/lib/ofr"
claude_path = "/usr/local/bin/claude"
default_image = "debian:bookworm"
default_shape = { vcpus = 4, memory_gb = 8 }
control_listen = "172.17.0.1:7777"
control_host = "host.docker.internal"
ingress_listen = "127.0.0.1:8088"
ingress_url = "https://ofr.example.com"
conversation_sleep_minutes = 10
conversation_end_days = 2
turn_silence_hours = 0
runs_at_once = 5
policy_subnets = "10.99.0.0/20"
min_free_disk_gb = 0

[forges.github]
token_secret = "OFR_CLONE_TOKEN"

[secrets.infisical]
url = "https://eu.infisical.com"
project_id = "p1"
environment = "prod"
path = "/{factory}"
"#,
        )
        .unwrap();
        let i = c.secrets.as_ref().and_then(|s| s.infisical.as_ref()).unwrap();
        assert_eq!((i.project_id.as_str(), i.path.as_deref()), ("p1", Some("/{factory}")));
        assert_eq!(c.default_shape, Some(Shape { vcpus: 4, memory_gb: 8 }));
        assert_eq!(
            (c.conversation_sleep_minutes, c.conversation_end_days),
            (Some(10), Some(2))
        );
        assert_eq!(c.turn_silence_hours, Some(0));
        assert_eq!(c.runs_at_once, Some(5));
        assert_eq!(c.socket(), PathBuf::from("/tmp/ofrd.sock"));
        assert_eq!(c.github_token_secret(), "OFR_CLONE_TOKEN");
        assert_eq!(Config::default().github_token_secret(), "GITHUB_TOKEN");
        assert!(Config::parse("default_shape = { vcpus = 0, memory_gb = 1 }").is_err());
        assert_eq!(c.ingress_base_url().as_deref(), Some("https://ofr.example.com"));
        assert_eq!(
            Config::parse("ingress_listen = \"0.0.0.0:9000\"")
                .unwrap()
                .ingress_base_url()
                .as_deref(),
            Some("http://0.0.0.0:9000")
        );
        assert_eq!(Config::default().ingress_base_url(), None);
        assert!(Config::parse("ingress_url = \"https://x\"").is_err());
        assert_eq!(c.policy_subnets.as_deref(), Some("10.99.0.0/20"));
        assert_eq!(c.min_free_disk_gb, Some(0));
        let e = Config::parse("policy_subnets = \"10.99.0.1/20\"")
            .unwrap_err()
            .to_string();
        assert!(e.starts_with("policy_subnets: "), "{e}");
    }

    #[test]
    fn the_tcp_listener_needs_a_token_and_tls_off_this_machine() {
        let ok = |t: &str| Config::parse(t).unwrap();
        let err = |t: &str| format!("{:#}", Config::parse(t).unwrap_err());

        let c = ok(r#"
api_listen = "127.0.0.1:7420"
api_token_secret = "OFRD_API_TOKEN"
api_cors_origins = ["http://localhost:5173", "https://ofr.example.com"]
"#);
        assert_eq!(c.api_cors_origins.len(), 2);
        assert!(err(r#"api_listen = "127.0.0.1:7420""#).contains("needs api_token_secret"));
        assert!(err("api_listen = \"0.0.0.0:7420\"\napi_token_secret = \"T\"").contains("needs api_tls_cert"));
        ok(r#"
api_listen = "0.0.0.0:7420"
api_token_secret = "T"
api_tls_cert = "/etc/ofr/cert.pem"
api_tls_key = "/etc/ofr/key.pem"
"#);
        assert!(
            err("api_listen = \"127.0.0.1:1\"\napi_token_secret = \"T\"\napi_tls_cert = \"/c\"")
                .contains("go together")
        );
        assert!(err(r#"api_token_secret = "T""#).contains("need api_listen"));
        for bad in ["*", "localhost:5173", "http://localhost:5173/", "http://x:port"] {
            let t = format!("api_listen = \"127.0.0.1:1\"\napi_token_secret = \"T\"\napi_cors_origins = [\"{bad}\"]");
            assert!(err(&t).contains("is not an origin"), "{bad}");
        }
    }
}
