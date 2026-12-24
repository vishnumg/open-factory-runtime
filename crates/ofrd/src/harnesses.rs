//! The harnesses this ofrd has: the agents ofr supports by name that are
//! installed on this machine, and those ofrd.toml configures.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::anyhow;
use ofr_core::Harness;
use ofr_harness_acp::{Acp, AcpAgent};
use ofr_harness_claude_cli::ClaudeCli;
use ofr_harness_codex::Codex;
use ofr_harness_gemini::Gemini;
use ofr_harness_kit::configured::Configured;
use ofr_harness_pi::Pi;
use ofr_harness_uhp::{Uhp, UhpServer};

use crate::Config;

type Found = anyhow::Result<(PathBuf, Arc<dyn Harness>)>;

/// Every harness, by `harness.type`.
///
/// An agent on PATH is used when it is there and suitable: one that is not
/// only leaves its harness out. A path set in ofrd.toml must work.
pub fn installed(config: &Config) -> anyhow::Result<HashMap<String, Arc<dyn Harness>>> {
    let mut out: HashMap<String, Arc<dyn Harness>> = HashMap::new();
    let node = config.node_path.as_deref();
    let claude = config.claude_path.as_deref();
    let codex = config.codex_path.as_deref();
    let gemini = config.gemini_path.as_deref();
    let pi = config.pi_path.as_deref();
    add(&mut out, ofr_harness_claude_cli::HARNESS_TYPE, claude, || {
        let h = ClaudeCli::find(claude)?;
        Ok((h.binary().to_path_buf(), Arc::new(h)))
    })?;
    add(&mut out, ofr_harness_codex::HARNESS_TYPE, codex, || {
        let h = Codex::find(codex)?;
        Ok((h.binary().to_path_buf(), Arc::new(h)))
    })?;
    add(&mut out, ofr_harness_gemini::HARNESS_TYPE, gemini, || {
        let h = Gemini::find(gemini, node)?;
        Ok((h.path().to_path_buf(), Arc::new(h)))
    })?;
    add(&mut out, ofr_harness_pi::HARNESS_TYPE, pi, || {
        let h = Pi::find(pi, node)?;
        Ok((h.path().to_path_buf(), Arc::new(h)))
    })?;
    for (kind, a) in &config.acp {
        let agent = configured(kind, &a.command, &a.mounts, &a.login_secrets, &a.hosts, &a.env);
        let harness = Acp::new(AcpAgent {
            agent,
            auth_method: a.auth_method.clone(),
        });
        out.insert(kind.clone(), Arc::new(harness));
        tracing::info!(harness = %kind, protocol = "acp", "harness ready");
    }
    for (kind, u) in &config.uhp {
        let agent = configured(kind, &u.command, &u.mounts, &u.login_secrets, &u.hosts, &u.env);
        let harness = Uhp::new(UhpServer {
            agent,
            port: u.port,
            base: u.base.clone(),
            token_env: u.token_env.clone(),
        });
        out.insert(kind.clone(), Arc::new(harness));
        tracing::info!(harness = %kind, protocol = "uhp", "harness ready");
    }
    if out.is_empty() {
        return Err(anyhow!(
            "no agent to run: install Claude Code, Codex, Gemini CLI or pi where ofrd finds it on PATH, set its path \
             in ofrd.toml, or configure another agent with [acp.<type>] or [uhp.<type>]"
        ));
    }
    Ok(out)
}

/// Add an agent ofr supports by name, when it is there.
fn add(
    out: &mut HashMap<String, Arc<dyn Harness>>,
    kind: &str,
    path: Option<&Path>,
    find: impl FnOnce() -> Found,
) -> anyhow::Result<()> {
    match find() {
        Ok((found, harness)) => {
            tracing::info!(harness = kind, path = %found.display(), "harness ready");
            out.insert(kind.to_string(), harness);
        }
        Err(e) if path.is_some() => return Err(e),
        Err(e) => tracing::info!(harness = kind, "harness not available: {e:#}"),
    }
    Ok(())
}

fn configured(
    kind: &str,
    command: &[String],
    mounts: &[PathBuf],
    login_secrets: &[String],
    hosts: &[String],
    env: &BTreeMap<String, String>,
) -> Configured {
    Configured {
        kind: kind.to_string(),
        command: command.to_vec(),
        mounts: mounts.to_vec(),
        login_secrets: login_secrets.to_vec(),
        hosts: hosts.iter().map(|h| h.to_ascii_lowercase()).collect(),
        env: env.clone(),
    }
}
