//! Resolve: apply §4 inheritance to produce one run spec per worker and stage.
//!
//! A run spec is the final settings for one run. Each value records its origin
//! (`file:line`) so `ofr config` can show where it came from.

use indexmap::IndexMap;
use serde::Serialize;

use crate::load::{Factory, Skill};
use crate::model::*;
use crate::rules::effective_forge;
use crate::yaml::escape;

/// The harness a bare `model: <id>` selects: the runtime's default agent harness (§4).
pub const DEFAULT_HARNESS: &str = "claude-code";

/// Harness types a `model: <harness>:<model>` value may name before the colon.
/// These are the types the spec lists as examples. ofr splits on the colon only
/// for these, so a model id that contains a colon of its own stays whole.
pub const KNOWN_HARNESSES: &[&str] = &["claude-code", "codex", "gemini", "oz", "pi"];

/// Reads a `model` value: `<harness>:<model>` for a known harness type, otherwise
/// a model id on the default harness. Returns (harness type if named, model).
pub fn parse_model(value: &str) -> (Option<&str>, &str) {
    match value.split_once(':') {
        Some((h, m)) if KNOWN_HARNESSES.contains(&h) && !m.is_empty() => (Some(h), m),
        _ => (None, value),
    }
}

/// The final settings for one run.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunSpec {
    pub worker: String,
    pub worker_role: WorkerRole,
    /// Set when this run spec is for a blueprint stage.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage: Option<StageSpec>,
    pub harness: ResolvedHarness,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runner: Option<ResolvedRunner>,
    /// `{}` denies all non-platform egress; absent allows egress (§5.1).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub network_policy: Option<NetworkPolicy>,
    pub secrets: Vec<String>,
    pub mcp_servers: McpServers,
    pub repositories: Vec<ResolvedRepo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cloud_providers: Option<CloudProviders>,
    pub skills: Vec<Skill>,
    /// The worker's prompt: the body of worker.md.
    pub prompt: String,
    /// Where each value came from, keyed by its dotted path in this run spec.
    pub origins: IndexMap<String, String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedHarness {
    #[serde(rename = "type")]
    pub kind: String,
    /// `""` defers to the harness environment's default model.
    pub model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_level: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth: Option<HarnessAuth>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedRunner {
    pub name: String,
    #[serde(flatten)]
    pub spec: RunnerFile,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedRepo {
    pub owner: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code_forge: Option<String>,
}

/// A blueprint stage, as one run sees it.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StageSpec {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    /// The worker that drives the enclosing scope.
    pub scope_worker: String,
    /// `inline` in the scope worker's session, or a `child run` (§5.3).
    pub execution: Execution,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inputs: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outputs: Option<String>,
    /// The leaf stage's prompt, read from its file when it names one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    /// Stages of a nested scope, in order.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub stages: Vec<String>,
    #[serde(skip_serializing_if = "IndexMap::is_empty")]
    pub gates: IndexMap<String, Gate>,
    pub to: Edges,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Execution {
    Inline,
    ChildRun,
}

/// The resolved factory: every worker's and every stage's run spec.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedFactory {
    pub name: String,
    pub schema_version: String,
    pub workers: IndexMap<String, RunSpec>,
    pub stages: IndexMap<String, RunSpec>,
}

const MANIFEST: &str = "factory.yaml";

impl Factory {
    /// Resolves every worker and every blueprint stage.
    pub fn resolve(&self) -> ResolvedFactory {
        let m = self.manifest();
        let workers = self
            .workers
            .keys()
            .map(|n| (n.clone(), self.worker_run_spec(n)))
            .collect();
        let mut stages = IndexMap::new();
        if let Some(bp) = &m.blueprint {
            let mut found = Vec::new();
            walk(&bp.stages, &bp.worker, "/blueprint", &mut found);
            for (name, stage, scope_worker, ptr) in found {
                stages.insert(name.to_string(), self.stage_run_spec(name, stage, scope_worker, &ptr));
            }
        }
        ResolvedFactory {
            name: m.name.clone(),
            schema_version: m.schema_version.clone(),
            workers,
            stages,
        }
    }

    /// The run spec for a worker: `workerDefaults` → worker.md (§4).
    pub fn worker_run_spec(&self, name: &str) -> RunSpec {
        let m = self.manifest();
        let w = &self.workers[name];
        let wf = format!("workers/{name}/worker.md");
        let mut o = IndexMap::new();
        let d = &m.worker_defaults;

        // Harness.
        let mut h = ResolvedHarness {
            kind: DEFAULT_HARNESS.into(),
            model: String::new(),
            reasoning_level: None,
            auth: None,
        };
        let defaults_model = d.model.clone().map(Field::Value).unwrap_or_default();
        self.apply_harness(
            &mut h,
            &mut o,
            MANIFEST,
            "/workerDefaults",
            &defaults_model,
            d.harness.as_ref(),
        );
        self.apply_harness(&mut h, &mut o, &wf, "", &w.file.model, w.file.harness.as_ref());

        // Runner.
        let mut runner = None;
        if let Some(r) = d.runner.value() {
            runner = Some(r.clone());
            o.insert("runner".into(), self.origin(MANIFEST, "/workerDefaults/runner"));
        }
        if let Some(r) = w.file.runner.value() {
            runner = Some(r.clone());
            o.insert("runner".into(), self.origin(&wf, "/runner"));
        }
        let runner = runner.and_then(|n| {
            self.runners.get(&n).map(|spec| ResolvedRunner {
                name: n.clone(),
                spec: spec.clone(),
            })
        });

        // Network policy, Warp's rule (the spec is silent): once any level
        // declares one, the hosts of every level combine. Hosts are lowercased.
        let mut network_policy = None;
        if let Some(p) = m.network_policy.value() {
            network_policy = Some(combine_policies(network_policy, p));
            o.insert("networkPolicy".into(), self.origin(MANIFEST, "/networkPolicy"));
        }
        if let Some(p) = w.file.network_policy.value() {
            network_policy = Some(combine_policies(network_policy, p));
            o.insert("networkPolicy".into(), self.origin(&wf, "/networkPolicy"));
        }

        // Secrets: a lower level replaces the list (§4).
        let mut secrets = Vec::new();
        if let Some(s) = &d.secrets {
            secrets = s.clone();
            o.insert("secrets".into(), self.origin(MANIFEST, "/workerDefaults/secrets"));
        }
        if let Some(s) = &w.file.secrets {
            secrets = s.clone();
            o.insert("secrets".into(), self.origin(&wf, "/secrets"));
        }

        // MCP servers: factory-wide servers always apply; workerDefaults → worker
        // replaces only the inherited map (§4, and Warp's reading of factory-wide servers).
        let mut inherited: Option<(&McpServers, &str, &str)> = None;
        if let Some(s) = &d.mcp_servers {
            inherited = Some((s, MANIFEST, "/workerDefaults/mcpServers"));
        }
        if let Some(s) = &w.file.mcp_servers {
            inherited = Some((s, wf.as_str(), "/mcpServers"));
        }
        let mut mcp = McpServers::new();
        for (k, v) in m.mcp_servers.iter().flatten() {
            mcp.insert(k.clone(), v.clone());
            o.insert(
                format!("mcpServers.{k}"),
                self.origin(MANIFEST, &format!("/mcpServers/{}", escape(k))),
            );
        }
        if let Some((servers, file, ptr)) = inherited {
            for (k, v) in servers {
                mcp.insert(k.clone(), v.clone());
                o.insert(
                    format!("mcpServers.{k}"),
                    self.origin(file, &format!("{ptr}/{}", escape(k))),
                );
            }
        }

        // Repositories: every non-deferred one, plus requiredRepos (§5.1).
        let mut repos: Vec<ResolvedRepo> = Vec::new();
        for (i, r) in m.repositories.iter().enumerate() {
            if !r.deferred {
                o.insert(
                    format!("repositories.{}", repos.len()),
                    self.origin(MANIFEST, &format!("/repositories/{i}")),
                );
                repos.push(ResolvedRepo {
                    owner: r.owner.clone(),
                    name: r.name.clone(),
                    code_forge: effective_forge(m, r),
                });
            }
        }
        for (i, rr) in w.file.required_repos.iter().flatten().enumerate() {
            let decl = m.repositories.iter().find(|x| {
                x.owner == rr.owner
                    && x.name == rr.name
                    && (rr.code_forge.is_none() || effective_forge(m, x).as_deref() == rr.code_forge.as_deref())
            });
            let forge = decl
                .and_then(|x| effective_forge(m, x))
                .or_else(|| rr.code_forge.clone());
            let repo = ResolvedRepo {
                owner: rr.owner.clone(),
                name: rr.name.clone(),
                code_forge: forge,
            };
            if !repos.contains(&repo) {
                o.insert(
                    format!("repositories.{}", repos.len()),
                    self.origin(&wf, &format!("/requiredRepos/{i}")),
                );
                repos.push(repo);
            }
        }

        if m.cloud_providers.is_some() {
            o.insert("cloudProviders".into(), self.origin(MANIFEST, "/cloudProviders"));
        }

        // Skills: worker skills win over factory-wide ones on name collision (§4).
        let mut skills: Vec<Skill> = self.worker_skills.get(name).cloned().unwrap_or_default();
        for s in &self.skills {
            if !skills.iter().any(|x| x.name == s.name) {
                skills.push(s.clone());
            }
        }

        o.insert("prompt".into(), wf.clone());
        o.insert("worker".into(), wf.clone());
        RunSpec {
            worker: name.to_string(),
            worker_role: w.role(),
            stage: None,
            harness: h,
            runner,
            network_policy,
            secrets,
            mcp_servers: mcp,
            repositories: repos,
            cloud_providers: m.cloud_providers.clone(),
            skills,
            prompt: w.prompt.clone(),
            origins: sort_origins(o),
        }
    }

    fn stage_run_spec(&self, name: &str, stage: &Stage, scope_worker: &str, ptr: &str) -> RunSpec {
        let mut spec = self.worker_run_spec(&stage.worker);
        let (prompt, prompt_origin) = match &stage.prompt {
            Some(StagePrompt::Inline(text)) => (Some(text.clone()), self.origin(MANIFEST, &format!("{ptr}/prompt"))),
            Some(StagePrompt::File { file }) => (self.stage_files.get(file).cloned(), file.clone()),
            None => (None, String::new()),
        };
        spec.origins.insert("stage".into(), self.origin(MANIFEST, ptr));
        if prompt.is_some() {
            spec.origins.insert("stage.prompt".into(), prompt_origin);
        }
        spec.origins = sort_origins(std::mem::take(&mut spec.origins));
        spec.stage = Some(StageSpec {
            name: name.to_string(),
            display_name: stage.display_name.clone(),
            scope_worker: scope_worker.to_string(),
            execution: if stage.worker == scope_worker {
                Execution::Inline
            } else {
                Execution::ChildRun
            },
            inputs: stage.inputs.clone(),
            outputs: stage.outputs.clone(),
            prompt,
            stages: stage
                .stages
                .as_ref()
                .map(|s| s.keys().cloned().collect())
                .unwrap_or_default(),
            gates: stage.gates.clone(),
            to: stage.to.clone(),
        });
        spec
    }

    /// Applies one level of the harness chain (§4).
    fn apply_harness(
        &self,
        h: &mut ResolvedHarness,
        o: &mut IndexMap<String, String>,
        file: &str,
        base: &str,
        model: &Field<String>,
        harness: Option<&Harness>,
    ) {
        if let Field::Value(id) = model {
            let at = self.origin(file, &format!("{base}/model"));
            let (kind, model) = parse_model(id);
            h.kind = kind.unwrap_or(DEFAULT_HARNESS).to_string();
            h.model = model.to_string();
            let how = if kind.is_some() {
                "model: <harness>:<model>"
            } else {
                "bare model: runs on the default harness"
            };
            o.insert("harness.type".into(), format!("{at} ({how})"));
            o.insert("harness.model".into(), at);
        }
        let Some(hs) = harness else { return };
        let p = |f: &str| format!("{base}/harness/{f}");
        if let Field::Value(t) = &hs.kind {
            h.kind = t.clone();
            o.insert("harness.type".into(), self.origin(file, &p("type")));
        }
        if let Field::Value(m) = &hs.model {
            h.model = m.clone();
            o.insert("harness.model".into(), self.origin(file, &p("model")));
        }
        match &hs.reasoning_level {
            Field::Value(r) if !r.is_empty() => {
                h.reasoning_level = Some(r.clone());
                o.insert("harness.reasoningLevel".into(), self.origin(file, &p("reasoningLevel")));
            }
            Field::Value(_) | Field::Null => {
                h.reasoning_level = None;
                o.shift_remove("harness.reasoningLevel");
            }
            Field::Omitted => {}
        }
        match &hs.auth {
            Field::Value(a) => {
                h.auth = Some(a.clone());
                o.insert("harness.auth".into(), self.origin(file, &p("auth")));
            }
            Field::Null => {
                h.auth = None;
                o.shift_remove("harness.auth");
            }
            Field::Omitted => {}
        }
    }
}

/// Adds one level's network policy to what the levels above declared: allowed
/// and denied hosts each combine, lowercased and without repeats (Warp's rule).
fn combine_policies(base: Option<NetworkPolicy>, level: &NetworkPolicy) -> NetworkPolicy {
    let merge = |a: Option<Vec<String>>, b: &Option<Vec<String>>| {
        let mut out = a.unwrap_or_default();
        for host in b.iter().flatten() {
            let host = host.to_ascii_lowercase();
            if !out.contains(&host) {
                out.push(host);
            }
        }
        (!out.is_empty()).then_some(out)
    };
    let base = base.unwrap_or(NetworkPolicy {
        allowed_hosts: None,
        denied_hosts: None,
    });
    NetworkPolicy {
        allowed_hosts: merge(base.allowed_hosts, &level.allowed_hosts),
        denied_hosts: merge(base.denied_hosts, &level.denied_hosts),
    }
}

fn sort_origins(o: IndexMap<String, String>) -> IndexMap<String, String> {
    let mut v: Vec<_> = o.into_iter().collect();
    v.sort_by(|a, b| a.0.cmp(&b.0));
    v.into_iter().collect()
}

/// Every stage in the blueprint with its enclosing scope's worker and pointer, in order.
fn walk<'a>(
    stages: &'a IndexMap<String, Stage>,
    scope_worker: &'a str,
    ptr: &str,
    out: &mut Vec<(&'a str, &'a Stage, &'a str, String)>,
) {
    for (name, stage) in stages {
        let sp = format!("{ptr}/stages/{}", escape(name));
        out.push((name, stage, scope_worker, sp.clone()));
        if let Some(inner) = &stage.stages {
            walk(inner, &stage.worker, &sp, out);
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn network_policies_combine_across_levels() {
        let policy = |allowed: &[&str], denied: &[&str]| NetworkPolicy {
            allowed_hosts: (!allowed.is_empty()).then(|| allowed.iter().map(|h| h.to_string()).collect()),
            denied_hosts: (!denied.is_empty()).then(|| denied.iter().map(|h| h.to_string()).collect()),
        };
        let factory = combine_policies(None, &policy(&["GitHub.com", "pypi.org"], &[]));
        let worker = combine_policies(Some(factory), &policy(&["github.com", "npmjs.org"], &["pypi.org"]));
        assert_eq!(worker, policy(&["github.com", "pypi.org", "npmjs.org"], &["pypi.org"]));
        // `{}` alone still declares a policy: no hosts allowed.
        assert_eq!(combine_policies(None, &policy(&[], &[])), policy(&[], &[]));
    }

    use super::*;

    #[test]
    fn model_forms() {
        assert_eq!(parse_model("claude-sonnet-5-5"), (None, "claude-sonnet-5-5"));
        assert_eq!(parse_model("codex:gpt-5"), (Some("codex"), "gpt-5"));
        assert_eq!(parse_model("custom:my-model"), (None, "custom:my-model"));
        assert_eq!(parse_model("codex:"), (None, "codex:"));
    }
}
