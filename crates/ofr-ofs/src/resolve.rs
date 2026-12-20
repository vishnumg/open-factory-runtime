//! Resolve: apply §4 inheritance to produce one run spec per worker and stage.
//!
//! A run spec is the final settings for one run. Each value records its origin
//! (`file:line`) so `ofr config` can show where it came from.

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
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
    /// Automations that target a worker, with their overrides applied (§4).
    /// An automation that targets a stage carries no overrides, so it is not here.
    #[serde(skip_serializing_if = "IndexMap::is_empty")]
    pub automations: IndexMap<String, RunSpec>,
    /// Scorers, by name: the judge runs' settings (§4 scorer chain, §5.7).
    #[serde(skip_serializing_if = "IndexMap::is_empty")]
    pub scorers: IndexMap<String, RunSpec>,
    /// Benchmark suites (§5.8): `<suite>/correctness`, the correctness judge's
    /// settings, and `<suite>/<configuration>/<worker>`, each worker a
    /// configuration overrides, with the override applied.
    #[serde(skip_serializing_if = "IndexMap::is_empty")]
    pub benchmarks: IndexMap<String, RunSpec>,
}

const MANIFEST: &str = "factory.yaml";

/// The name of a suite's built-in correctness scorer (ofr's choice).
pub const CORRECTNESS: &str = "correctness";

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
        let automations = self
            .automations
            .keys()
            .filter_map(|n| Some((n.clone(), self.automation_run_spec(n)?)))
            .collect();
        let scorers = self
            .scorers
            .values()
            .map(|s| (s.file.name.clone(), self.scorer_run_spec(&s.slug)))
            .collect();
        let mut benchmarks = IndexMap::new();
        for (slug, suite) in &self.suites {
            benchmarks.insert(
                format!("{slug}/{CORRECTNESS}"),
                self.correctness_run_spec(slug, "(each benchmark task's successCriteria)"),
            );
            for c in &suite.file.configurations {
                for w in &c.workers {
                    if self.workers.contains_key(&w.worker) {
                        benchmarks.insert(
                            format!("{slug}/{}/{}", c.name, w.worker),
                            self.configured_run_spec(&w.worker, slug, &c.name),
                        );
                    }
                }
            }
        }
        ResolvedFactory {
            name: m.name.clone(),
            schema_version: m.schema_version.clone(),
            workers,
            stages,
            automations,
            scorers,
            benchmarks,
        }
    }

    /// A repository requested at launch (§5.1). A declared one resolves as
    /// `requiredRepos` entries do: `code_forge` must be given when the same
    /// owner/name is on several forges. §5.1 requires only `requiredRepos` to be
    /// declared, so an undeclared one is accepted on one of the factory's
    /// `codeForges` (ofr's choice): a general factory need not list the
    /// repositories its tasks work on, and the forge's token bounds what a run
    /// can reach. `code_forge` may be left out when `codeForges` has one entry.
    pub fn launch_repo(&self, owner: &str, name: &str, code_forge: Option<&str>) -> Result<ResolvedRepo, String> {
        let m = self.manifest();
        let matches: Vec<&Repository> = m
            .repositories
            .iter()
            .filter(|r| {
                r.owner == owner
                    && r.name == name
                    && code_forge.is_none_or(|f| effective_forge(m, r).as_deref() == Some(f))
            })
            .collect();
        match matches.as_slice() {
            [r] => Ok(ResolvedRepo {
                owner: r.owner.clone(),
                name: r.name.clone(),
                code_forge: effective_forge(m, r),
            }),
            [] => {
                let forge = match (code_forge, m.code_forges.as_slice()) {
                    (_, []) => {
                        return Err(format!(
                            "repository `{owner}/{name}` cannot be prepared: factory.yaml lists no codeForges (§5.1)"
                        ));
                    }
                    (Some(f), forges) if forges.iter().any(|x| x == f) => f.to_string(),
                    (Some(f), forges) => {
                        return Err(format!(
                            "repository `{f}:{owner}/{name}` is on a code forge factory.yaml does not list; codeForges: {}",
                            forges.join(", ")
                        ));
                    }
                    (None, [f]) => f.clone(),
                    (None, forges) => {
                        return Err(format!(
                            "name the code forge of `{owner}/{name}`, such as `{}:{owner}/{name}`; codeForges: {}",
                            forges[0],
                            forges.join(", ")
                        ));
                    }
                };
                Ok(ResolvedRepo {
                    owner: owner.to_string(),
                    name: name.to_string(),
                    code_forge: Some(forge),
                })
            }
            _ => Err(format!(
                "repository `{owner}/{name}` is on several forges; name one, such as `github:{owner}/{name}` (§5.1)"
            )),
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

        // Network policy: a nullable override (§4), so the worker's replaces the
        // factory's and null inherits. Hosts are lowercased (Warp's normalisation).
        let mut network_policy = None;
        if let Some(p) = m.network_policy.value() {
            network_policy = Some(lowercase_hosts(p));
            o.insert("networkPolicy".into(), self.origin(MANIFEST, "/networkPolicy"));
        }
        if let Some(p) = w.file.network_policy.value() {
            network_policy = Some(lowercase_hosts(p));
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

        // MCP servers: a map, so the lowest level that declares one replaces
        // the inherited map completely (§4): factory → workerDefaults → worker.
        let mut chosen: Option<(&McpServers, &str, String)> = None;
        if let Some(s) = &m.mcp_servers {
            chosen = Some((s, MANIFEST, "/mcpServers".into()));
        }
        if let Some(s) = &d.mcp_servers {
            chosen = Some((s, MANIFEST, "/workerDefaults/mcpServers".into()));
        }
        if let Some(s) = &w.file.mcp_servers {
            chosen = Some((s, wf.as_str(), "/mcpServers".into()));
        }
        let mut mcp = McpServers::new();
        if let Some((servers, file, ptr)) = chosen {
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
            let repo = self.required_repo(rr);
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

    /// The run spec of a scorer's judge run, by the scorer's slug: the scorer
    /// chain `scorerDefaults` → scorer (§4), so `model` never comes from
    /// `workerDefaults`. The judge reads evidence ofr writes into its sandbox,
    /// so it gets no repositories, network policy, cloud identity or skills.
    /// Top-level `mcpServers` apply to every agent, so they are the level
    /// above `scorerDefaults` (ofr's choice, as for workers).
    pub fn scorer_run_spec(&self, slug: &str) -> RunSpec {
        let s = &self.scorers[slug];
        self.judge_run_spec(
            &s.file.name,
            &format!("scorers/{slug}/scorer.md"),
            "",
            &s.file.model,
            s.file.runner.value(),
            s.file.secrets.as_ref(),
            s.file.mcp_servers.as_ref(),
            &s.rubric,
        )
    }

    /// The run spec of a suite's built-in correctness judge (§5.8):
    /// `scorerDefaults`, then the suite's `correctnessScorer` `model` and
    /// `runner`. The rubric is the benchmark task's `successCriteria`.
    pub fn correctness_run_spec(&self, suite: &str, rubric: &str) -> RunSpec {
        let s = &self.suites[suite];
        let c = s.file.correctness_scorer.clone().unwrap_or(CorrectnessScorer {
            runner: None,
            model: None,
        });
        self.judge_run_spec(
            CORRECTNESS,
            &format!("benchmarks/{suite}/suite.yaml"),
            "/correctnessScorer",
            &c.model,
            c.runner.as_ref(),
            None,
            None,
            rubric,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn judge_run_spec(
        &self,
        name: &str,
        sf: &str,
        base: &str,
        model: &Option<String>,
        runner_name: Option<&String>,
        own_secrets: Option<&Vec<String>>,
        own_mcp: Option<&McpServers>,
        rubric: &str,
    ) -> RunSpec {
        let m = self.manifest();
        let d = m.scorer_defaults.clone().unwrap_or_default();
        let mut o = IndexMap::new();

        let mut h = ResolvedHarness {
            kind: DEFAULT_HARNESS.into(),
            model: String::new(),
            reasoning_level: None,
            auth: None,
        };
        let field = |m: &Option<String>| m.clone().map(Field::Value).unwrap_or_default();
        self.apply_harness(&mut h, &mut o, MANIFEST, "/scorerDefaults", &field(&d.model), None);
        self.apply_harness(&mut h, &mut o, sf, base, &field(model), None);

        let mut runner = None;
        if let Some(r) = d.runner.value() {
            runner = Some(r.clone());
            o.insert("runner".into(), self.origin(MANIFEST, "/scorerDefaults/runner"));
        }
        if let Some(r) = runner_name {
            runner = Some(r.clone());
            o.insert("runner".into(), self.origin(sf, &format!("{base}/runner")));
        }
        let runner = runner.and_then(|n| {
            self.runners.get(&n).map(|spec| ResolvedRunner {
                name: n.clone(),
                spec: spec.clone(),
            })
        });

        let mut secrets = Vec::new();
        if let Some(v) = &d.secrets {
            secrets = v.clone();
            o.insert("secrets".into(), self.origin(MANIFEST, "/scorerDefaults/secrets"));
        }
        if let Some(v) = own_secrets {
            secrets = v.clone();
            o.insert("secrets".into(), self.origin(sf, "/secrets"));
        }

        let mut chosen: Option<(&McpServers, &str, String)> = None;
        if let Some(v) = &m.mcp_servers {
            chosen = Some((v, MANIFEST, "/mcpServers".into()));
        }
        if let Some(v) = &d.mcp_servers {
            chosen = Some((v, MANIFEST, "/scorerDefaults/mcpServers".into()));
        }
        if let Some(v) = own_mcp {
            chosen = Some((v, sf, "/mcpServers".into()));
        }
        let mut mcp = McpServers::new();
        if let Some((servers, file, ptr)) = chosen {
            for (k, v) in servers {
                mcp.insert(k.clone(), v.clone());
                o.insert(
                    format!("mcpServers.{k}"),
                    self.origin(file, &format!("{ptr}/{}", escape(k))),
                );
            }
        }

        o.insert("prompt".into(), sf.to_string());
        RunSpec {
            worker: name.to_string(),
            worker_role: WorkerRole::Custom,
            stage: None,
            harness: h,
            runner,
            network_policy: None,
            secrets,
            mcp_servers: mcp,
            repositories: vec![],
            cloud_providers: None,
            skills: vec![],
            prompt: rubric.to_string(),
            origins: sort_origins(o),
        }
    }

    /// A worker's run spec with a benchmark configuration's override of its
    /// `model` or `harness` (§5.8), applied by the §4 rules an automation's
    /// overrides follow.
    pub fn configured_run_spec(&self, worker: &str, suite: &str, configuration: &str) -> RunSpec {
        let mut spec = self.worker_run_spec(worker);
        let Some(s) = self.suites.get(suite) else { return spec };
        let Some((ci, c)) = s
            .file
            .configurations
            .iter()
            .enumerate()
            .find(|(_, c)| c.name == configuration)
        else {
            return spec;
        };
        let file = format!("benchmarks/{suite}/suite.yaml");
        let mut o = std::mem::take(&mut spec.origins);
        for (wi, w) in c.workers.iter().enumerate().filter(|(_, w)| w.worker == worker) {
            let model = w.model.clone().map(Field::Value).unwrap_or_default();
            self.apply_harness(
                &mut spec.harness,
                &mut o,
                &file,
                &format!("/configurations/{ci}/workers/{wi}"),
                &model,
                w.harness.as_ref(),
            );
        }
        spec.origins = sort_origins(o);
        spec
    }

    /// A `requiredRepos` entry, resolved against the repositories factory.yaml declares.
    fn required_repo(&self, rr: &RepoRef) -> ResolvedRepo {
        let m = self.manifest();
        let decl = m.repositories.iter().find(|x| {
            x.owner == rr.owner
                && x.name == rr.name
                && (rr.code_forge.is_none() || effective_forge(m, x).as_deref() == rr.code_forge.as_deref())
        });
        ResolvedRepo {
            owner: rr.owner.clone(),
            name: rr.name.clone(),
            code_forge: decl
                .and_then(|x| effective_forge(m, x))
                .or_else(|| rr.code_forge.clone()),
        }
    }

    /// The worker an automation starts: its `worker`, or the foreman (§5.4).
    /// `None` when it targets a stage.
    pub fn automation_worker(&self, name: &str) -> Option<String> {
        let a = self.automations.get(name)?;
        if a.file.stage.is_some() {
            return None;
        }
        a.file.worker.clone().or_else(|| self.foreman().map(|w| w.name.clone()))
    }

    /// The repositories an automation's `requiredRepos` add to every run it
    /// triggers, on top of each worker's own (§4 "additive repositories").
    pub fn automation_repos(&self, name: &str) -> Vec<ResolvedRepo> {
        let mut out: Vec<ResolvedRepo> = vec![];
        for rr in self
            .automations
            .get(name)
            .and_then(|a| a.file.required_repos.as_ref())
            .into_iter()
            .flatten()
        {
            let r = self.required_repo(rr);
            if !out.contains(&r) {
                out.push(r);
            }
        }
        out
    }

    /// The run spec of the worker an automation targets, with the automation as
    /// the last level of the chain: workerDefaults → worker → automation (§4).
    /// `None` when the automation targets a stage, which carries no overrides.
    pub fn automation_run_spec(&self, name: &str) -> Option<RunSpec> {
        let a = self.automations.get(name)?;
        let worker = self.automation_worker(name)?;
        if !self.workers.contains_key(&worker) {
            return None;
        }
        let mut spec = self.worker_run_spec(&worker);
        let af = format!("automations/{name}/automation.md");
        let mut o = std::mem::take(&mut spec.origins);
        self.apply_harness(
            &mut spec.harness,
            &mut o,
            &af,
            "",
            &a.file.model,
            a.file.harness.as_ref(),
        );
        if let Some(r) = a.file.runner.value() {
            spec.runner = self.runners.get(r).map(|s| ResolvedRunner {
                name: r.clone(),
                spec: s.clone(),
            });
            o.insert("runner".into(), self.origin(&af, "/runner"));
        }
        if let Some(s) = &a.file.secrets {
            spec.secrets = s.clone();
            o.insert("secrets".into(), self.origin(&af, "/secrets"));
        }
        if let Some(servers) = &a.file.mcp_servers {
            o.retain(|k, _| !k.starts_with("mcpServers."));
            spec.mcp_servers = servers.clone();
            for k in servers.keys() {
                o.insert(
                    format!("mcpServers.{k}"),
                    self.origin(&af, &format!("/mcpServers/{}", escape(k))),
                );
            }
        }
        for (i, rr) in a.file.required_repos.iter().flatten().enumerate() {
            let repo = self.required_repo(rr);
            if !spec.repositories.contains(&repo) {
                o.insert(
                    format!("repositories.{}", spec.repositories.len()),
                    self.origin(&af, &format!("/requiredRepos/{i}")),
                );
                spec.repositories.push(repo);
            }
        }
        o.insert("automation".into(), af);
        spec.origins = sort_origins(o);
        Some(spec)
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

/// A network policy with its hosts lowercased, as Warp normalises them.
fn lowercase_hosts(p: &NetworkPolicy) -> NetworkPolicy {
    let lower = |hosts: &Option<Vec<String>>| {
        hosts
            .as_ref()
            .map(|h| h.iter().map(|x| x.to_ascii_lowercase()).collect())
    };
    NetworkPolicy {
        allowed_hosts: lower(&p.allowed_hosts),
        denied_hosts: lower(&p.denied_hosts),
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
    fn network_policy_hosts_are_lowercased() {
        let p = NetworkPolicy {
            allowed_hosts: Some(vec!["GitHub.com".into()]),
            denied_hosts: None,
        };
        assert_eq!(lowercase_hosts(&p).allowed_hosts, Some(vec!["github.com".to_string()]));
    }

    use super::*;

    #[test]
    fn model_forms() {
        assert_eq!(parse_model("claude-sonnet-5-5"), (None, "claude-sonnet-5-5"));
        assert_eq!(parse_model("codex:gpt-5"), (Some("codex"), "gpt-5"));
        assert_eq!(parse_model("custom:my-model"), (None, "custom:my-model"));
        assert_eq!(parse_model("codex:"), (None, "codex:"));
    }

    fn factory_with(forges: &str, repos: &str) -> Factory {
        let dir = std::env::temp_dir().join(format!(
            "ofr-launch-repo-{}-{}",
            std::process::id(),
            forges.len() * 100 + repos.len()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("workers/foreman")).unwrap();
        std::fs::write(
            dir.join("factory.yaml"),
            format!(
                "schemaVersion: \"0.1\"\nname: t\ncodeForges: {forges}\nrepositories: {repos}\n\
                 workerDefaults:\n  model: claude-sonnet-5-5\n"
            ),
        )
        .unwrap();
        std::fs::write(
            dir.join("workers/foreman/worker.md"),
            "---\nworkerRole: foreman\ndescription: f\n---\nForeman.\n",
        )
        .unwrap();
        let report = crate::load(&dir).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        report.factory.unwrap_or_else(|| panic!("{:?}", report.diagnostics))
    }

    fn repo(owner: &str, name: &str, forge: &str) -> ResolvedRepo {
        ResolvedRepo {
            owner: owner.into(),
            name: name.into(),
            code_forge: Some(forge.into()),
        }
    }

    #[test]
    fn launch_repos_need_not_be_declared() {
        // A general factory lists no repositories; a task names its own.
        let f = factory_with("[github]", "[]");
        assert_eq!(f.launch_repo("acme", "app", None), Ok(repo("acme", "app", "github")));
        assert_eq!(
            f.launch_repo("acme", "app", Some("github")),
            Ok(repo("acme", "app", "github"))
        );
        let e = f.launch_repo("acme", "app", Some("gitlab")).unwrap_err();
        assert!(e.contains("does not list"), "{e}");

        // With several forges, an undeclared one must name its forge.
        let f = factory_with("[github, gitlab]", "[]");
        let e = f.launch_repo("acme", "app", None).unwrap_err();
        assert!(e.contains("name the code forge"), "{e}");
        assert_eq!(
            f.launch_repo("acme", "app", Some("gitlab")),
            Ok(repo("acme", "app", "gitlab"))
        );

        // A declared one still resolves to its own forge.
        let f = factory_with(
            "[github, gitlab]",
            "[{owner: acme, name: app, codeForge: gitlab, deferred: true}]",
        );
        assert_eq!(f.launch_repo("acme", "app", None), Ok(repo("acme", "app", "gitlab")));

        // No forge at all: nothing can be prepared.
        let f = factory_with("[]", "[]");
        assert!(
            f.launch_repo("acme", "app", None)
                .unwrap_err()
                .contains("no codeForges")
        );
    }
}
