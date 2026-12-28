//! Validate: the cross-file rules of §5 that JSON Schema cannot express.
//!
//! Each MUST in the spec is an error tagged with its section. Existence checks
//! use the names present in the tree, so a file that failed its schema does not
//! also produce "not found" errors everywhere it is referenced.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Component, Path};

use indexmap::IndexMap;

use crate::diagnostic::Diagnostic;
use crate::load::{Automation, Factory, Scorer, Suite};
use crate::model::*;
use crate::yaml::escape;

/// Runs every cross-file rule. Stage prompt files referenced by the blueprint
/// are read here and kept on the factory.
pub(crate) fn check(f: &mut Factory) -> Vec<Diagnostic> {
    let mut c = Checker { f, out: Vec::new() };
    c.workers();
    c.models();
    c.runners();
    c.repositories();
    c.network_policies();
    let stages = c.blueprint();
    c.automations(&stages);
    c.webhooks();
    c.scorers(&stages);
    c.suites(&stages);
    c.out
}

struct Checker<'a> {
    f: &'a mut Factory,
    out: Vec<Diagnostic>,
}

const MANIFEST: &str = "factory.yaml";

/// A bare hostname or IP address: no scheme, path, port, CIDR range or wildcard.
fn is_literal_host(host: &str) -> bool {
    if host.parse::<std::net::IpAddr>().is_ok() {
        return true;
    }
    !host.is_empty()
        && host
            .split('.')
            .all(|label| !label.is_empty() && label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'))
}

fn worker_file(name: &str) -> String {
    format!("workers/{name}/worker.md")
}

impl Checker<'_> {
    fn error(&mut self, file: &str, pointer: &str, rule: &str, message: impl Into<String>) -> &mut Diagnostic {
        let pos = self.f.pos(file, pointer);
        self.out.push(Diagnostic::error(file, rule, message).at(pos));
        self.out.last_mut().expect("just pushed")
    }

    fn worker_exists(&mut self, file: &str, pointer: &str, rule: &str, name: &str) -> bool {
        if self.f.present.workers.contains(name) {
            return true;
        }
        let known = self.f.present.workers.iter().cloned().collect::<Vec<_>>().join(", ");
        self.error(
            file,
            pointer,
            rule,
            format!("no worker named `{name}`: expected workers/{name}/worker.md"),
        )
        .help = Some(format!("workers in this factory: {known}"));
        false
    }

    /// §4: since 0.2.0 `workerDefaults` may leave the model to every worker.
    fn models(&mut self) {
        let Some(m) = &self.f.manifest else { return };
        let d = &m.worker_defaults;
        if d.model.is_some() || d.harness.is_some() {
            return;
        }
        let has = |h: &Option<Harness>| h.as_ref().is_some_and(|h| h.model.value().is_some());
        let without = self
            .f
            .workers
            .values()
            .filter(|w| w.file.model.value().is_none() && !has(&w.file.harness));
        let without: Vec<String> = without.map(|w| w.name.clone()).collect();
        for name in without {
            self.error(
                &worker_file(&name),
                "",
                "§4",
                "this worker has no model: neither it nor `workerDefaults` names one",
            )
            .help = Some("add `model` here, or to `workerDefaults` in factory.yaml".into());
        }
    }

    /// §5.2: exactly one foreman, at least one worker, `spawnableBy`.
    fn workers(&mut self) {
        if self.f.present.workers.is_empty() {
            self.out.push(Diagnostic::error(
                MANIFEST,
                "§5.2",
                "a factory must declare at least one worker in workers/<name>/worker.md",
            ));
            return;
        }
        let broken_worker = self
            .f
            .present
            .workers
            .iter()
            .any(|w| self.f.present.broken.contains(&worker_file(w)));
        let foremen: Vec<String> = self
            .f
            .workers
            .values()
            .filter(|w| w.role() == WorkerRole::Foreman)
            .map(|w| w.name.clone())
            .collect();
        if foremen.is_empty() && !broken_worker {
            self.out.push(
                Diagnostic::error(
                    MANIFEST,
                    "§5.2",
                    "exactly one worker must declare `workerRole: foreman`, and none does",
                )
                .help("add `workerRole: foreman` to the worker that receives incoming work"),
            );
        }
        if foremen.len() > 1 {
            for name in &foremen[1..] {
                let first = &foremen[0];
                self.error(
                    &worker_file(name),
                    "/workerRole",
                    "§5.2",
                    format!("exactly one worker may be the foreman, but `{first}` and `{name}` both are"),
                );
            }
        }
        let has_blueprint = self.f.manifest.as_ref().is_some_and(|m| m.blueprint.is_some());
        let spawn: Vec<(String, Vec<String>)> = self
            .f
            .workers
            .values()
            .filter_map(|w| w.file.spawnable_by.clone().map(|s| (w.name.clone(), s)))
            .collect();
        for (name, list) in spawn {
            let file = worker_file(&name);
            if has_blueprint {
                self.error(
                    &file,
                    "/spawnableBy",
                    "§5.2",
                    "`spawnableBy` must not be declared when factory.yaml defines a blueprint",
                )
                .help = Some("the blueprint graph decides which workers run which stages".into());
                continue;
            }
            for (i, w) in list.iter().enumerate() {
                self.worker_exists(&file, &format!("/spawnableBy/{i}"), "§5.2", w);
            }
        }
    }

    /// Every `runner` field names `runners/<name>.yaml` (§5.2, and the schema's
    /// description of each `runner` field).
    fn runners(&mut self) {
        let mut refs: Vec<(String, String, String)> = Vec::new();
        if let Some(m) = &self.f.manifest {
            if let Some(r) = m.worker_defaults.runner.value() {
                refs.push((MANIFEST.into(), "/workerDefaults/runner".into(), r.clone()));
            }
            if let Some(r) = m.scorer_defaults.as_ref().and_then(|s| s.runner.value()) {
                refs.push((MANIFEST.into(), "/scorerDefaults/runner".into(), r.clone()));
            }
        }
        for w in self.f.workers.values() {
            if let Some(r) = w.file.runner.value() {
                refs.push((worker_file(&w.name), "/runner".into(), r.clone()));
            }
        }
        for a in self.f.automations.values() {
            if let Some(r) = a.file.runner.value() {
                refs.push((
                    format!("automations/{}/automation.md", a.name),
                    "/runner".into(),
                    r.clone(),
                ));
            }
        }
        for s in self.f.scorers.values() {
            if let Some(r) = s.file.runner.value() {
                refs.push((format!("scorers/{}/scorer.md", s.slug), "/runner".into(), r.clone()));
            }
        }
        for s in self.f.suites.values() {
            if let Some(r) = s.file.correctness_scorer.as_ref().and_then(|c| c.runner.clone()) {
                refs.push((
                    format!("benchmarks/{}/suite.yaml", s.slug),
                    "/correctnessScorer/runner".into(),
                    r,
                ));
            }
        }
        for (file, pointer, name) in refs {
            if !self.f.present.runners.contains(&name) {
                let known = self.f.present.runners.iter().cloned().collect::<Vec<_>>().join(", ");
                let d = self.error(
                    &file,
                    &pointer,
                    "§5.2",
                    format!("no runner named `{name}`: expected runners/{name}.yaml"),
                );
                if !known.is_empty() {
                    d.help = Some(format!("runners in this factory: {known}"));
                }
            }
        }
    }

    /// §5.1: `networkPolicy` hosts are literal hostnames or IP addresses
    /// (schema). As in Warp, no URLs, ports, CIDR ranges or wildcards.
    fn network_policies(&mut self) {
        let mut policies: Vec<(String, NetworkPolicy)> = Vec::new();
        if let Some(p) = self.f.manifest.as_ref().and_then(|m| m.network_policy.value()) {
            policies.push((MANIFEST.into(), p.clone()));
        }
        for w in self.f.workers.values() {
            if let Some(p) = w.file.network_policy.value() {
                policies.push((worker_file(&w.name), p.clone()));
            }
        }
        let wrong: Vec<_> = self
            .f
            .workers
            .values()
            .flat_map(|w| {
                let fields = [
                    ("x-test-secrets", w.file.test_secrets().err()),
                    ("x-past-tasks", w.file.past_tasks().err()),
                    ("x-comparisons", w.file.comparisons().err()),
                ];
                let file = worker_file(&w.name);
                let wrong = fields.into_iter().filter_map(|(key, why)| Some((key, why?)));
                wrong.map(move |(key, why)| (file.clone(), key, why))
            })
            .collect();
        for (file, key, why) in wrong {
            self.error(&file, &format!("/{key}"), key, format!("`{key}` {why}"));
        }
        for (file, p) in policies {
            for (key, hosts) in [("allowedHosts", &p.allowed_hosts), ("deniedHosts", &p.denied_hosts)] {
                for (i, host) in hosts.iter().flatten().enumerate() {
                    if !is_literal_host(host) {
                        self.error(
                            &file,
                            &format!("/networkPolicy/{key}/{i}"),
                            "§5.1",
                            format!("`{host}` is not a literal hostname or IP address"),
                        )
                        .help = Some("write a bare host such as `registry.npmjs.org`: no scheme, path, port, CIDR range or wildcard".into());
                    }
                }
            }
        }
    }

    /// §5.1: forges on repositories, and `requiredRepos` matching them.
    fn repositories(&mut self) {
        let Some(m) = self.f.manifest.clone() else { return };
        if m.code_forges.len() > 1 {
            for (i, r) in m.repositories.iter().enumerate() {
                if r.code_forge.is_none() {
                    self.error(
                        MANIFEST,
                        &format!("/repositories/{i}"),
                        "§5.1",
                        format!(
                            "repository `{}/{}` must declare `codeForge`, because codeForges lists more than one forge",
                            r.owner, r.name
                        ),
                    );
                }
            }
        }
        let mut refs: Vec<(String, Vec<RepoRef>)> = Vec::new();
        for w in self.f.workers.values() {
            if let Some(r) = &w.file.required_repos {
                refs.push((worker_file(&w.name), r.clone()));
            }
        }
        for a in self.f.automations.values() {
            if let Some(r) = &a.file.required_repos {
                refs.push((format!("automations/{}/automation.md", a.name), r.clone()));
            }
        }
        for (file, list) in refs {
            for (i, r) in list.iter().enumerate() {
                let ptr = format!("/requiredRepos/{i}");
                let same: Vec<&Repository> = m
                    .repositories
                    .iter()
                    .filter(|x| x.owner == r.owner && x.name == r.name)
                    .collect();
                let matches: Vec<&&Repository> = same
                    .iter()
                    .filter(|x| r.code_forge.is_none() || effective_forge(&m, x).as_deref() == r.code_forge.as_deref())
                    .collect();
                if matches.is_empty() {
                    let forge = r.code_forge.as_ref().map(|f| format!(" on `{f}`")).unwrap_or_default();
                    self.error(
                        &file,
                        &ptr,
                        "§5.1",
                        format!(
                            "required repository `{}/{}`{forge} is not declared in factory.yaml repositories",
                            r.owner, r.name
                        ),
                    );
                } else if matches.len() > 1 && r.code_forge.is_none() {
                    self.error(
                        &file,
                        &ptr,
                        "§5.1",
                        format!(
                            "`{}/{}` exists on several code forges in factory.yaml, so this entry must specify `codeForge`",
                            r.owner, r.name
                        ),
                    );
                }
            }
        }
    }

    /// §5.3. Returns every stage name, for stage-targeted automations, scorers and suites.
    fn blueprint(&mut self) -> Option<HashSet<String>> {
        let m = self.f.manifest.clone()?;
        let bp = m.blueprint?;
        let mut names = HashMap::<String, String>::new();
        if self.worker_exists(MANIFEST, "/blueprint/worker", "§5.3", &bp.worker)
            && let Some(w) = self.f.workers.get(&bp.worker)
            && w.role() != WorkerRole::Foreman
        {
            self.error(
                MANIFEST,
                "/blueprint/worker",
                "§5.3",
                format!(
                    "`blueprint.worker` must name the foreman worker, but `{}` is not the foreman",
                    bp.worker
                ),
            );
        }
        self.scope(
            "/blueprint",
            &bp.start,
            &bp.stages,
            std::slice::from_ref(&bp.worker),
            &bp.worker,
            false,
            &mut names,
        );
        match bp.planned_stage() {
            Err(why) => {
                self.error(
                    MANIFEST,
                    "/blueprint/x-task-list",
                    "x-task-list",
                    format!("`x-task-list` {why}"),
                );
            }
            Ok(None) => self.approves_without_list("/blueprint", &bp.stages),
            Ok(Some(_)) => {}
        }
        Some(names.into_keys().collect())
    }

    /// Gates that approve tasks need to know where those start.
    fn approves_without_list(&mut self, ptr: &str, stages: &IndexMap<String, Stage>) {
        for (name, stage) in stages {
            let sp = format!("{ptr}/stages/{}", escape(name));
            for (gate, _) in stage.gates.iter().filter(|(_, g)| g.x_approves_tasks.is_some()) {
                self.error(
                    MANIFEST,
                    &format!("{sp}/gates/{}/x-approves-tasks", escape(gate)),
                    "x-approves-tasks",
                    format!("`x-approves-tasks` of gate `{gate}` needs `x-task-list` on the blueprint"),
                );
            }
            if let Some(nested) = &stage.stages {
                self.approves_without_list(&sp, nested);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn scope(
        &mut self,
        ptr: &str,
        start: &Start,
        stages: &IndexMap<String, Stage>,
        containing: &[String],
        foreman: &str,
        nested: bool,
        names: &mut HashMap<String, String>,
    ) {
        let siblings: HashSet<&str> = stages.keys().map(String::as_str).collect();
        // start.to: sibling stages, never `end`.
        for (i, t) in start.to.targets().into_iter().enumerate() {
            let tp = edge_ptr(&format!("{ptr}/start/to"), &start.to, i);
            if t == "end" {
                self.error(
                    MANIFEST,
                    &tp,
                    "§5.3",
                    "`start` cannot go straight to `end`; it must target a stage in this scope",
                );
            } else if !siblings.contains(t) {
                self.error(
                    MANIFEST,
                    &tp,
                    "§5.3",
                    format!("`start` targets `{t}`, which is not a stage in this scope"),
                );
            }
        }
        for (name, stage) in stages {
            let sp = format!("{ptr}/stages/{}", escape(name));
            if let Some(first) = names.get(name) {
                let first = first.trim_start_matches('/').replace('/', ".");
                self.error(MANIFEST, &sp, "§5.3", format!("stage name `{name}` is already used at `{first}`; stage names are unique across the whole blueprint"));
            } else {
                names.insert(name.clone(), sp.clone());
            }
            self.worker_exists(MANIFEST, &format!("{sp}/worker"), "§5.3", &stage.worker);
            if nested && stage.worker == foreman {
                self.error(
                    MANIFEST,
                    &format!("{sp}/worker"),
                    "§5.3",
                    format!("`{foreman}` drives the root scope, so it must not be staffed inside a nested scope"),
                );
            }
            for (gate, g) in &stage.gates {
                if let Err(why) = g.answers() {
                    self.error(
                        MANIFEST,
                        &format!("{sp}/gates/{}/x-answers", escape(gate)),
                        "x-answers",
                        format!("`x-answers` of gate `{gate}` {why}"),
                    );
                }
                if let Err(why) = g.approves_tasks() {
                    self.error(
                        MANIFEST,
                        &format!("{sp}/gates/{}/x-approves-tasks", escape(gate)),
                        "x-approves-tasks",
                        format!("`x-approves-tasks` of gate `{gate}` {why}"),
                    );
                }
            }
            for (i, t) in stage.to.targets().into_iter().enumerate() {
                if t != "end" && !siblings.contains(t) {
                    let tp = edge_ptr(&format!("{sp}/to"), &stage.to, i);
                    self.error(
                        MANIFEST,
                        &tp,
                        "§5.3",
                        format!("edge to `{t}`, which is neither a stage in this scope nor `end`"),
                    );
                }
            }
            if let Some(StagePrompt::File { file }) = &stage.prompt {
                self.prompt_file(&format!("{sp}/prompt/file"), file);
            }
            if let (Some(inner_start), Some(inner)) = (&stage.start, &stage.stages) {
                if containing.contains(&stage.worker) && stage.worker != foreman {
                    self.error(
                        MANIFEST,
                        &format!("{sp}/worker"),
                        "§5.3",
                        format!(
                            "worker `{}` already drives an enclosing scope; containment must be acyclic",
                            stage.worker
                        ),
                    );
                } else if stage.worker == foreman && !nested {
                    self.error(
                        MANIFEST,
                        &format!("{sp}/worker"),
                        "§5.3",
                        format!("`{foreman}` drives the root scope, so it must not be staffed inside a nested scope"),
                    );
                }
                let mut inner_containing = containing.to_vec();
                inner_containing.push(stage.worker.clone());
                self.scope(&sp, inner_start, inner, &inner_containing, foreman, true, names);
            }
        }
        // `end` must be reachable from `start`.
        let mut seen = HashSet::new();
        let mut queue: VecDeque<&str> = start.to.targets().into_iter().filter(|t| *t != "end").collect();
        let mut reaches_end = false;
        while let Some(s) = queue.pop_front() {
            if s == "end" {
                reaches_end = true;
                break;
            }
            if !seen.insert(s) {
                continue;
            }
            if let Some(st) = stages.get(s) {
                queue.extend(st.to.targets());
            }
        }
        if !reaches_end {
            let label = if ptr == "/blueprint" {
                "the root scope".to_string()
            } else {
                format!("scope `{}`", ptr.rsplit('/').next().unwrap_or(ptr))
            };
            self.error(
                MANIFEST,
                &format!("{ptr}/start"),
                "§5.3",
                format!("`end` is not reachable from `start` in {label}"),
            );
        }
    }

    /// A stage prompt file must exist inside the factory root.
    fn prompt_file(&mut self, ptr: &str, file: &str) {
        let path = Path::new(file);
        let inside = !path.is_absolute()
            && path
                .components()
                .all(|c| matches!(c, Component::Normal(_) | Component::CurDir));
        if !inside {
            self.error(
                MANIFEST,
                ptr,
                "§5.3",
                format!("prompt file `{file}` must be a relative path inside the factory root"),
            );
            return;
        }
        // Do not follow symlinks anywhere along the path (§2).
        let mut cur = self.f.root.clone();
        for c in path.components() {
            cur.push(c);
            match fs::symlink_metadata(&cur) {
                Ok(m) if m.file_type().is_symlink() => {
                    self.error(
                        MANIFEST,
                        ptr,
                        "§2",
                        format!("prompt file `{file}` goes through a symlink, which is not followed"),
                    );
                    return;
                }
                Ok(_) => {}
                Err(_) => {
                    self.error(MANIFEST, ptr, "§5.3", format!("prompt file `{file}` does not exist"));
                    return;
                }
            }
        }
        match fs::read(&cur).ok().and_then(|b| String::from_utf8(b).ok()) {
            Some(text) => {
                self.f
                    .stage_files
                    .insert(file.to_string(), crate::frontmatter::normalize(&text));
            }
            None => {
                self.error(
                    MANIFEST,
                    ptr,
                    "§5.3",
                    format!("prompt file `{file}` is not a readable UTF-8 file"),
                );
            }
        }
    }

    /// §5.4.
    fn automations(&mut self, stages: &Option<HashSet<String>>) {
        let autos: Vec<Automation> = self.f.automations.values().cloned().collect();
        for a in autos {
            let file = format!("automations/{}/automation.md", a.name);
            if let Some(w) = &a.file.worker {
                self.worker_exists(&file, "/worker", "§5.4", w);
            }
            if let Some(s) = &a.file.stage {
                self.stage_exists(&file, "/stage", "§5.4", s, stages);
            }
            let mut unnamed = 0;
            let mut seen = BTreeSet::new();
            for (i, t) in a.file.triggers.iter().enumerate() {
                let Some(s) = &t.schedule else { continue };
                let ptr = format!("/triggers/{i}/schedule");
                match s.name.as_deref().filter(|n| !n.is_empty()) {
                    None => {
                        unnamed += 1;
                        if unnamed == 2 {
                            self.error(
                                &file,
                                &ptr,
                                "§5.4",
                                "at most one schedule per automation may omit `name`",
                            );
                        }
                    }
                    Some(n) => {
                        if !seen.insert(n.to_string()) {
                            self.error(
                                &file,
                                &format!("{ptr}/name"),
                                "§5.4",
                                format!("schedule name `{n}` is used twice in this automation"),
                            );
                        }
                    }
                }
            }
        }
    }

    fn stage_exists(&mut self, file: &str, ptr: &str, rule: &str, stage: &str, stages: &Option<HashSet<String>>) {
        match stages {
            None if self.f.manifest.is_some() => {
                self.error(
                    file,
                    ptr,
                    rule,
                    format!("targets stage `{stage}`, but factory.yaml has no blueprint"),
                );
            }
            Some(s) if !s.contains(stage) => {
                self.error(file, ptr, rule, format!("no blueprint stage named `{stage}`"));
            }
            _ => {}
        }
    }

    /// §5.6.
    fn webhooks(&mut self) {
        let hooks: Vec<(String, Option<String>)> = self
            .f
            .webhooks
            .iter()
            .map(|(n, w)| (n.clone(), w.delivery_id_header.clone()))
            .collect();
        for (name, header) in hooks {
            let Some(h) = header else { continue };
            let file = format!("webhooks/{name}.yaml");
            let token = |c: char| c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c);
            if !h.chars().all(token) {
                self.error(
                    &file,
                    "/deliveryIdHeader",
                    "§5.6",
                    format!("`{h}` is not a valid HTTP header name"),
                );
            } else if CREDENTIAL_HEADERS.contains(&h.to_ascii_lowercase().as_str()) {
                self.error(
                    &file,
                    "/deliveryIdHeader",
                    "§5.6",
                    format!("`deliveryIdHeader` must not name a credential-bearing header such as `{h}`"),
                );
            }
        }
    }

    /// §5.7.
    fn scorers(&mut self, stages: &Option<HashSet<String>>) {
        let scorers: Vec<Scorer> = self.f.scorers.values().cloned().collect();
        let mut names = HashMap::<String, String>::new();
        for s in scorers {
            let file = format!("scorers/{}/scorer.md", s.slug);
            if let Some(first) = names.insert(s.file.name.clone(), s.slug.clone()) {
                self.error(
                    &file,
                    "/name",
                    "§5.7",
                    format!(
                        "scorer name `{}` is already used by scorers/{first}/scorer.md",
                        s.file.name
                    ),
                );
            }
            if s.rubric.trim().is_empty() {
                self.out.push(Diagnostic::error(
                    &file,
                    "§5.7",
                    "the rubric (the Markdown body after the frontmatter) must not be empty",
                ));
            }
            for (i, w) in s.file.workers.iter().flatten().enumerate() {
                self.worker_exists(&file, &format!("/workers/{i}"), "§5.7", w);
            }
            for (i, st) in s.file.stages.iter().flatten().enumerate() {
                self.stage_exists(&file, &format!("/stages/{i}"), "§5.7", st, stages);
            }
            let mut values = HashSet::new();
            for (i, l) in s.file.labels.iter().enumerate() {
                if !values.insert(l.value.clone()) {
                    self.error(
                        &file,
                        &format!("/labels/{i}/value"),
                        "§5.7",
                        format!("label value `{}` is used twice", l.value),
                    );
                }
            }
            let p = s.file.passing_score;
            if !s.file.labels.iter().any(|l| l.score >= p) {
                self.error(
                    &file,
                    "/labels",
                    "§5.7",
                    format!("at least one label must score at or above passingScore ({p})"),
                );
            }
            if !s.file.labels.iter().any(|l| l.score < p) {
                self.error(
                    &file,
                    "/labels",
                    "§5.7",
                    format!("at least one label must score below passingScore ({p})"),
                );
            }
        }
    }

    /// §5.8.
    fn suites(&mut self, stages: &Option<HashSet<String>>) {
        let suites: Vec<Suite> = self.f.suites.values().cloned().collect();
        let mut names = HashMap::<String, String>::new();
        for s in suites {
            let file = format!("benchmarks/{}/suite.yaml", s.slug);
            if let Some(first) = names.insert(s.file.name.clone(), s.slug.clone()) {
                self.error(
                    &file,
                    "/name",
                    "§5.8",
                    format!(
                        "suite name `{}` is already used by benchmarks/{first}/suite.yaml",
                        s.file.name
                    ),
                );
            }
            if let Some(w) = &s.file.worker {
                self.worker_exists(&file, "/worker", "§5.8", w);
            }
            if let Some(st) = &s.file.stage {
                self.stage_exists(&file, "/stage", "§5.8", st, stages);
            }
            for (slug, t) in &s.tasks {
                let file = format!("benchmarks/{}/tasks/{slug}.yaml", s.slug);
                for (key, wrong) in [("x-check", t.check().err()), ("x-answer", t.answer().err())] {
                    if let Some(why) = wrong {
                        self.error(&file, &format!("/{key}"), key, format!("`{key}` {why}"));
                    }
                }
            }
            let mut configs = HashSet::new();
            for (i, c) in s.file.configurations.iter().enumerate() {
                if !configs.insert(c.name.clone()) {
                    self.error(
                        &file,
                        &format!("/configurations/{i}/name"),
                        "§5.8",
                        format!("configuration name `{}` is used twice in this suite", c.name),
                    );
                }
                for (j, o) in c.workers.iter().enumerate() {
                    self.worker_exists(
                        &file,
                        &format!("/configurations/{i}/workers/{j}/worker"),
                        "§5.8",
                        &o.worker,
                    );
                }
            }
        }
    }
}

/// §5.8: task slugs in suite.yaml and files in tasks/ match one to one.
pub(crate) fn suite_task_files(
    f: &Factory,
    slug: &str,
    suite: &SuiteFile,
    files: &BTreeSet<String>,
    out: &mut Vec<Diagnostic>,
) {
    let file = format!("benchmarks/{slug}/suite.yaml");
    for (i, t) in suite.tasks.iter().enumerate() {
        if !files.contains(t) {
            out.push(
                Diagnostic::error(
                    &file,
                    "§5.8",
                    format!("task `{t}` has no file benchmarks/{slug}/tasks/{t}.yaml"),
                )
                .at(f.pos(&file, &format!("/tasks/{i}"))),
            );
        }
    }
    let listed: HashSet<&String> = suite.tasks.iter().collect();
    for t in files {
        if !listed.contains(t) {
            out.push(Diagnostic::error(
                format!("benchmarks/{slug}/tasks/{t}.yaml"),
                "§5.8",
                format!("this task is not listed in `tasks` in {file}"),
            ));
        }
    }
}

const CREDENTIAL_HEADERS: &[&str] = &["authorization", "proxy-authorization", "cookie", "set-cookie"];

/// The forge a repository is on: its own `codeForge`, or the factory's only forge.
pub(crate) fn effective_forge(m: &FactoryFile, r: &Repository) -> Option<String> {
    r.code_forge
        .clone()
        .or_else(|| (m.code_forges.len() == 1).then(|| m.code_forges[0].clone()))
}

fn edge_ptr(base: &str, edges: &Edges, i: usize) -> String {
    match edges {
        Edges::One(_) => base.to_string(),
        Edges::When(_) => format!("{base}/{i}/stage"),
    }
}
