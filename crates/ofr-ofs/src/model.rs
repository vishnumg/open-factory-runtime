//! Typed views of the spec's files, read after they pass their schemas.
//!
//! Field names follow the spec. Where the spec gives `null` its own meaning
//! (§4), the field is a [`Field`], which keeps "omitted" and "null" apart.

use indexmap::IndexMap;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Map, Value};

/// A field that may be omitted, set to `null`, or set to a value. §4 gives
/// omitted and `null` different meanings on some fields.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum Field<T> {
    #[default]
    Omitted,
    Null,
    Value(T),
}

impl<T> Field<T> {
    pub fn value(&self) -> Option<&T> {
        match self {
            Field::Value(v) => Some(v),
            _ => None,
        }
    }
    pub fn is_omitted(&self) -> bool {
        matches!(self, Field::Omitted)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Field<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(match Option::<T>::deserialize(d)? {
            Some(v) => Field::Value(v),
            None => Field::Null,
        })
    }
}

/// MCP servers keyed by the name the agent sees. Entries pass through as written.
pub type McpServers = Map<String, Value>;

/// `factory.yaml` (§5.1).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FactoryFile {
    pub schema_version: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub code_forges: Vec<String>,
    pub repositories: Vec<Repository>,
    #[serde(default)]
    pub secrets: Vec<String>,
    #[serde(default)]
    pub mcp_servers: Option<McpServers>,
    #[serde(default)]
    pub network_policy: Field<NetworkPolicy>,
    #[serde(default)]
    pub cloud_providers: Option<CloudProviders>,
    #[serde(default)]
    pub integrations: Vec<Integration>,
    #[serde(default)]
    pub worker_defaults: WorkerDefaults,
    #[serde(default)]
    pub scorer_defaults: Option<ScorerDefaults>,
    #[serde(default)]
    pub blueprint: Option<Blueprint>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Repository {
    pub owner: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code_forge: Option<String>,
    #[serde(default)]
    pub deferred: bool,
}

/// One `requiredRepos` entry.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RepoRef {
    pub owner: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code_forge: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct NetworkPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_hosts: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub denied_hosts: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct CloudProviders {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gcp: Option<GcpIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aws: Option<AwsIdentity>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct GcpIdentity {
    pub project_number: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account_email: Option<String>,
    pub workload_identity_federation_pool_id: String,
    pub workload_identity_federation_provider_id: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AwsIdentity {
    pub role_arn: String,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct Integration {
    #[serde(rename = "type")]
    pub kind: String,
}

/// A harness as written: a factory default, or a sparse override (§4).
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Harness {
    #[serde(default, rename = "type")]
    pub kind: Field<String>,
    #[serde(default)]
    pub model: Field<String>,
    #[serde(default)]
    pub reasoning_level: Field<String>,
    #[serde(default)]
    pub auth: Field<HarnessAuth>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HarnessAuth {
    pub source: AuthSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_name: Option<String>,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum AuthSource {
    Secret,
    Environment,
}

/// `workerDefaults` in `factory.yaml`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerDefaults {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub harness: Option<Harness>,
    #[serde(default)]
    pub runner: Field<String>,
    #[serde(default)]
    pub secrets: Option<Vec<String>>,
    #[serde(default)]
    pub mcp_servers: Option<McpServers>,
}

/// `scorerDefaults` in `factory.yaml`.
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct ScorerDefaults {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub runner: Field<String>,
    #[serde(default)]
    pub secrets: Option<Vec<String>>,
    #[serde(default)]
    pub mcp_servers: Option<McpServers>,
}

/// `workerRole`. Omitted or `null` resolves to `custom` (§5.2).
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum WorkerRole {
    Foreman,
    Triage,
    Spec,
    Implement,
    Review,
    Verify,
    #[default]
    Custom,
}

/// Frontmatter of `workers/<name>/worker.md` (§5.2).
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct WorkerFile {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub worker_role: Option<WorkerRole>,
    #[serde(default)]
    pub spawnable_by: Option<Vec<String>>,
    #[serde(default)]
    pub model: Field<String>,
    #[serde(default)]
    pub harness: Option<Harness>,
    #[serde(default)]
    pub runner: Field<String>,
    #[serde(default)]
    pub secrets: Option<Vec<String>>,
    #[serde(default)]
    pub mcp_servers: Option<McpServers>,
    #[serde(default)]
    pub required_repos: Option<Vec<RepoRef>>,
    #[serde(default)]
    pub network_policy: Field<NetworkPolicy>,
    /// Secrets the worker also gets in a sealed test run (ofr's extension).
    #[serde(default, rename = "x-test-secrets")]
    pub x_test_secrets: Option<Value>,
    /// Give the worker the factory's past tasks (ofr's extension).
    #[serde(default, rename = "x-past-tasks")]
    pub x_past_tasks: Option<Value>,
    /// Let the worker read, or also run, comparisons of the factory with a
    /// changed one (ofr's extension).
    #[serde(default, rename = "x-comparisons")]
    pub x_comparisons: Option<Value>,
}

/// What a worker may do with comparisons (`x-comparisons`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Comparisons {
    Read,
    /// Reading included.
    Run,
}

impl WorkerFile {
    /// The names in `x-test-secrets`, or why it names none.
    pub fn test_secrets(&self) -> Result<Vec<String>, &'static str> {
        const SHAPE: &str = "must be a list of names of secrets, such as [IMAGE_KEY]";
        let Some(v) = &self.x_test_secrets else {
            return Ok(vec![]);
        };
        let list = v.as_array().ok_or(SHAPE)?.iter();
        let name = |n: &Value| {
            n.as_str()
                .filter(|n| !n.trim().is_empty())
                .map(String::from)
                .ok_or(SHAPE)
        };
        list.map(name).collect()
    }

    /// `x-past-tasks`, or why it is neither true nor false.
    pub fn past_tasks(&self) -> Result<bool, &'static str> {
        match &self.x_past_tasks {
            None => Ok(false),
            Some(v) => v.as_bool().ok_or("must be `true` or `false`"),
        }
    }

    /// `x-comparisons`, or why it says nothing.
    pub fn comparisons(&self) -> Result<Option<Comparisons>, &'static str> {
        match self.x_comparisons.as_ref().map(|v| v.as_str()) {
            None => Ok(None),
            Some(Some("read")) => Ok(Some(Comparisons::Read)),
            Some(Some("run")) => Ok(Some(Comparisons::Run)),
            Some(_) => Err("must be `read` or `run`"),
        }
    }
}

/// Frontmatter of `automations/<name>/automation.md` (§5.4).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutomationFile {
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default = "yes")]
    pub enabled: bool,
    #[serde(default)]
    pub worker: Option<String>,
    #[serde(default)]
    pub stage: Option<String>,
    #[serde(default)]
    pub model: Field<String>,
    #[serde(default)]
    pub harness: Option<Harness>,
    #[serde(default)]
    pub runner: Field<String>,
    #[serde(default)]
    pub secrets: Option<Vec<String>>,
    #[serde(default)]
    pub mcp_servers: Option<McpServers>,
    #[serde(default)]
    pub required_repos: Option<Vec<RepoRef>>,
    pub triggers: Vec<Trigger>,
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Trigger {
    pub provider: String,
    pub event: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<Schedule>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct Schedule {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub cron: String,
}

/// `runners/<name>.yaml` (§5.5).
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct RunnerFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub setup_commands: Vec<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_shape: Option<InstanceShape>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Capabilities>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform: Option<Platform>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct InstanceShape {
    pub vcpus: u32,
    pub memory_gb: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct Capabilities {
    #[serde(default)]
    pub computer_use: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct Platform {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os: Option<Os>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linux: Option<LinuxPlatform>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mac: Option<MacPlatform>,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum Os {
    #[default]
    Linux,
    Macos,
    Windows,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct LinuxPlatform {
    pub docker_image: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry_credential_secret_name: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct MacPlatform {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

/// `webhooks/<name>.yaml` (§5.6).
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct WebhookFile {
    #[serde(default)]
    pub auth_mode: AuthMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature_scheme: Option<String>,
    pub secret_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_id_header: Option<String>,
    #[serde(default = "yes")]
    pub enabled: bool,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum AuthMode {
    #[default]
    Token,
    UrlToken,
    Signature,
}

/// Frontmatter of `scorers/<slug>/scorer.md` (§5.7).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScorerFile {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub workers: Option<Vec<String>>,
    #[serde(default)]
    pub stages: Option<Vec<String>>,
    #[serde(default)]
    pub scope_mode: Option<String>,
    #[serde(default)]
    pub output: Option<String>,
    pub labels: Vec<Label>,
    pub passing_score: f64,
    #[serde(default = "hundred")]
    pub sampling_rate: f64,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub runner: Field<String>,
    #[serde(default)]
    pub secrets: Option<Vec<String>>,
    #[serde(default)]
    pub mcp_servers: Option<McpServers>,
}

fn hundred() -> f64 {
    100.0
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct Label {
    pub value: String,
    pub score: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// `benchmarks/<suite-slug>/suite.yaml` (§5.8).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SuiteFile {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub worker: Option<String>,
    #[serde(default)]
    pub stage: Option<String>,
    #[serde(default)]
    pub scope_mode: Option<String>,
    #[serde(default)]
    pub correctness_scorer: Option<CorrectnessScorer>,
    #[serde(default)]
    pub configurations: Vec<Configuration>,
    #[serde(default)]
    pub tasks: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct CorrectnessScorer {
    #[serde(default)]
    pub runner: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Configuration {
    pub name: String,
    #[serde(default)]
    pub workers: Vec<WorkerOverride>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WorkerOverride {
    pub worker: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub harness: Option<Harness>,
}

/// `benchmarks/<suite-slug>/tasks/<task-slug>.yaml` (§5.8).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BenchmarkTaskFile {
    pub title: String,
    pub prompt: String,
    pub success_criteria: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub starting_repo_refs: Vec<Value>,
    /// A shell script that has to succeed on the trial's result before its
    /// judge looks at it (ofr's extension).
    #[serde(default, rename = "x-check")]
    pub x_check: Option<Value>,
    /// What to answer at a gate the trial stops at (ofr's extension).
    #[serde(default, rename = "x-answer")]
    pub x_answer: Option<Value>,
}

/// A repository a benchmark task pins to a commit (§5.8).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoPin {
    /// The code forge, or, in the shorthand form, the host, such as `github.com`.
    pub forge: String,
    pub owner: String,
    pub name: String,
    /// A full 40-character commit SHA.
    pub commit: String,
}

fn words(v: &Option<Value>) -> Result<Option<String>, &'static str> {
    let Some(v) = v else { return Ok(None) };
    let text = v.as_str().filter(|t| !t.trim().is_empty());
    text.map(|t| Some(t.to_string())).ok_or("must be text")
}

impl BenchmarkTaskFile {
    /// `x-check`, or why it is no script.
    pub fn check(&self) -> Result<Option<String>, &'static str> {
        words(&self.x_check)
    }

    /// `x-answer`, or why it is no answer.
    pub fn answer(&self) -> Result<Option<String>, &'static str> {
        words(&self.x_answer)
    }

    /// The `startingRepoRefs`, in either form; entries that do not parse are
    /// left out (validation reports them).
    pub fn pins(&self) -> Vec<RepoPin> {
        self.starting_repo_refs
            .iter()
            .filter_map(|v| match v {
                Value::String(s) => {
                    let (forge, rest) = s.split_once(':')?;
                    let (path, commit) = rest.rsplit_once('@')?;
                    let (owner, name) = path.rsplit_once('/')?;
                    Some(RepoPin {
                        forge: forge.into(),
                        owner: owner.into(),
                        name: name.into(),
                        commit: commit.to_ascii_lowercase(),
                    })
                }
                Value::Object(o) => Some(RepoPin {
                    forge: o.get("codeForge")?.as_str()?.into(),
                    owner: o.get("owner")?.as_str()?.into(),
                    name: o.get("repo")?.as_str()?.into(),
                    commit: o.get("ref")?.as_str()?.to_ascii_lowercase(),
                }),
                _ => None,
            })
            .collect()
    }
}

/// `blueprint` in `factory.yaml` (§5.3). The root scope.
#[derive(Debug, Clone, Deserialize)]
pub struct Blueprint {
    pub worker: String,
    pub start: Start,
    pub stages: IndexMap<String, Stage>,
    /// ofr's extension: the factory plans tasks for a project's task list.
    /// See [`Blueprint::planned_stage`].
    #[serde(default, rename = "x-task-list")]
    pub x_task_list: Option<Value>,
}

impl Blueprint {
    /// The stage where the tasks of an approved plan start, which
    /// `x-task-list` names, or why it names none.
    pub fn planned_stage(&self) -> Result<Option<&str>, String> {
        let Some(v) = &self.x_task_list else { return Ok(None) };
        let stage = v
            .as_object()
            .filter(|o| o.len() == 1)
            .and_then(|o| o.get("stage")?.as_str())
            .ok_or("must name the stage where planned tasks start, such as {stage: implement}")?;
        if !self.stages.contains_key(stage) {
            return Err(format!("names `{stage}`, which is not a stage of the root scope"));
        }
        Ok(Some(stage))
    }

    /// Whether a gate of one of the worker's stages approves tasks.
    pub fn plans_tasks(&self, worker: &str) -> bool {
        fn any(stages: &Stages, worker: &str) -> bool {
            stages.values().any(|s| {
                (s.worker == worker && s.gates.values().any(|g| g.x_approves_tasks.is_some()))
                    || s.stages.as_ref().is_some_and(|n| any(n, worker))
            })
        }
        any(&self.stages, worker)
    }
}

/// The stages of one blueprint scope, in order.
pub type Stages = IndexMap<String, Stage>;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Start {
    pub to: Edges,
}

/// `to`: one unconditional target, or conditional edges evaluated in order.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Edges {
    One(String),
    When(Vec<Edge>),
}

impl Edges {
    pub fn targets(&self) -> Vec<&str> {
        match self {
            Edges::One(s) => vec![s.as_str()],
            Edges::When(v) => v.iter().map(|e| e.stage.as_str()).collect(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Edge {
    pub stage: String,
    pub when: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Stage {
    #[serde(default)]
    pub display_name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    pub worker: String,
    #[serde(default)]
    pub inputs: Option<String>,
    #[serde(default)]
    pub outputs: Option<String>,
    #[serde(default)]
    pub prompt: Option<StagePrompt>,
    #[serde(default)]
    pub gates: IndexMap<String, Gate>,
    pub to: Edges,
    #[serde(default)]
    pub start: Option<Start>,
    #[serde(default)]
    pub stages: Option<IndexMap<String, Stage>>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum StagePrompt {
    Inline(String),
    File { file: String },
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Gate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<String>,
    pub prompt: String,
    pub outputs: String,
    /// ofr's extension: the answers a person chooses from. See [`Gate::answers`].
    #[serde(default, rename = "x-answers", skip_serializing_if = "Option::is_none")]
    pub x_answers: Option<serde_json::Value>,
    /// ofr's extension: the answer that puts the tasks the stage proposed on
    /// the project's task list. See [`Gate::approves_tasks`].
    #[serde(default, rename = "x-approves-tasks", skip_serializing_if = "Option::is_none")]
    pub x_approves_tasks: Option<serde_json::Value>,
}

impl Gate {
    /// The answers `x-answers` names, or why it names none.
    pub fn answers(&self) -> Result<Vec<String>, &'static str> {
        const SHAPE: &str = "must be a list of different, non-empty texts, such as [approved, changes]";
        let Some(v) = &self.x_answers else { return Ok(vec![]) };
        let list = v.as_array().filter(|l| !l.is_empty()).ok_or(SHAPE)?;
        let mut out: Vec<String> = vec![];
        for a in list {
            let a = a.as_str().map(str::trim).filter(|a| !a.is_empty()).ok_or(SHAPE)?;
            if out.iter().any(|o| o.to_lowercase() == a.to_lowercase()) {
                return Err(SHAPE);
            }
            out.push(a.to_string());
        }
        Ok(out)
    }

    /// The one of [`Gate::answers`] that `x-approves-tasks` names, or why it names none.
    pub fn approves_tasks(&self) -> Result<Option<String>, &'static str> {
        const SHAPE: &str = "must be one of the gate's `x-answers`, such as approved";
        let Some(v) = &self.x_approves_tasks else {
            return Ok(None);
        };
        let named = v.as_str().map(|a| a.trim().to_lowercase()).ok_or(SHAPE)?;
        let answers = self.answers().unwrap_or_default();
        let answer = answers.into_iter().find(|a| a.to_lowercase() == named);
        answer.map(Some).ok_or(SHAPE)
    }
}
