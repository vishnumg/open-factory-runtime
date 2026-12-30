//! ofr-types: the contract of ofr's `/v1` API.
//!
//! Like Docker's `api/types`, this crate holds only the shapes that cross the
//! API: ids, the seven run states, task and run views, request bodies and the
//! activity schema. It has no behaviour beyond serde, so clients such as the
//! `ofr` CLI never link the runtime.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// The API version this crate describes, the `/v1` in every path.
pub const API_VERSION: &str = "v1";

/// Where ofrd's control socket is when nothing else is configured:
/// `$XDG_RUNTIME_DIR/ofr/ofrd.sock`, or `ofr-$USER/ofrd.sock` in the temp
/// directory when there is no runtime directory. Clients and ofrd agree on it.
pub fn default_socket_path() -> std::path::PathBuf {
    if let Some(p) = std::env::var_os("OFR_SOCKET")
        .map(std::path::PathBuf::from)
        .filter(|p| p.is_absolute())
    {
        return p;
    }
    match std::env::var_os("XDG_RUNTIME_DIR")
        .map(std::path::PathBuf::from)
        .filter(|p| p.is_absolute())
    {
        Some(dir) => dir.join("ofr").join("ofrd.sock"),
        None => {
            let user = std::env::var("USER").unwrap_or_else(|_| "user".into());
            std::env::temp_dir().join(format!("ofr-{user}")).join("ofrd.sock")
        }
    }
}

/// The version of the [`Activity`] schema. It changes only when an existing
/// field changes meaning; new kinds and new optional fields keep it.
pub const ACTIVITY_SCHEMA: u32 = 1;

macro_rules! id {
    ($(#[$m:meta])* $name:ident) => {
        $(#[$m])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub Uuid);

        impl $name {
            /// A new random id (UUIDv4), so short prefixes stay unique; order by time, not id.
            pub fn new() -> Self {
                Self(Uuid::new_v4())
            }

            /// The first 12 hex digits, as the CLI shows it.
            pub fn short(&self) -> String {
                self.0.simple().to_string()[..12].to_string()
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl FromStr for $name {
            type Err = uuid::Error;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Uuid::parse_str(s).map(Self)
            }
        }
    };
}

id!(
    /// A plan whose tasks go on a project's task list.
    PlanId
);
id!(
    /// A task: the spec's logical task tree, a root run and its child runs (§5.7).
    TaskId
);
id!(
    /// One run: one worker executing in one harness session, in its own sandbox.
    RunId
);
id!(
    /// A benchmark run: one start of a suite's trials (§5.8).
    BenchmarkRunId
);

id!(
    /// Identifies something a task handed over.
    DeliverableId
);
id!(
    /// A question put to a person: a gate opening or a missing decision.
    QuestionId
);

/// The seven states a run can be in. A task has no state of its own: it shows
/// its root run's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum RunState {
    /// Accepted, not started yet.
    Queued,
    /// Its sandbox is being prepared or its harness session is running.
    Inprogress,
    /// Paused at a gate, waiting for a person.
    Blocked,
    /// Finished: the harness returned a result, or the root scope reached `end`.
    Succeeded,
    /// Crashed or timed out after it started. `reason` says why.
    Failed,
    /// Could not start, for example a missing secret or a failed setup command.
    Error,
    /// Stopped by a person.
    Cancelled,
}

impl RunState {
    /// Whether the run has finished and will not change again.
    pub fn is_final(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Error | Self::Cancelled)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "QUEUED",
            Self::Inprogress => "INPROGRESS",
            Self::Blocked => "BLOCKED",
            Self::Succeeded => "SUCCEEDED",
            Self::Failed => "FAILED",
            Self::Error => "ERROR",
            Self::Cancelled => "CANCELLED",
        }
    }
}

impl fmt::Display for RunState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for RunState {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "QUEUED" => Self::Queued,
            "INPROGRESS" => Self::Inprogress,
            "BLOCKED" => Self::Blocked,
            "SUCCEEDED" => Self::Succeeded,
            "FAILED" => Self::Failed,
            "ERROR" => Self::Error,
            "CANCELLED" => Self::Cancelled,
            other => return Err(format!("unknown run state `{other}`")),
        })
    }
}

/// What a trigger aims at (§5.4): a worker, or a blueprint stage. With neither,
/// the target is the foreman.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Target {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (&self.worker, &self.stage) {
            (_, Some(s)) => write!(f, "stage {s}"),
            (Some(w), None) => write!(f, "worker {w}"),
            (None, None) => f.write_str("the foreman"),
        }
    }
}

/// `POST /v1/factories`: add a factory from a path on the daemon's machine.
/// With `init`, ofrd first writes the starter factory (`ofr init`'s files)
/// into that directory, which must be empty or missing.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddFactory {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    /// The factory's place on GitHub, instead of `path`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github: Option<GitHubFolder>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub init: Option<InitFactory>,
}

/// The starter factory to write before adding it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitFactory {
    /// The new factory's `name`.
    pub name: String,
}

/// `POST /v1/validate`: check the factory in a directory on ofrd's machine as
/// adding it would, without adding it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidateFactory {
    pub path: String,
}

/// What [`ValidateFactory`] found.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Validation {
    /// Whether there is no error: ofrd would load the factory.
    pub valid: bool,
    pub diagnostics: Vec<DiagnosticView>,
    /// factory.yaml as parsed, also when it breaks a rule. Absent only when it
    /// is not YAML.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest: Option<Value>,
    /// The resolved factory, as in [`FactoryConfig`], once there is no error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved: Option<Value>,
}

/// One problem in a factory's files.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiagnosticView {
    pub severity: DiagnosticSeverity,
    /// Relative to the factory root, with `/` between parts.
    pub file: String,
    /// From 1, when the problem has a place in the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<usize>,
    /// The rule broken: a section of the spec such as `§5.2`, or `schema`.
    pub rule: String,
    pub message: String,
    /// How to fix it, when ofr has a suggestion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub help: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DiagnosticSeverity {
    Error,
    Warning,
}

/// `GET /v1/folders?path=`: the folders in one directory on ofrd's machine,
/// so a control surface can pick a factory's directory where ofrd runs rather
/// than where the browser runs. Without `path`, ofrd's home directory.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FolderListing {
    /// The listed directory, absolute.
    pub path: String,
    /// The directory above it; none at the root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    /// Whether a `factory.yaml` sits in the listed directory itself.
    pub factory: bool,
    /// Its folders, by name. Files are left out.
    pub folders: Vec<FolderEntry>,
}

/// One folder of a [`FolderListing`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FolderEntry {
    pub name: String,
    /// Absolute.
    pub path: String,
    /// Whether it holds a `factory.yaml`.
    pub factory: bool,
}

/// `GET /v1/factories/{f}/files`: one file of the factory's tree (§2), as
/// ofrd reads it from the factory's directory now.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FactoryFileView {
    /// Relative to the factory root, with `/` between parts.
    pub path: String,
    pub size: u64,
    /// Hex SHA-256 of the file's bytes: the `base` of a later change.
    pub sha256: String,
}

/// `GET /v1/factories/{f}/files/{path}`: a file's text.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FactoryFileContent {
    pub path: String,
    pub content: String,
    pub sha256: String,
}

/// `POST /v1/factories/{f}/changes`: files to write and delete in the
/// factory's directory, applied together only if the factory as changed is
/// valid, then reloaded.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FactoryChanges {
    #[serde(default)]
    pub writes: Vec<FileWrite>,
    #[serde(default)]
    pub deletes: Vec<FileDelete>,
    /// Who made the change, for ofrd's log.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

/// Write a file. `base` is the SHA-256 of the file as the writer read it;
/// absent means the file must not exist yet.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileWrite {
    pub path: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
}

/// Delete a file, as the deleter read it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileDelete {
    pub path: String,
    pub base: String,
}

/// `GET /v1/factories/{f}/secrets`: a secret the factory's runs read, and
/// whether it has a value and where from. Never the value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SecretStatus {
    pub name: String,
    pub set: bool,
    /// Where the value comes from; absent when it has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<SecretSource>,
    /// Why the factory needs it.
    #[serde(default)]
    pub role: SecretRole,
    /// Why the store could not be read, when it could not: `set` is then
    /// unknown and reported as false.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Whom a secret value set through ofr is for: a project, a factory, or, with
/// neither, everyone.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SecretScope {
    /// A repository, `owner/name` or `forge:owner/name`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// A factory's name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub factory: Option<String>,
}

/// `PUT /v1/secrets/{name}`: the value to keep. ofr never returns it.
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetSecret {
    pub value: String,
}

impl fmt::Debug for SetSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SetSecret(..)")
    }
}

/// A secret value set through ofr: its name and whom it is for, not the value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SecretView {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub factory: Option<String>,
    pub set_at: Timestamp,
}

/// Where a secret's value comes from. The first that has one wins, in this
/// order; the first three are set through ofr.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SecretSource {
    /// Set for the task's project.
    Project,
    /// Set for the factory.
    Factory,
    /// Set for everyone.
    Everyone,
    /// ofrd's environment.
    Environment,
    /// The Infisical project named in ofrd.toml's `[secrets.infisical]`.
    Infisical,
}

/// Why a factory needs a secret.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SecretRole {
    /// Listed in factory.yaml's `secrets` (§5.1).
    #[default]
    Declared,
    /// A harness logs in with it under `auth.source: environment`, such as
    /// `CLAUDE_CODE_OAUTH_TOKEN`; any one of a harness's logins is enough.
    HarnessLogin,
    /// A code forge clones private repositories with it, such as `GITHUB_TOKEN`.
    CloneToken,
    /// A runner's `registryCredentialSecretName` (§5.5): ofrd pulls the
    /// runner's private image with it.
    RegistryCredential,
}

/// `GET /v1/factories/{f}/identity`: what AWS and GCP need to trust a
/// factory's runs (`cloudProviders`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentityView {
    /// ofrd's OIDC issuer URL, `<ingress_url>/oidc`, when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    /// The issuer's public keys (a JWK set), for providers that take them
    /// uploaded instead of fetching them, such as GCP.
    pub jwks: Value,
    /// The token subject of each worker's runs.
    pub subjects: Vec<String>,
    /// `cloudProviders.aws.roleArn`, when declared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aws_role_arn: Option<String>,
    /// The token audience for `cloudProviders.gcp`, when declared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gcp_audience: Option<String>,
}

/// `GET /v1/sandboxes`: one run's sandbox and the disk it holds, like
/// `docker ps --size`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SandboxView {
    /// The runner's id for it, such as a container id.
    pub id: String,
    pub task: TaskId,
    pub run: RunId,
    /// Whether it is running; a sleeping sandbox is stopped but kept.
    pub running: bool,
    /// The disk its writable layer holds, in bytes, when the runner can say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
}

/// `GET /v1/system`: how this ofrd is reached from outside, for setup screens.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SystemView {
    /// The ingress listener's address (`ingress_listen`), when it is on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress_listen: Option<String>,
    /// The base URL senders use for webhooks (`ingress_url`, or
    /// `http://` + `ingress_listen`), when the ingress is on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingress_url: Option<String>,
    /// Whether `ingress_url` is reachable only from this machine
    /// (loopback), so services such as Slack and GitHub cannot reach it.
    #[serde(default)]
    pub ingress_local_only: bool,
    /// The secret store ofrd reads after its environment, when one is
    /// configured, so a setup screen can say where to set a missing secret.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_store: Option<SecretStoreView>,
    /// Where ofrd exports traces, when it does. Never a credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telemetry: Option<TelemetryView>,
}

/// Where ofrd exports traces.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum TelemetryView {
    /// `[langfuse]`: traces to Langfuse's OTLP endpoint (and, later, scores).
    Langfuse { url: String },
    /// The standard `OTEL_EXPORTER_OTLP_*` variables: traces to any OTLP/HTTP endpoint.
    Otlp { endpoint: String },
}

/// A secret store ofrd reads: where values are set. Never a credential.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum SecretStoreView {
    /// `[secrets.infisical]`. `path` may hold `{factory}`, the factory's name.
    #[serde(rename_all = "camelCase")]
    Infisical {
        url: String,
        project_id: String,
        environment: String,
        path: String,
    },
}

/// `GET /v1/factories/{f}/config`: factory.yaml as parsed, and the resolved
/// factory `ofr config --json` prints (every run spec, with origins).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FactoryConfig {
    pub manifest: Value,
    pub resolved: Value,
}

/// `POST /v1/factories/{f}/tasks`: a manual trigger, a target and a prompt,
/// plus any repositories requested at launch (§5.1).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubmitTask {
    #[serde(flatten)]
    pub target: Target,
    pub prompt: String,
    /// Repositories to prepare for every run of the task, in addition to its
    /// run spec's, in the shape of `requiredRepos`: declared ones, or any on
    /// one of the factory's `codeForges`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<RepoRequest>,
    /// The caller's own names and values, kept with the task and returned as
    /// given. ofr reads nothing into them; `GET /v1/tasks?label=` finds tasks by them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    /// What the task may spend before it asks. Default: the factory's `taskLimitUsd`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_usd: Option<f64>,
}

/// `POST /v1/tries`: do one task with a factory that is not added, such as a
/// draft. It is sealed: nothing it does reaches a code forge.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TryFactory {
    /// The factory's folder on the daemon's machine. The task works from a copy.
    pub path: String,
    pub prompt: String,
    /// The repository to work on, as a private copy. Without one the task has
    /// only those the factory names itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<RepoRequest>,
    /// The factory's secrets this try may have, beside the harness's login.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<String>,
    /// What it may spend before it asks. Default: $10.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_usd: Option<f64>,
}

/// `POST /v1/factories/{f}/check`: what a task with this target and these
/// repositories would miss, without starting it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckStart {
    #[serde(flatten)]
    pub target: Target,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<RepoRequest>,
}

/// What [`CheckStart`] found.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartCheck {
    /// Whether no `required` secret is missing.
    pub ready: bool,
    /// Required ones first.
    pub missing: Vec<MissingSecret>,
}

/// A secret without a value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MissingSecret {
    /// Its name, or for a harness login every name that would do: one is enough.
    pub names: Vec<String>,
    pub role: SecretRole,
    /// Whether a run the task makes itself cannot start without it. False for
    /// secrets only other workers read, which matter when one of them is
    /// spawned, and for a clone token, which only private repositories need.
    pub required: bool,
    /// The workers whose runs read it; empty for a clone token.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workers: Vec<String>,
    /// Why the store could not be read, when it could not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// A repository requested at launch: `owner`, `name` and, when the same
/// repository is on several forges, `codeForge` (§5.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepoRequest {
    pub owner: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code_forge: Option<String>,
}

impl std::str::FromStr for RepoRequest {
    type Err = String;

    /// `owner/name`, or `forge:owner/name`.
    fn from_str(s: &str) -> Result<Self, String> {
        let (forge, rest) = match s.split_once(':') {
            Some((f, r)) => (Some(f.to_string()), r),
            None => (None, s),
        };
        match rest.split_once('/') {
            Some((owner, name)) if !owner.is_empty() && !name.is_empty() && !name.contains('/') => Ok(Self {
                owner: owner.into(),
                name: name.into(),
                code_forge: forge.filter(|f| !f.is_empty()),
            }),
            _ => Err(format!(
                "`{s}` is not a repository: write owner/name, or forge:owner/name"
            )),
        }
    }
}

impl fmt::Display for RepoRequest {
    /// The form [`FromStr`] reads.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(forge) = &self.code_forge {
            write!(f, "{forge}:")?;
        }
        write!(f, "{}/{}", self.owner, self.name)
    }
}

/// A factory hosted by ofrd.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FactoryView {
    /// The factory's `name` from factory.yaml, its id in the API.
    pub name: String,
    /// The factory root on the daemon's machine.
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub workers: Vec<String>,
    pub foreman: String,
    pub has_blueprint: bool,
    pub added_at: Timestamp,
    /// The Git commit the factory was at when it was last loaded. Absent when
    /// its directory is not in a Git checkout, or its files differ from the commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    /// Git's name for the factory's folder in that commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tree: Option<String>,
    /// Where on GitHub the factory is from. Its files here are ofrd's copy
    /// then, and change only by an update.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github: Option<GitHubFactory>,
}

/// A folder of a branch of a GitHub repository, written
/// `owner/name/folder@branch`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitHubFolder {
    /// `owner/name`.
    pub repo: String,
    /// Absent: the repository's top.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub folder: Option<String>,
    /// Absent in a request: the repository's default branch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

impl std::fmt::Display for GitHubFolder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.repo)?;
        if let Some(folder) = &self.folder {
            write!(f, "/{folder}")?;
        }
        if let Some(branch) = &self.branch {
            write!(f, "@{branch}")?;
        }
        Ok(())
    }
}

impl FromStr for GitHubFolder {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        let (place, branch) = match s.split_once('@') {
            Some((p, b)) => (p, Some(b.to_string())),
            None => (s, None),
        };
        let mut parts = place.trim_end_matches('/').splitn(3, '/');
        match (parts.next(), parts.next(), parts.next()) {
            (Some(owner), Some(name), folder) if !owner.is_empty() && !name.is_empty() => Ok(Self {
                repo: format!("{owner}/{name}"),
                folder: folder.map(String::from),
                branch,
            }),
            _ => Err(format!(
                "`{s}` is not a place on GitHub; write owner/name/folder@branch, of which the folder and the branch may be left out"
            )),
        }
    }
}

/// Where a factory is from on GitHub, and what ofrd last saw there.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitHubFactory {
    #[serde(flatten)]
    pub place: GitHubFolder,
    /// When ofrd last asked GitHub for the branch's commit and got it. Absent
    /// until it has since it started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checked_at: Option<Timestamp>,
    /// The branch's commit, when it is not the one in use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub new_commit: Option<String>,
    /// Why the last check or update did not work. The factory goes on with
    /// the version it has.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub problem: Option<UpdateProblem>,
}

/// Why a factory could not be updated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateProblem {
    /// The version that cannot be used. Absent when GitHub could not be read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    pub message: String,
    /// The version's errors, as `ofr validate` shows them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<String>,
}

/// A task: its root run and every child run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskView {
    pub id: TaskId,
    pub factory: String,
    pub target: Target,
    pub prompt: String,
    /// The root run's state.
    pub state: RunState,
    pub created_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
    /// The root run first, then child runs in the order they started.
    pub runs: Vec<RunView>,
    /// The innermost blueprint stage the task is at, by name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    /// That stage's `displayName`, when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage_display: Option<String>,
    /// Every question put to a person, open or answered, oldest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub questions: Vec<QuestionView>,
    /// The automation and event that started the task; absent for a manual submit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<TriggerView>,
    /// The benchmark trial the task is, when a benchmark run started it (§5.8).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trial: Option<TrialRef>,
    /// It works on private copies, with nothing it does reaching a forge.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sealed: bool,
    /// It tries a factory that is not added (see [`TryFactory`]), and
    /// `factory` is only that factory's own name.
    #[serde(default, rename = "try", skip_serializing_if = "std::ops::Not::not")]
    pub is_try: bool,
    /// The labels the task was submitted with.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    /// The repositories the task works on: those requested at launch or by its
    /// automation, the one its GitHub event came from, then those its root run
    /// checks out anyway.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub repos: Vec<RepoRequest>,
    /// The Git commit of the factory the task runs, as in [`FactoryView::commit`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub factory_commit: Option<String>,
    /// What its runs have cost so far, judging included. Absent until a run
    /// has reported a cost.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    /// What it may spend before it asks a person; absent without a limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_usd: Option<f64>,
    /// What its runs handed over, oldest first. A later one with the same
    /// title is a newer version.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deliverables: Vec<DeliverableView>,
}

/// A file or a link a run handed over with the `deliver` tool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliverableView {
    pub id: DeliverableId,
    /// The run that delivered it.
    pub run: RunId,
    pub title: String,
    /// The file, which `GET /v1/tasks/{id}/deliverables/{d}` returns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<DeliveredFile>,
    /// The link, when it is not a file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub delivered_at: Timestamp,
}

/// A delivered file, as it was in the sandbox at that moment.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveredFile {
    pub name: String,
    /// Guessed from the name.
    pub media_type: String,
    pub size_bytes: u64,
}

/// Which trial a task is: one of a benchmark run, or a test run of an
/// improvement round's comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrialRef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub benchmark_run: Option<BenchmarkRunId>,
    /// The improvement round it belongs to, by its task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round: Option<TaskId>,
    /// The suite's `name`.
    pub suite: String,
    /// The configuration's `name`.
    pub configuration: String,
    /// The benchmark task's slug.
    pub task: String,
}

/// `POST /v1/factories/{f}/benchmarks/{suite}/runs`: run a suite's trials.
/// Empty lists mean every configuration and every task.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartBenchmark {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub configurations: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tasks: Vec<String>,
    /// How many trials run at once. Default 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parallel: Option<usize>,
    /// Run the trials sealed: on private copies of their repositories, with a
    /// stand-in for `gh`, and without the factory's secrets.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sealed: bool,
}

/// An improvement round (ofr's choice): a task in which a worker with
/// `x-comparisons: run` works on its own factory.
/// `GET /v1/factories/{f}/rounds`, `GET /v1/rounds/{task}`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoundView {
    /// The round's task, whose id is also the round's.
    pub task: TaskId,
    pub factory: String,
    /// The task's state.
    pub state: RunState,
    pub started_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
    /// The commit of the factory the round works with, when it is at one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    /// What the round's test runs and their judges cost so far.
    pub spent_usd: f64,
    /// The latest comparison. Another one starts only when it failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comparison: Option<ComparisonView>,
    /// The first pull request the round's worker names in what it hands on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_request: Option<String>,
    /// The task's result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<String>,
}

/// A comparison of the factory in use with a changed one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComparisonView {
    pub id: String,
    /// The commit with the changed factory.
    pub commit: String,
    /// INPROGRESS, then SUCCEEDED with a `result`, or FAILED with an `error`.
    pub state: RunState,
    pub started_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<ComparisonResult>,
    /// In the order they start.
    pub runs: Vec<TestRunView>,
}

/// One test task done once by one version of the factory.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestRunView {
    /// The test task, as `suite/task`, and its configuration when the suite has some.
    pub name: String,
    /// The round's worker does not learn its name.
    pub hidden: bool,
    /// Whether the changed factory does it.
    pub changed: bool,
    /// Its latest try. One that fails for a reason of its own is tried twice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskId>,
    /// Absent until it is judged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passed: Option<bool>,
}

/// What a finished comparison found: what `factory-compare` prints, and what
/// `/factory/comparisons/<id>.json` holds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ComparisonResult {
    pub id: String,
    pub finished_at: Timestamp,
    pub runs_per_task: usize,
    pub current: VersionResult,
    pub changed: VersionResult,
    /// Each visible test task's results.
    pub visible: BTreeMap<String, ByVersion<TaskTally>>,
    /// The hidden test tasks, only as totals.
    pub hidden: HiddenResults,
    /// How much more a passed run costs with the changed factory, in percent.
    /// Absent when either version passed none, or spent nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_per_success_change_percent: Option<f64>,
}

/// One version of the factory, over all its test runs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VersionResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    /// Git's name for exactly the files compared: `git rev-parse COMMIT:FOLDER`.
    pub tree: String,
    pub visible_passes: usize,
    pub cost_usd: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_per_success_usd: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ByVersion<T> {
    pub current: T,
    pub changed: T,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskTally {
    pub passes: usize,
    pub runs: usize,
    pub average_cost_usd: f64,
    pub average_seconds: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HiddenResults {
    /// How many test tasks there are.
    pub tasks: usize,
    #[serde(flatten)]
    pub totals: ByVersion<Passes>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Passes {
    pub passes: usize,
    pub runs: usize,
}

/// A pull request a sealed task opened with the stand-in for `gh`. It exists
/// nowhere else. `GET /v1/tasks/{id}/pull-requests`
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SealedPullRequest {
    /// `OWNER/NAME`.
    pub repository: String,
    pub number: u64,
    pub title: String,
    #[serde(default)]
    pub body: String,
    /// `OPEN`, `CLOSED` or `MERGED`.
    pub state: String,
    #[serde(rename(deserialize = "headRefName", serialize = "branch"), alias = "branch")]
    pub branch: String,
    #[serde(rename(deserialize = "baseRefName", serialize = "base"), alias = "base")]
    pub base: String,
    /// What it changes. A very long one is cut.
    #[serde(default)]
    pub diff: String,
}

/// A benchmark run (§5.8): every chosen task under every chosen configuration,
/// one trial each, with the suite as it was when the run started.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BenchmarkRunView {
    pub id: BenchmarkRunId,
    pub factory: String,
    /// The suite's `name` and directory.
    pub suite: String,
    pub suite_slug: String,
    pub target: Target,
    pub parallel: usize,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sealed: bool,
    /// QUEUED, INPROGRESS, then SUCCEEDED once every trial has ended and been
    /// judged, or CANCELLED.
    pub state: RunState,
    pub created_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
    pub trials: Vec<TrialView>,
    /// One row per configuration, in the suite's order.
    #[serde(default)]
    pub summary: Vec<ConfigurationSummary>,
}

/// One task under one configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrialView {
    pub configuration: String,
    /// The benchmark task's slug and title.
    pub task_slug: String,
    pub title: String,
    /// The trial's task, once it started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskId>,
    /// QUEUED before it starts, then its task's state.
    pub state: RunState,
    /// The built-in correctness verdict, once judged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correct: Option<bool>,
    /// Every score of the trial's task, correctness included.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scores: Vec<ScoreView>,
    /// The work's cost, without judging.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    /// Judging's cost.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub judge_cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
}

/// How one configuration did, over its finished trials (Warp's rules: a
/// missing score is not a zero; total cost includes failed trials and judging).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigurationSummary {
    pub configuration: String,
    pub trials: usize,
    /// Trials whose task has ended.
    pub finished: usize,
    /// Trials whose task ended SUCCEEDED: the only ones average cost and
    /// time are taken over.
    #[serde(default)]
    pub succeeded: usize,
    /// Trials judged correct, and judged at all.
    pub correct: usize,
    pub judged: usize,
    /// Trials whose judging failed: neither correct nor not.
    pub scoring_errors: usize,
    /// Each factory scorer's average score, over the trials it judged.
    #[serde(default)]
    pub scorers: Vec<ScorerAverage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avg_cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub avg_duration_ms: Option<u64>,
    pub total_cost_usd: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScorerAverage {
    pub scorer: String,
    pub average: f64,
    pub count: usize,
}

/// What started a task from an automation (§5.4).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerView {
    /// The automation, `automations/<name>/automation.md`.
    pub automation: String,
    /// The trigger's `provider` and `event`, such as `github` and `issue_labeled`.
    /// Absent when a person fired the automation by hand.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    /// The schedule's `name`, for a named schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    /// The webhook, `webhooks/<name>.yaml`, for a custom webhook.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook: Option<String>,
    /// ofr's id of the delivery that carried the event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery: Option<String>,
    /// Who fired the automation by hand.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fired_by: Option<String>,
    /// The conversation the event came from, such as a Slack thread. The task
    /// talks there: it posts its questions and result, and takes answers from replies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<ThreadRef>,
}

/// A thread in an integration's conversation (`integrations`, ofr's choice).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadRef {
    /// The integration's `type`, such as `slack`.
    pub integration: String,
    /// The conversation, such as a Slack channel id, or a Linear workspace id.
    pub channel: String,
    /// The thread's first message, such as its Slack `ts`, or a Linear issue id.
    pub thread: String,
    /// The message the event was about, which ofr reacts to.
    pub message: String,
}

impl fmt::Display for TriggerView {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "automation {}", self.automation)?;
        match (&self.provider, &self.event) {
            (Some(p), Some(e)) => write!(f, " on {p} {e}")?,
            _ => write!(f, ", fired by {}", self.fired_by.as_deref().unwrap_or("hand"))?,
        }
        if let Some(w) = &self.webhook {
            write!(f, " from webhook {w}")?;
        }
        if let Some(s) = &self.schedule {
            write!(f, " (schedule {s})")?;
        }
        Ok(())
    }
}

/// An automation as ofrd runs it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutomationView {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    pub enabled: bool,
    /// A person paused it here: its triggers start nothing until they resume it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
    pub target: Target,
    pub triggers: Vec<TriggerSummary>,
}

/// `PUT /v1/factories/{f}/automations/{a}/paused`
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PauseAutomation {
    pub paused: bool,
}

/// A schedule's start that did not happen because ofrd was not running, or
/// its machine slept. It waits for a person to run or skip it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MissedStart {
    pub id: String,
    pub factory: String,
    pub automation: String,
    /// The schedule's `name`, when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    /// When it was due: the last time, when it missed several.
    pub due_at: Timestamp,
    /// How many it missed. They are run or skipped as one.
    pub count: u64,
}

/// `POST /v1/missed/{id}`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AnswerMissed {
    pub action: MissedAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MissedAction {
    /// Start the automation's task now, once.
    Run,
    Skip,
}

/// What became of a missed start.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MissedAnswered {
    pub missed: MissedStart,
    /// The task it started, when it was run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<TaskView>,
}

/// One of an automation's triggers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TriggerSummary {
    pub provider: String,
    pub event: String,
    /// A schedule's `cron` and `name`, and when it fires next.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_fire: Option<Timestamp>,
    /// The webhook a `webhook` trigger listens to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook: Option<String>,
    /// Where its deliveries go, relative to ofrd's ingress listener, such as
    /// `/hooks/ofr-dev/webhooks/ci-alerts`. Absent for schedules.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// The full URL to give the sender, when ofrd's ingress listener is on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// `POST /v1/factories/{f}/automations/{a}/fire`: start an automation's task
/// now, as if its trigger had fired, with an optional event payload.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FireAutomation {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

/// What became of one delivery to ofrd's ingress (§5.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryOutcome {
    /// Authenticated and matched against the factory's automations.
    Accepted,
    /// Seen before: nothing started.
    Duplicate,
    /// Refused: bad credentials or signature, not JSON, or too large.
    Rejected,
}

/// One delivery to ofrd's ingress, kept with the factory's recent deliveries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveryView {
    /// ofr's id for the delivery.
    pub id: String,
    pub factory: String,
    /// Where it arrived: `webhooks/<name>`, `forges/github`, `slack` or `linear`.
    pub source: String,
    pub received_at: Timestamp,
    /// The sender's delivery id, or a hash of the body; duplicates share it.
    pub key: String,
    pub outcome: DeliveryOutcome,
    /// The HTTP status ofrd answered with.
    pub status: u16,
    /// The event it carried, such as `github` `issue_labeled`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    /// Why it was refused or ignored, or what matched.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// The tasks it started, one per matching automation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub started: Vec<StartedTask>,
}

/// `GET /v1/slack`: the one Slack app every factory on this ofrd shares
/// (ofr's choice), and which factory listens where.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlackView {
    /// Where Slack sends events, relative to the ingress URL: `/hooks/slack`.
    pub path: String,
    /// The app's signing secret and bot token: ofrd's own secrets.
    pub secrets: Vec<SecretStatus>,
    /// When ofrd last answered Slack's URL check, since it started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url_checked_at: Option<Timestamp>,
    /// When ofrd last took a verified event, since it started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_event_at: Option<Timestamp>,
    /// The last delivery ofrd refused, and why, since it started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_refusal: Option<AppRefusal>,
    /// Every enabled Slack trigger, by factory and automation.
    pub listeners: Vec<SlackListener>,
}

/// A Slack or Linear delivery ofrd refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppRefusal {
    pub at: Timestamp,
    pub status: u16,
    pub reason: String,
}

/// One factory's Slack trigger: what starts its tasks, and where.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlackListener {
    pub factory: String,
    pub automation: String,
    /// The trigger's event, such as `app_mention`.
    pub event: String,
    /// The channels it names (`channels` and `channel_ids`, as written);
    /// empty when it listens in every channel the app is in.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub channels: Vec<String>,
    /// Channels it leaves out (`channel_ids: {not_in: [...]}`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub except: Vec<String>,
}

/// `GET /v1/linear`: the one Linear app every factory on this ofrd shares
/// (ofr's choice), and which label starts which factory.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinearView {
    /// Where Linear sends events, relative to the ingress URL: `/hooks/linear`.
    pub path: String,
    /// The app's client id and secret, and the webhook's signing secret:
    /// ofrd's own secrets.
    pub secrets: Vec<SecretStatus>,
    /// When ofrd last took a verified event, since it started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_event_at: Option<Timestamp>,
    /// The last delivery ofrd refused, and why, since it started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_refusal: Option<AppRefusal>,
    /// Every enabled Linear trigger, by factory and automation.
    pub listeners: Vec<LinearListener>,
}

/// One factory's Linear trigger: the labels that start its tasks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LinearListener {
    pub factory: String,
    pub automation: String,
    /// The trigger's event, such as `issue_labeled`.
    pub event: String,
    /// The labels it names; empty when any label starts it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
}

/// A task an event started.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StartedTask {
    pub automation: String,
    pub task: TaskId,
}

/// One run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunView {
    pub id: RunId,
    pub task: TaskId,
    /// The run that started this one; absent for the root run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<RunId>,
    pub worker: String,
    pub state: RunState,
    /// Why the run FAILED, hit an ERROR or was CANCELLED.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub created_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
    /// The harness's final answer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    /// The blueprint stage this run is working on, or last worked on: the stage
    /// a child run was given, or the stage its scope is at. Absent without a blueprint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    /// Set on a scorer run (§5.7): the scorer's `name`. A scorer run belongs
    /// to the task it judges, under the run it judges, and never changes the
    /// task's state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scorer: Option<String>,
}

/// What one score judged (§5.7): a run of a targeted worker, one visit to a
/// targeted stage, or the whole task.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum ScoreUnit {
    /// A run of a worker a scorer's `workers` names.
    Run { run: RunId },
    /// One visit to a stage a scorer's `stages` names: the activity from the
    /// stage's start to its finish, recorded at `finished` (an activity seq).
    Stage { stage: String, run: RunId, finished: u64 },
    /// The whole task tree (`scopeMode: task`), leaving out scorer runs.
    Task,
}

impl ScoreUnit {
    /// A stable key, unique within a task.
    pub fn key(&self) -> String {
        match self {
            Self::Run { run } => format!("run:{run}"),
            Self::Stage { stage, finished, .. } => format!("stage:{stage}:{finished}"),
            Self::Task => "task".into(),
        }
    }

    /// The run the score sits under: the judged run, the stage's run, or `None` for the task.
    pub fn run(&self) -> Option<RunId> {
        match self {
            Self::Run { run } | Self::Stage { run, .. } => Some(*run),
            Self::Task => None,
        }
    }
}

impl fmt::Display for ScoreUnit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Run { run } => write!(f, "run {}", run.short()),
            Self::Stage { stage, .. } => write!(f, "stage {stage}"),
            Self::Task => f.write_str("the task"),
        }
    }
}

/// Where a score stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScoreStatus {
    /// The judge is working.
    Pending,
    /// The judge returned a label.
    Done,
    /// The judge returned nothing: a scoring error, never a failing verdict.
    Error,
}

/// One scorer's result for one unit of one task (§5.7). A new result from the
/// same scorer for the same unit replaces the earlier one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScoreView {
    pub task: TaskId,
    pub factory: String,
    /// The scorer's `name`.
    pub scorer: String,
    pub unit: ScoreUnit,
    pub status: ScoreStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score: Option<f64>,
    /// `score >= passingScore`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub passed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<String>,
    /// Why there is no result, for a scoring error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// The judge's run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scorer_run: Option<RunId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    pub created_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
}

/// `POST /v1/tasks/{id}/scores`: score a task now, whatever the sampling rate.
/// With `run`, only that run's units; with `scorer`, only that scorer.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScoreRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scorer: Option<String>,
}

/// The answer that goes on after a run was cut off.
pub const RETRY: &str = "retry";
/// The answer that ends a run that was cut off.
pub const STOP: &str = "stop";

/// The answer to a [`QuestionKind::Limit`] question that sets a higher limit,
/// `limitUsd`, and goes on. The other one is [`STOP`].
pub const RAISE: &str = "raise";

/// What a spending limit is on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LimitOn {
    /// One task, all its runs and judging included.
    Task,
    /// All tasks of the factory in this calendar month.
    Month,
    /// The test runs of one improvement round.
    Round,
}

/// A spending limit and what it had come to. Costs are the harness's
/// estimates, not a bill.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpendingLimit {
    pub on: LimitOn,
    pub limit_usd: f64,
    pub spent_usd: f64,
}

/// `GET /v1/factories/{f}/settings`: what ofr keeps about a factory outside
/// its files. `null` is no limit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FactorySettings {
    /// What a new task may spend, unless it was started with its own limit.
    #[serde(default = "task_limit")]
    pub task_limit_usd: Option<f64>,
    /// What all the factory's tasks may spend in a calendar month.
    #[serde(default = "month_limit")]
    pub month_limit_usd: Option<f64>,
    /// Whether a factory from GitHub takes new versions by itself.
    #[serde(default = "yes")]
    pub auto_update: bool,
    /// What the test runs of one improvement round may spend.
    #[serde(default = "round_limit")]
    pub round_limit_usd: Option<f64>,
    /// The folder on the daemon's machine whose `benchmarks` folder holds the
    /// test tasks an improvement round's worker sees by name. Outside the
    /// factory, so its agents cannot read them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visible_tests: Option<String>,
    /// The same for the test tasks it sees only as totals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hidden_tests: Option<String>,
}

fn yes() -> bool {
    true
}

fn task_limit() -> Option<f64> {
    Some(10.0)
}

fn month_limit() -> Option<f64> {
    Some(150.0)
}

fn round_limit() -> Option<f64> {
    Some(25.0)
}

impl Default for FactorySettings {
    fn default() -> Self {
        Self {
            task_limit_usd: task_limit(),
            month_limit_usd: month_limit(),
            auto_update: true,
            round_limit_usd: round_limit(),
            visible_tests: None,
            hidden_tests: None,
        }
    }
}

/// A factory's settings, and what they apply to now.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FactorySettingsView {
    #[serde(flatten)]
    pub settings: FactorySettings,
    /// What the factory's tasks have spent in this calendar month.
    pub month_spent_usd: f64,
}

/// `PATCH /v1/factories/{f}/settings`: a field left out stays as it is, and
/// `null` removes the limit or the folder.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChangeSettings {
    #[serde(default, deserialize_with = "given", skip_serializing_if = "Option::is_none")]
    pub task_limit_usd: Option<Option<f64>>,
    #[serde(default, deserialize_with = "given", skip_serializing_if = "Option::is_none")]
    pub month_limit_usd: Option<Option<f64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_update: Option<bool>,
    #[serde(default, deserialize_with = "given", skip_serializing_if = "Option::is_none")]
    pub round_limit_usd: Option<Option<f64>>,
    #[serde(default, deserialize_with = "given", skip_serializing_if = "Option::is_none")]
    pub visible_tests: Option<Option<String>>,
    #[serde(default, deserialize_with = "given", skip_serializing_if = "Option::is_none")]
    pub hidden_tests: Option<Option<String>>,
}

/// A field that is there, `null` included.
fn given<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Option<T>>, D::Error> {
    Option::deserialize(d).map(Some)
}

/// What a question asks for.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuestionKind {
    /// A blueprint gate (§5.3).
    #[default]
    Gate,
    /// The missing decision when no edge's condition holds.
    Decision,
    /// The foreman's turn ended and it waits for your next message: the task
    /// is a conversation (ofr's choice). Answered with `POST /v1/tasks/{id}/messages`.
    Reply,
    /// The run was cut off or could not start (ofr's choice): [`RETRY`] goes on
    /// where it stopped, [`STOP`] ends it. The prompt says what happened.
    Retry,
    /// A spending limit is reached (ofr's choice): [`RAISE`] with a higher
    /// `limitUsd` goes on, [`STOP`] ends the run. `limit` has the numbers.
    Limit,
}

impl QuestionKind {
    /// Whether the run asks if it may go on, so that no other answers count
    /// and nobody answering ends it.
    pub fn asks_to_go_on(self) -> bool {
        matches!(self, Self::Retry | Self::Limit)
    }
}

/// A question a run put to a person: a blueprint gate (§5.3), the missing
/// decision when no edge's condition holds (ofr's choice, as Warp does), or
/// the foreman's "your turn" in a conversation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QuestionView {
    pub id: QuestionId,
    pub task: TaskId,
    /// The run that waits for the answer.
    pub run: RunId,
    #[serde(default)]
    pub kind: QuestionKind,
    /// The blueprint stage; empty for a reply.
    #[serde(default)]
    pub stage: String,
    /// The gate's name; absent for a missing decision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate: Option<String>,
    /// What the person is asked: the gate's prompt, or the agent's question.
    pub prompt: String,
    /// The gate's expected answers (its `outputs`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outputs: Option<String>,
    /// What the agent added when it opened the gate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// The answers to choose from, such as one button each. Empty when the
    /// question takes free text only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub answers: Vec<String>,
    /// The spending limit that was reached, as it was then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<SpendingLimit>,
    /// The tasks that one answer puts on the project's task list. `note`
    /// lists them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proposal: Option<Proposal>,
    pub opened_at: Timestamp,
    /// The answer as the agent reads it: free text, or the choice with any comment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<String>,
    /// Which of `answers` was chosen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub choice: Option<String>,
    /// Who answered, as the caller named themselves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_at: Option<Timestamp>,
}

impl QuestionView {
    pub fn is_open(&self) -> bool {
        self.answer.is_none()
    }
}

/// `POST /v1/tasks/{id}/questions/{question}`,
/// `POST /v1/tasks/{id}/gates/{stage}/{gate}` and
/// `POST /v1/tasks/{id}/stages/{stage}/decision`: a person's answer.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Answer {
    /// Free text, or with a `choice` an optional comment on it.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub answer: String,
    /// One of the question's `answers`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub choice: Option<String>,
    /// The new limit, with the choice [`RAISE`]. The answer `raise 20` says the same.
    /// With the answer that approves a [`Proposal`], what its tasks may spend together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_usd: Option<f64>,
    /// Who is answering. The control socket is owner-only, so this is a label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

/// `POST /v1/tasks/{id}/messages`: a person's next message to the foreman.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendMessage {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

/// `POST /v1/tasks/{id}/end`: end a conversation. The task ends SUCCEEDED.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EndTask {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

/// One item of the activity stream. The same shape is stored, streamed over
/// `GET /v1/activity` and printed by `ofr --json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Activity {
    /// [`ACTIVITY_SCHEMA`].
    pub schema: u32,
    /// Increases by one for every item ofrd records; resume a stream from it.
    pub seq: u64,
    pub time: Timestamp,
    pub factory: String,
    pub task: TaskId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<RunId>,
    #[serde(flatten)]
    pub kind: ActivityKind,
}

/// What happened.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ActivityKind {
    /// A trigger started a task.
    TaskSubmitted {
        target: Target,
        prompt: String,
        /// The automation and event, when an automation started it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trigger: Option<Box<TriggerView>>,
        /// The benchmark trial, when a benchmark run started it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trial: Option<Box<TrialRef>>,
    },
    /// A run moved to a new state.
    /// ofrd started again and picked the task up where it was waiting.
    TaskRecovered,
    RunState {
        worker: String,
        state: RunState,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent: Option<RunId>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    /// The run's sandbox exists, before setup commands run.
    SandboxReady { runner: String, image: String },
    /// A repository the run spec lists was cloned into the workspace, before
    /// setup commands run (§5.1). `repo` is `owner/name`.
    RepoCheckedOut { repo: String, path: String, commit: String },
    /// One of the runner's `setupCommands` finished.
    SetupCommand {
        command: String,
        exit_code: i64,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        output: String,
    },
    /// Something a person should know that changes nothing about the run's state.
    Notice { message: String },
    /// The run's `networkPolicy` (§5.1) refused a connection to `host`. It is
    /// recorded once per host per run, as a warning that does not change the
    /// run's state (Warp's `network/egress_blocked`).
    EgressBlocked { host: String },
    /// The harness session started.
    HarnessStarted {
        harness: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<String>,
    },
    /// Text the agent wrote.
    Message {
        text: String,
        /// The subagent that wrote it, when not the run's own agent: the
        /// subagent's id from [`ActivityKind::Subagent`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<String>,
    },
    /// The agent called a tool.
    ToolCall {
        id: String,
        name: String,
        input: Value,
        /// The subagent that called it, as in [`ActivityKind::Message`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<String>,
    },
    /// A tool returned.
    ToolResult {
        id: String,
        output: String,
        #[serde(default)]
        is_error: bool,
        /// The subagent whose tool it was, as in [`ActivityKind::Message`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent: Option<String>,
    },
    /// A subagent the run's agent started inside its session, such as a
    /// Claude Code `Agent` call, changed state. It may keep working in the
    /// background after the agent's turn ends. Its own messages and tool calls
    /// carry its `id` as `agent`.
    Subagent {
        /// The id of the tool call that started it.
        id: String,
        /// `running`, then `completed`, `failed` or `stopped`.
        status: String,
        /// What it was asked to do, in a few words.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        /// What it is doing now, while it runs.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        activity: Option<String>,
        /// Its final report, when it ended.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
    },
    /// The task entered a blueprint stage (§5.3).
    StageStarted {
        stage: String,
        worker: String,
        /// `inline` in the scope worker's session, `child-run`, or `scope` for a nested scope.
        execution: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        inputs: Option<String>,
    },
    /// The scope's worker named the edge out of a stage, or out of `start`.
    StageFinished {
        stage: String,
        to: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outputs: Option<String>,
    },
    /// A gate opened; the run is BLOCKED until a person answers.
    GateOpened {
        question: QuestionId,
        stage: String,
        gate: String,
        prompt: String,
        outputs: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        note: Option<String>,
        /// The answers to choose from, when the gate names them.
        #[serde(default, skip_serializing_if = "<[_]>::is_empty")]
        answers: Box<[String]>,
    },
    /// No edge's condition held, so the run asks a person; it is BLOCKED until answered.
    DecisionAsked {
        question: QuestionId,
        stage: String,
        prompt: String,
    },
    /// The run was cut off or could not start, and it asks a person whether to
    /// try again or stop; it is BLOCKED until answered. `stage` is empty
    /// outside a blueprint.
    RetryAsked {
        question: QuestionId,
        stage: String,
        reason: String,
    },
    /// A spending limit is reached, and the run asks a person whether to raise
    /// it or stop; it is BLOCKED until answered. `stage` is empty outside a
    /// blueprint.
    LimitReached {
        question: QuestionId,
        stage: String,
        reason: String,
        limit: SpendingLimit,
    },
    /// A run handed over a file or a link.
    Delivered { deliverable: Box<DeliverableView> },
    /// A person answered a gate, a decision, or whether to go on.
    Answered {
        question: QuestionId,
        stage: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gate: Option<String>,
        answer: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        choice: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        by: Option<String>,
    },
    /// The foreman's turn ended and the task waits for your next message.
    /// BLOCKED until a message or End.
    YourTurn {
        question: QuestionId,
        /// The foreman's last message.
        message: String,
    },
    /// A person's message to the foreman. `queued` when the foreman was still
    /// working, so it goes in when the turn ends.
    UserMessage {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        by: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        queued: bool,
    },
    /// A conversation ended: the foreman called `end_task`, a person pressed
    /// End, or it was idle too long. The task ends SUCCEEDED.
    ConversationEnded {
        /// `foreman`, `idle`, or who pressed End.
        by: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<String>,
    },
    /// A scorer judged part of the task (§5.7). The judge's own activity is
    /// under its scorer run.
    ScoreRecorded {
        scorer: String,
        unit: ScoreUnit,
        label: String,
        score: f64,
        passed: bool,
        #[serde(default, skip_serializing_if = "String::is_empty")]
        reasoning: String,
    },
    /// A scorer's judge returned no result: a scoring error, not a failing verdict.
    ScoringFailed {
        scorer: String,
        unit: ScoreUnit,
        error: String,
    },
    /// The harness session finished a turn with this result.
    Result {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        is_error: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost_usd: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        input_tokens: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output_tokens: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        turns: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
        /// The agent started this turn by itself, such as when a background
        /// subagent finished, so it answers no message.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        unprompted: bool,
    },
}

impl ActivityKind {
    /// Its name in `kind`, such as `run_state`.
    pub fn name(&self) -> String {
        let v = serde_json::to_value(self).unwrap_or_default();
        v["kind"].as_str().unwrap_or_default().into()
    }

    /// Whether a kind has this name. The error lists those that exist.
    pub fn check_name(name: &str) -> Result<(), String> {
        let read = serde_json::from_value::<Self>(serde_json::json!({"kind": name}));
        match read.map_err(|e| e.to_string()) {
            Err(e) if e.starts_with("unknown variant") => Err(format!("no such kind of activity: {e}")),
            // The name is known, though its fields are missing.
            _ => Ok(()),
        }
    }
}

/// The tasks a gate asks about (ofr's extension `x-approves-tasks`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Proposal {
    pub plan: PlanId,
    /// How many tasks.
    pub tasks: u32,
    /// The one of the question's `answers` that puts them on the list.
    pub approve: String,
    /// What they may spend together, unless the answer's `limitUsd` says
    /// otherwise. Absent without a limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_usd: Option<f64>,
}

/// Where an entry of a project's task list is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryStatus {
    /// An agent found it. It starts only once a person says so.
    Suggested,
    /// ofr starts it when its turn comes.
    Todo,
    /// The entry's `task` works on it, or waits for a person.
    Working,
    /// Its task ended without a merged pull request. A person decides.
    Stuck,
    /// Merged, or a person said so.
    Done,
    Dropped,
}

impl EntryStatus {
    /// Nothing waits for it any more.
    pub fn is_over(self) -> bool {
        matches!(self, Self::Done | Self::Dropped)
    }
}

/// How a list decides what starts next. The spec has none (ofr's choice).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ListMethod {
    /// One list in order: the first entry that waits for nothing is next.
    #[default]
    Kanban,
}

/// `GET /v1/lists`: a project's task list in short.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskListSummary {
    pub repo: RepoRequest,
    pub method: ListMethod,
    pub paused: bool,
    pub suggested: u32,
    pub todo: u32,
    pub working: u32,
    pub stuck: u32,
    pub done: u32,
    pub changed_at: Timestamp,
}

/// `GET /v1/lists/{owner}/{name}`: a project's task list. A project that has
/// none yet shows an empty one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TaskListView {
    pub repo: RepoRequest,
    pub method: ListMethod,
    /// A person stopped it: nothing starts by itself.
    pub paused: bool,
    /// In the order they are done.
    pub entries: Vec<ListEntryView>,
    /// The approved plans, oldest first.
    pub plans: Vec<ListPlanView>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListEntryView {
    /// Its number in the project, which never changes.
    pub number: u32,
    pub title: String,
    /// What has to be true when it is done.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub text: String,
    pub status: EntryStatus,
    /// The factory that does it.
    pub factory: String,
    /// The entries that have to be over first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waits_for: Vec<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<PlanId>,
    /// The task that proposed or suggested it. Absent for one a person added.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_task: Option<TaskId>,
    /// The person who added it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub added_by: Option<String>,
    /// The tasks that worked on it, the latest last.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tasks: Vec<TaskId>,
    /// Pull requests those delivered.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pull_requests: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    /// Why one that is to do does not start yet, why one is stuck, or how one
    /// was done without a pull request of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub added_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListPlanView {
    pub id: PlanId,
    /// The task that made it.
    pub task: TaskId,
    pub text: String,
    pub approved_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_by: Option<String>,
    /// What its tasks may spend together.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_usd: Option<f64>,
    pub spent_usd: f64,
}

/// `PATCH /v1/lists/{owner}/{name}`: stop or go on starting tasks.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChangeList {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused: Option<bool>,
}

/// `POST /v1/lists/{owner}/{name}/entries`: a person adds a task. It starts by
/// itself when its turn comes.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AddEntry {
    pub title: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub text: String,
    pub factory: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub waits_for: Vec<u32>,
    /// The entry it goes in front of. Absent: the end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
}

/// `PATCH /v1/lists/{owner}/{name}/entries/{number}`: a field left out stays
/// as it is.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChangeEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// `todo` starts a suggestion, or a stuck one again; `done` and `dropped`
    /// end it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<EntryStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waits_for: Option<Vec<u32>>,
    /// The entry it goes in front of; `null` is the end.
    #[serde(default, deserialize_with = "given", skip_serializing_if = "Option::is_none")]
    pub before: Option<Option<u32>>,
}

/// `PATCH /v1/lists/{owner}/{name}/plans/{id}`: `null` removes the limit.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ChangePlan {
    #[serde(default, deserialize_with = "given", skip_serializing_if = "Option::is_none")]
    pub limit_usd: Option<Option<f64>>,
}

/// `GET /v1/version`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VersionView {
    /// ofrd's version.
    pub version: String,
    pub api: String,
    /// The Open Factory Spec version ofrd reads.
    pub spec_version: String,
}

/// The body of every error response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorBody {
    pub error: String,
    /// Spec diagnostics, one per line, when a factory is refused.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn activity_is_flat_with_a_kind_tag() {
        let a = Activity {
            schema: ACTIVITY_SCHEMA,
            seq: 7,
            time: "2026-12-13T10:00:00Z".parse().unwrap(),
            factory: "f".into(),
            task: TaskId(Uuid::nil()),
            run: None,
            kind: ActivityKind::RunState {
                worker: "implement".into(),
                state: RunState::Inprogress,
                parent: None,
                reason: None,
            },
        };
        let v = serde_json::to_value(&a).unwrap();
        assert_eq!(
            v,
            json!({"schema": 1, "seq": 7, "time": "2026-12-13T10:00:00Z", "factory": "f",
                   "task": "00000000-0000-0000-0000-000000000000",
                   "kind": "run_state", "worker": "implement", "state": "INPROGRESS"})
        );
        assert_eq!(serde_json::from_value::<Activity>(v).unwrap(), a);
    }

    #[test]
    fn submit_flattens_the_target() {
        let s: SubmitTask = serde_json::from_value(json!({"worker": "w", "prompt": "p"})).unwrap();
        assert_eq!(s.target.worker.as_deref(), Some("w"));
        let s: SubmitTask = serde_json::from_value(json!({"prompt": "p"})).unwrap();
        assert_eq!(s.target, Target::default());
    }

    #[test]
    fn states_round_trip() {
        for s in [
            "QUEUED",
            "INPROGRESS",
            "BLOCKED",
            "SUCCEEDED",
            "FAILED",
            "ERROR",
            "CANCELLED",
        ] {
            assert_eq!(s.parse::<RunState>().unwrap().as_str(), s);
        }
    }
}
