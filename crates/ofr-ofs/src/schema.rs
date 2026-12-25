//! The spec's JSON Schemas, vendored byte for byte from the spec commits in
//! [`SpecVersion::commit`].

use std::sync::OnceLock;

use jsonschema::error::ValidationErrorKind;
use jsonschema::{Registry, Validator};
use serde_json::Value;

use crate::SpecVersion;
use crate::diagnostic::Diagnostic;
use crate::yaml::{Doc, Pos, escape};

/// The kinds of file the spec defines a schema for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Kind {
    Factory,
    Worker,
    Automation,
    Runner,
    Webhook,
    Scorer,
    BenchmarkSuite,
    BenchmarkTask,
}

impl Kind {
    pub const ALL: [Kind; 8] = [
        Kind::Factory,
        Kind::Worker,
        Kind::Automation,
        Kind::Runner,
        Kind::Webhook,
        Kind::Scorer,
        Kind::BenchmarkSuite,
        Kind::BenchmarkTask,
    ];

    /// File name of the schema under `schemas/`.
    pub fn file(self) -> &'static str {
        match self {
            Kind::Factory => "factory.schema.json",
            Kind::Worker => "worker.schema.json",
            Kind::Automation => "automation.schema.json",
            Kind::Runner => "runner.schema.json",
            Kind::Webhook => "webhook.schema.json",
            Kind::Scorer => "scorer.schema.json",
            Kind::BenchmarkSuite => "benchmark-suite.schema.json",
            Kind::BenchmarkTask => "benchmark-task.schema.json",
        }
    }

    fn source(self, version: SpecVersion) -> &'static str {
        macro_rules! both {
            ($file:literal) => {
                match version {
                    SpecVersion::V0_1 => include_str!(concat!("../schemas/", $file)),
                    SpecVersion::V0_2_0 => include_str!(concat!("../schemas/0.2.0/", $file)),
                }
            };
        }
        match self {
            Kind::Factory => both!("factory.schema.json"),
            Kind::Worker => both!("worker.schema.json"),
            Kind::Automation => both!("automation.schema.json"),
            Kind::Runner => both!("runner.schema.json"),
            Kind::Webhook => both!("webhook.schema.json"),
            Kind::Scorer => both!("scorer.schema.json"),
            Kind::BenchmarkSuite => both!("benchmark-suite.schema.json"),
            Kind::BenchmarkTask => both!("benchmark-task.schema.json"),
        }
    }
}

/// The schemas the others refer to, by file name.
fn shared(version: SpecVersion) -> &'static [(&'static str, &'static str)] {
    match version {
        SpecVersion::V0_1 => &[("common.schema.json", include_str!("../schemas/common.schema.json"))],
        SpecVersion::V0_2_0 => &[
            (
                "common.schema.json",
                include_str!("../schemas/0.2.0/common.schema.json"),
            ),
            (
                "import.schema.json",
                include_str!("../schemas/0.2.0/import.schema.json"),
            ),
        ],
    }
}

/// The schemas have no `$id`, so their relative `$ref`s ("common.schema.json#/…")
/// resolve against this base, where the shared definitions are registered.
const BASE: &str = "https://open-factory-spec.local/schemas/";

fn parse(src: &str) -> Value {
    serde_json::from_str(src).expect("vendored schema is valid JSON")
}

type Validators = Vec<((SpecVersion, Kind), Validator)>;

fn validators() -> &'static Validators {
    static V: OnceLock<Validators> = OnceLock::new();
    V.get_or_init(|| SpecVersion::ALL.into_iter().flat_map(compile).collect())
}

fn compile(version: SpecVersion) -> Validators {
    let base = format!("{BASE}{}/", version.name());
    let mut registry = Registry::new();
    for (file, source) in shared(version) {
        registry = registry
            .add(format!("{base}{file}"), parse(source))
            .expect("shared schema registers");
    }
    let registry = registry.prepare().expect("registry builds");
    let one = |kind: Kind| {
        let v = jsonschema::options()
            .with_registry(&registry)
            .with_base_uri(format!("{base}{}", kind.file()))
            .build(&parse(kind.source(version)))
            .unwrap_or_else(|e| panic!("vendored schema {} compiles: {e}", kind.file()));
        ((version, kind), v)
    };
    Kind::ALL.into_iter().map(one).collect()
}

fn validator(version: SpecVersion, kind: Kind) -> &'static Validator {
    &validators()
        .iter()
        .find(|(of, _)| *of == (version, kind))
        .expect("every kind has a validator")
        .1
}

/// The place in 0.1's schema of a rule that 0.2.0 has elsewhere, because it
/// holds there only without `extends`.
fn place_in_0_1(kind: Kind, path: &str) -> String {
    let path = path.replace("blueprintStage/else/", "blueprintStage/");
    let within = |prefix: &str| path.strip_prefix(prefix).map(String::from);
    match kind {
        Kind::Automation => within("/allOf/1/then").or_else(|| within("/allOf/2/").map(|p| format!("/allOf/1/{p}"))),
        Kind::Runner => within("/allOf/0/then"),
        // Two targets break a rule of their own too.
        Kind::Scorer if path.ends_with("/not") => Some("/oneOf".into()),
        Kind::Scorer => within("/allOf/0/then"),
        _ => None,
    }
    .unwrap_or(path)
}

/// Validates a document against its schema. `line_offset` is added to every line,
/// for frontmatter that starts below the first line of its file.
pub fn check(version: SpecVersion, kind: Kind, file: &str, doc: &Doc, line_offset: usize) -> Vec<Diagnostic> {
    let mut found: Vec<(String, bool, Diagnostic)> = Vec::new();
    for err in validator(version, kind).iter_errors(&doc.value) {
        let pointer = err.instance_path().as_str().to_string();
        let schema_path = err.schema_path().as_str().to_string();
        let is_type = matches!(err.kind(), ValidationErrorKind::Type { .. });
        let place = match version {
            SpecVersion::V0_1 => schema_path.clone(),
            SpecVersion::V0_2_0 => place_in_0_1(kind, &schema_path),
        };
        let (at, message, help) = match known(kind, &place, &pointer, &doc.value) {
            Some(k) => k,
            None => describe(err.kind(), &pointer, &doc.value),
        };
        let mut pos = doc.pos(&at);
        pos.line += line_offset;
        let mut d = Diagnostic::error(file, "schema", message).at(Pos {
            line: pos.line,
            col: pos.col,
        });
        d.help = help.or_else(|| Some(format!("see {}#{}", kind.file(), schema_path)));
        found.push((pointer, is_type, d));
    }
    // A wrong type is implied by any other error on the same value (`0.1` for "0.1").
    let others: Vec<String> = found.iter().filter(|f| !f.1).map(|f| f.0.clone()).collect();
    let mut out: Vec<Diagnostic> = found
        .into_iter()
        .filter(|(p, is_type, _)| !*is_type || !others.contains(p))
        .map(|f| f.2)
        .collect();
    out.sort_by_key(|d| (d.line, d.column));
    out.dedup_by(|a, b| a.line == b.line && a.message == b.message);
    out
}

/// Messages for the schemas' combined rules, in the spec's words, keyed by where
/// in the schema they fail.
fn known(kind: Kind, schema_path: &str, pointer: &str, root: &Value) -> Option<(String, String, Option<String>)> {
    let here = at_name(pointer);
    let present = |fields: &[&str]| -> Vec<String> {
        let obj = root.pointer(pointer).and_then(Value::as_object);
        fields
            .iter()
            .filter(|f| obj.is_some_and(|o| o.contains_key(**f)))
            .map(|f| f.to_string())
            .collect()
    };
    let first_ptr = |fields: &[String]| {
        fields
            .first()
            .map(|f| format!("{pointer}/{}", escape(f)))
            .unwrap_or(pointer.to_string())
    };
    let list = |fields: &[String]| fields.iter().map(|f| format!("`{f}`")).collect::<Vec<_>>().join(", ");
    let msg = |m: String| Some((pointer.to_string(), m, None));
    let ends = |s: &str| schema_path.ends_with(s);
    match kind {
        _ if ends("modelXorHarnessRequired/oneOf") => {
            msg(format!("{here} must declare exactly one of `model` or `harness` (§4)"))
        }
        _ if schema_path.contains("harnessOverride/allOf/1/anyOf") => {
            msg(format!("{here} must set at least one of `type`, `model`, `reasoningLevel` or `auth`"))
        }
        _ if schema_path.contains("mcpServerEntry/oneOf") => {
            msg(format!("{here} must declare exactly one of `command` (stdio) or `url` (HTTP)"))
        }
        _ if schema_path.contains("mcpServerEntry/allOf/0") => {
            msg(format!("{here}: `args` and `env` are only valid alongside `command`"))
        }
        _ if schema_path.contains("mcpServerEntry/allOf/1") => {
            msg(format!("{here}: `headers` is only valid alongside `url`"))
        }
        _ if schema_path.contains("blueprintEdges/oneOf") => {
            msg(format!("{here} must be a stage name, or a list of `{{stage, when}}` edges"))
        }
        _ if schema_path.contains("blueprintStage/oneOf") => msg(format!(
            "stage {here} must declare either `prompt` (a leaf stage) or both `start` and `stages` (a nested scope)"
        )),
        _ if schema_path.contains("startingRepoRefs/items/oneOf") => msg(format!(
            "{here} must be `<host>:<owner>/<repo>@<40-character commit SHA>`, or an object with `codeForge`, `owner`, `repo` and a 40-character `ref`"
        )),
        Kind::Scorer if schema_path == "/oneOf" => {
            msg("a scorer must target exactly one of `workers`, `stages` or `scopeMode: task` (§5.7)".into())
        }
        Kind::BenchmarkSuite if schema_path == "/oneOf" => {
            msg("a suite must target exactly one of `worker`, `stage` or `scopeMode: task` (§5.8)".into())
        }
        Kind::Automation if schema_path.starts_with("/allOf/1/then") => {
            let f = present(&["worker", "model", "harness", "runner", "secrets", "mcpServers", "requiredRepos"]);
            Some((
                first_ptr(&f),
                format!("an automation that targets a `stage` must not declare {} (§5.4)", list(&f)),
                Some("a stage target takes the stage's worker and settings; per-run overrides apply only to worker targets".into()),
            ))
        }
        Kind::Automation if schema_path.contains("trigger/allOf/0/then") => {
            msg(format!("{here} is a schedule trigger (`provider: schedule`, `event: cron_fired`), so it must declare `schedule.cron` (§5.4)"))
        }
        Kind::Automation if schema_path.contains("trigger/allOf/0/else") => Some((
            format!("{pointer}/schedule"),
            format!("{here} is not a schedule trigger, so it must not declare `schedule` (§5.4)"),
            None,
        )),
        Kind::Webhook if schema_path.starts_with("/allOf/0/then") => {
            msg("`signatureScheme` is required when `authMode` is `signature` (§5.6)".into())
        }
        Kind::Webhook if schema_path.starts_with("/allOf/0/else") => Some((
            "/signatureScheme".into(),
            "`signatureScheme` is only allowed when `authMode` is `signature` (§5.6)".into(),
            None,
        )),
        Kind::Runner if schema_path.starts_with("/allOf/0/then") => Some((
            "/platform".into(),
            "a Linux runner (the default OS) must declare `platform.linux.dockerImage` and must not declare `platform.mac` (§5.5)".into(),
            None,
        )),
        Kind::Runner if schema_path.starts_with("/allOf/1/then") => {
            Some(("/platform/linux".into(), "a macOS runner must not declare `platform.linux` (§5.5)".into(), None))
        }
        Kind::Runner if schema_path.starts_with("/allOf/2/then") => Some((
            "/platform".into(),
            "a Windows runner must not declare `platform.linux` or `platform.mac` (§5.5)".into(),
            None,
        )),
        _ if schema_path.contains("modelXorHarnessOptional/not") => Some((
            format!("{pointer}/harness"),
            format!("{here} must not declare both `model` and `harness`; they are mutually exclusive (§4)"),
            None,
        )),
        _ => None,
    }
}

fn at_name(pointer: &str) -> String {
    if pointer.is_empty() {
        "this file".to_string()
    } else {
        format!("`{}`", pointer.trim_start_matches('/').replace('/', "."))
    }
}

/// Turns a schema error into a message in the spec's terms, and picks the most
/// useful place to point at.
fn describe(kind: &ValidationErrorKind, pointer: &str, root: &Value) -> (String, String, Option<String>) {
    let here = at_name(pointer);
    let value = root.pointer(pointer);
    match kind {
        ValidationErrorKind::AdditionalProperties { unexpected } => {
            let first = unexpected.first().cloned().unwrap_or_default();
            let p = format!("{pointer}/{}", escape(&first));
            let names = unexpected
                .iter()
                .map(|u| format!("`{u}`"))
                .collect::<Vec<_>>()
                .join(", ");
            (
                p,
                format!("unknown field {names} in {here}"),
                Some("core objects reject unknown keys; put runtime-specific settings under an `x-` key (§1)".into()),
            )
        }
        ValidationErrorKind::Required { property } => {
            let name = property.as_str().unwrap_or_default();
            (
                pointer.to_string(),
                format!("{here} is missing required field `{name}`"),
                None,
            )
        }
        ValidationErrorKind::Enum { options } => {
            let opts: Vec<String> = options
                .as_array()
                .map(|a| a.iter().filter(|o| !o.is_null()).map(|o| o.to_string()).collect())
                .unwrap_or_default();
            let help = value.and_then(Value::as_str).and_then(|s| warp_hint(s, options));
            (
                pointer.to_string(),
                format!("{here} must be one of {}", opts.join(", ")),
                help,
            )
        }
        ValidationErrorKind::Constant { expected_value } => {
            let help = (expected_value.is_string() && value.is_some_and(Value::is_number))
                .then(|| format!("quote the value: {expected_value}"));
            (pointer.to_string(), format!("{here} must be {expected_value}"), help)
        }
        ValidationErrorKind::Type { kind } => (
            pointer.to_string(),
            format!("{here} has the wrong type: expected {}", type_name(kind)),
            None,
        ),
        ValidationErrorKind::OneOfNotValid { .. } | ValidationErrorKind::AnyOf { .. } => (
            pointer.to_string(),
            format!("{here} matches none of the allowed forms"),
            None,
        ),
        ValidationErrorKind::OneOfMultipleValid { .. } => (
            pointer.to_string(),
            format!("{here} matches more than one of the forms that exclude each other"),
            None,
        ),
        ValidationErrorKind::Not { schema } => (pointer.to_string(), not_message(&here, schema), None),
        ValidationErrorKind::Pattern { pattern } => (
            pointer.to_string(),
            format!("{here} does not match the pattern `{pattern}`"),
            None,
        ),
        ValidationErrorKind::MinLength { .. } => (pointer.to_string(), format!("{here} must not be empty"), None),
        ValidationErrorKind::MinItems { limit } => (
            pointer.to_string(),
            format!("{here} needs at least {limit} item(s)"),
            None,
        ),
        ValidationErrorKind::MinProperties { limit } => (
            pointer.to_string(),
            format!("{here} needs at least {limit} entr(ies)"),
            None,
        ),
        ValidationErrorKind::UniqueItems => (pointer.to_string(), format!("{here} has duplicate items"), None),
        ValidationErrorKind::Minimum { limit } => {
            (pointer.to_string(), format!("{here} must be at least {limit}"), None)
        }
        ValidationErrorKind::Maximum { limit } => {
            (pointer.to_string(), format!("{here} must be at most {limit}"), None)
        }
        _ => (pointer.to_string(), format!("{here} is invalid"), None),
    }
}

fn type_name(kind: &jsonschema::error::TypeKind) -> String {
    use jsonschema::error::TypeKind;
    let one = |t: &jsonschema::JsonType| match t.to_string().as_str() {
        "object" => "a mapping".to_string(),
        "array" => "a list".to_string(),
        other => other.to_string(),
    };
    match kind {
        TypeKind::Single(t) => one(t),
        TypeKind::Multiple(ts) => ts.iter().map(|t| one(&t)).collect::<Vec<_>>().join(" or "),
    }
}

/// Messages for the schemas' `not` constraints, which encode "mutually exclusive"
/// and "must not declare" rules.
fn not_message(here: &str, schema: &Value) -> String {
    let required = |v: &Value| -> Vec<String> {
        v.get("required")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(|s| s.as_str().map(|s| format!("`{s}`"))).collect())
            .unwrap_or_default()
    };
    let mut fields = required(schema);
    if let Some(any) = schema.get("anyOf").and_then(Value::as_array) {
        for alt in any {
            fields.extend(required(alt));
        }
    }
    if let Some(e) = schema.get("enum").and_then(Value::as_array) {
        let names: Vec<String> = e.iter().map(|v| v.to_string()).collect();
        return format!("{here} must not be {}", names.join(", "));
    }
    match fields.len() {
        0 => format!("{here} is not allowed here"),
        _ if schema
            .get("required")
            .and_then(Value::as_array)
            .is_some_and(|r| r.len() > 1) =>
        {
            format!("{here} must not declare both {}", fields.join(" and "))
        }
        _ => format!("{here} must not declare {}", fields.join(" or ")),
    }
}

/// Warp's v1alpha1 format uses upper-case roles and other spellings for some enum
/// values; point a user who mixed them in at the Open Factory Spec spelling.
fn warp_hint(value: &str, options: &Value) -> Option<String> {
    let opts = options.as_array()?;
    let renamed = match value {
        "managedSecret" => Some("secret"),
        "workerEnvironment" => Some("environment"),
        _ => None,
    };
    let candidate = renamed.map(str::to_string).unwrap_or_else(|| value.to_lowercase());
    opts.iter()
        .any(|o| o.as_str() == Some(&candidate))
        .then(|| format!("the Open Factory Spec spells this `{candidate}` (`{value}` is Warp's v1alpha1 spelling)"))
}
