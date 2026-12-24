//! The optional parts of spec 0.2.0 that ofr does not do: hooks (§4) and
//! shared components (§4.1). The spec wants a runtime to refuse them, not to
//! leave them out, so a factory that uses one has an error that says so.

use std::path::Path;

use serde_json::Value;

use crate::SpecVersion;
use crate::diagnostic::Diagnostic;
use crate::schema::Kind;
use crate::yaml::{Doc, escape};

const HOOKS: &str = "ofr does not run hooks yet, and the spec does not let it ignore them: remove `hooks`";
const SHARED: &str = "ofr does not read shared components yet: copy what this factory needs into its own files";

/// Whether a folder or file is an override of an imported component, which
/// [`folders`] reports.
pub(crate) fn folder(version: SpecVersion, name: &str) -> bool {
    version == SpecVersion::V0_2_0 && name.starts_with('@')
}

/// Errors for the folders of shared components in a factory.
pub(crate) fn folders(root: &Path) -> Vec<Diagnostic> {
    let names = |dir: &str| -> Vec<String> {
        let entries = std::fs::read_dir(root.join(dir)).into_iter().flatten().flatten();
        entries.map(|e| e.file_name().to_string_lossy().into_owned()).collect()
    };
    let mut found: Vec<String> = ["imports", "routers"]
        .into_iter()
        .filter(|d| !names(d).is_empty())
        .map(String::from)
        .collect();
    for dir in ["workers", "runners", "scorers", "automations"] {
        let own = names(dir).into_iter().filter(|n| n.starts_with('@'));
        found.extend(own.map(|n| format!("{dir}/{n}")));
    }
    found.sort();
    found
        .into_iter()
        .map(|f| Diagnostic::error(f, "§4.1", SHARED))
        .collect()
}

/// Errors for the fields of one file that need hooks or shared components.
pub(crate) fn check(kind: Kind, file: &str, doc: &Doc, line_offset: usize) -> Vec<Diagnostic> {
    let mut found: Vec<(String, &str, &str)> = vec![];
    let v = &doc.value;
    if matches!(kind, Kind::Factory | Kind::Worker) {
        for at in ["/hooks", "/workerDefaults/hooks"] {
            if v.pointer(at).and_then(Value::as_array).is_some_and(|l| !l.is_empty()) {
                found.push((at.into(), "§4", HOOKS));
            }
        }
    }
    routed(v, "", &mut found);
    if v.get("extends").is_some() {
        found.push(("/extends".into(), "§4.1", SHARED));
    }
    if let Some(blueprint) = v.get("blueprint") {
        extended(blueprint, "/blueprint", &mut found);
    }
    let one = |(at, rule, why): (String, &str, &str)| {
        let mut pos = doc.pos(&at);
        pos.line += line_offset;
        Diagnostic::error(file, rule, why).at(pos)
    };
    found.into_iter().map(one).collect()
}

/// Models a shared router picks (`router:<alias>/<name>`), at any depth.
fn routed(v: &Value, at: &str, found: &mut Vec<(String, &str, &str)>) {
    match v {
        Value::Object(fields) => {
            for (key, v) in fields.iter().filter(|(k, _)| !k.starts_with("x-")) {
                let at = format!("{at}/{}", escape(key));
                if key == "model" && v.as_str().is_some_and(|m| m.starts_with("router:")) {
                    found.push((at, "§4.1", SHARED));
                } else {
                    routed(v, &at, found);
                }
            }
        }
        Value::Array(items) => {
            for (i, v) in items.iter().enumerate() {
                routed(v, &format!("{at}/{i}"), found);
            }
        }
        _ => {}
    }
}

/// A scope of the blueprint, and those in it, that extend a shared one.
fn extended(scope: &Value, at: &str, found: &mut Vec<(String, &str, &str)>) {
    if scope.get("extends").is_some() {
        found.push((format!("{at}/extends"), "§4.1", SHARED));
    }
    for (name, stage) in scope.get("stages").and_then(Value::as_object).into_iter().flatten() {
        extended(stage, &format!("{at}/stages/{}", escape(name)), found);
    }
}
