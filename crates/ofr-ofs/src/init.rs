//! The starter factory `ofr init` writes, kept here as data.
//!
//! Roles are content: the foreman, triage, implement and review workers and the
//! small blueprint are ordinary files the author edits. ofr gives meaning only
//! to the foreman.

macro_rules! starter {
    ($($path:literal),* $(,)?) => {
        &[$(($path, include_str!(concat!("../starter/", $path)))),*]
    };
}

const FILES: &[(&str, &str)] = starter![
    "factory.yaml",
    "README.md",
    "workers/foreman/worker.md",
    "workers/triage/worker.md",
    "workers/implement/worker.md",
    "workers/review/worker.md",
    "stages/triage.md",
    "stages/implement.md",
    "stages/review.md",
    "runners/linux-standard.yaml",
];

/// The starter factory's files, as (path relative to the factory root, contents).
pub fn starter(name: &str) -> Vec<(&'static str, String)> {
    FILES
        .iter()
        .map(|(path, text)| {
            let value = if path.ends_with(".yaml") {
                // A YAML double-quoted scalar, so any name stays a string.
                serde_json::to_string(name).expect("a string serializes")
            } else {
                name.to_string()
            };
            (*path, text.replace("{{name}}", &value))
        })
        .collect()
}
