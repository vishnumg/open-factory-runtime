//! The conformance corpus: factories under `tests/corpus/valid` must have no
//! errors, and factories under `tests/corpus/invalid` must produce exactly the
//! diagnostics in their `expected.txt`. Valid factories also pin their resolved
//! run specs in `resolved.json`.
//!
//! Run with `UPDATE_EXPECT=1` to rewrite the expected files, then review the diff.

use std::fs;
use std::path::{Path, PathBuf};

fn cases(kind: &str) -> Vec<PathBuf> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/corpus").join(kind);
    let mut v: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("{}: {e}", dir.display()))
        .map(|e| e.unwrap().path())
        .filter(|p| p.is_dir())
        .collect();
    v.sort();
    v
}

/// Compares `actual` with the file, or writes it when UPDATE_EXPECT is set.
fn expect(path: &Path, actual: &str, failures: &mut Vec<String>) {
    if std::env::var_os("UPDATE_EXPECT").is_some() {
        fs::write(path, actual).unwrap();
        return;
    }
    let want = fs::read_to_string(path).unwrap_or_default();
    if want != actual {
        failures.push(format!("{}\n--- expected\n{want}--- actual\n{actual}", path.display()));
    }
}

fn diagnostics_text(case: &Path) -> (String, Option<ofr_ofs::Report>) {
    match ofr_ofs::load(case) {
        Err(e) => (
            format!("could not validate: {e}\n").replace(&case.display().to_string(), "<case>"),
            None,
        ),
        Ok(r) => {
            let mut s = String::new();
            for d in &r.diagnostics {
                s.push_str(&d.to_string());
                s.push('\n');
            }
            (s, Some(r))
        }
    }
}

#[test]
fn valid_factories() {
    let mut failures = Vec::new();
    for case in cases("valid") {
        let (text, report) = diagnostics_text(&case);
        let report = report.unwrap_or_else(|| panic!("{}: {text}", case.display()));
        let Some(factory) = report.factory else {
            failures.push(format!("{} has errors:\n{text}", case.display()));
            continue;
        };
        expect(&case.join("expected.txt"), &text, &mut failures);
        let resolved = serde_json::to_string_pretty(&factory.resolve()).unwrap() + "\n";
        expect(&case.join("resolved.json"), &resolved, &mut failures);
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

#[test]
fn invalid_factories() {
    let mut failures = Vec::new();
    for case in cases("invalid") {
        let (text, report) = diagnostics_text(&case);
        if report.as_ref().is_some_and(|r| r.errors() == 0) {
            failures.push(format!("{} has no errors", case.display()));
        }
        expect(&case.join("expected.txt"), &text, &mut failures);
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}

fn copy(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for e in fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let dest = to.join(e.file_name());
        match e.file_type().unwrap().is_dir() {
            true => copy(&e.path(), &dest),
            false => drop(fs::copy(e.path(), dest).unwrap()),
        }
    }
}

/// A factory without 0.2.0's new parts means the same in both versions: the
/// same diagnostics, in the same words, and the same run specs.
#[test]
fn both_versions_read_the_same_factory_alike() {
    let mut compared = 0;
    for case in cases("valid").into_iter().chain(cases("invalid")) {
        let Ok(manifest) = fs::read_to_string(case.join("factory.yaml")) else {
            continue;
        };
        if !manifest.contains("schemaVersion: \"0.1\"") {
            continue;
        }
        let name = case.file_name().unwrap().to_string_lossy().into_owned();
        let dir = std::env::temp_dir().join(format!("ofr-versions-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        copy(&case, &dir);
        let newer = manifest.replace("schemaVersion: \"0.1\"", "schemaVersion: \"0.2.0\"");
        fs::write(dir.join("factory.yaml"), newer).unwrap();
        let read = |dir: &Path| {
            let (text, report) = diagnostics_text(dir);
            // The help names a place in the version's own schema.
            let said: Vec<String> = text
                .lines()
                .filter(|l| !l.contains("help: see "))
                .map(String::from)
                .collect();
            let resolved = report.and_then(|r| r.factory).map(|f| {
                let mut v = serde_json::to_value(f.resolve()).unwrap();
                v["schemaVersion"].take();
                v
            });
            (said, resolved)
        };
        assert_eq!(read(&case), read(&dir), "{name}");
        fs::remove_dir_all(&dir).unwrap();
        compared += 1;
    }
    assert!(compared > 20, "only {compared} cases");
}

#[test]
fn starter_factory_is_valid() {
    let dir = std::env::temp_dir().join(format!("ofr-starter-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    for (path, text) in ofr_ofs::starter("my-factory") {
        let p = dir.join(path);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, text).unwrap();
    }
    let report = ofr_ofs::load(&dir).unwrap();
    let text: Vec<String> = report.diagnostics.iter().map(|d| d.to_string()).collect();
    assert!(report.diagnostics.is_empty(), "{}", text.join("\n"));
    let f = report.factory.unwrap();
    assert_eq!(f.manifest().name, "my-factory");
    assert_eq!(f.foreman().unwrap().name, "foreman");
    let resolved = f.resolve();
    assert_eq!(
        resolved.stages.keys().collect::<Vec<_>>(),
        ["triage", "implement", "review", "handoff"]
    );
    fs::remove_dir_all(&dir).unwrap();
}
