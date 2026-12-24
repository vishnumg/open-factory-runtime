//! The `ofr` binary end to end: commands and exit codes.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn ofr(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ofr"))
        .args(args)
        .output()
        .expect("ofr runs")
}

fn corpus(case: &str) -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../ofr-ofs/tests/corpus")
        .join(case)
        .display()
        .to_string()
}

fn tmp(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ofr-cli-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

#[test]
fn init_validate_config() {
    let dir = tmp("init");
    let d = dir.to_str().unwrap();
    let o = ofr(&["init", d, "--name", "demo"]);
    assert_eq!(o.status.code(), Some(0), "{}", String::from_utf8_lossy(&o.stderr));

    let o = ofr(&["validate", d]);
    assert_eq!(o.status.code(), Some(0));
    assert!(stdout(&o).contains("factory `demo` is valid"), "{}", stdout(&o));

    let o = ofr(&["config", d, "implement"]);
    assert_eq!(o.status.code(), Some(0));
    let text = stdout(&o);
    assert!(text.contains("model: claude-sonnet-5-5"), "{text}");
    assert!(text.contains("# factory.yaml:"), "{text}");

    let o = ofr(&["--json", "config", d]);
    let v: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(v["stages"]["review"]["stage"]["execution"], "child-run");

    // init never overwrites.
    let o = ofr(&["init", d]);
    assert_eq!(o.status.code(), Some(2));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn exit_codes() {
    assert_eq!(ofr(&["validate", &corpus("valid/spec-docs")]).status.code(), Some(0));
    assert_eq!(
        ofr(&["validate", &corpus("invalid/foreman-count")]).status.code(),
        Some(1)
    );
    assert_eq!(
        ofr(&["config", &corpus("invalid/foreman-count")]).status.code(),
        Some(1)
    );
    assert_eq!(
        ofr(&["validate", &corpus("invalid/no-manifest")]).status.code(),
        Some(2)
    );
    assert_eq!(ofr(&["validate", "/definitely/not/here"]).status.code(), Some(2));
    assert_eq!(
        ofr(&["config", &corpus("valid/minimal"), "ghost"]).status.code(),
        Some(2)
    );
    assert_eq!(ofr(&["validate", "--bogus"]).status.code(), Some(2));
}

#[test]
fn warp_format_is_named() {
    let o = ofr(&["validate", &corpus("invalid/warp-v1alpha1")]);
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("Warp Factories v1alpha1"));

    let o = ofr(&["--json", "validate", &corpus("invalid/warp-v1alpha1")]);
    let v: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(v["valid"], false);
}

#[test]
fn json_diagnostics() {
    let o = ofr(&["--json", "validate", &corpus("invalid/foreman-count")]);
    let v: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(v["errors"], 1);
    assert_eq!(v["diagnostics"][0]["rule"], "§5.2");
    assert_eq!(v["diagnostics"][0]["file"], "workers/second/worker.md");
    assert_eq!(v["diagnostics"][0]["line"], 2);
}

/// A closed stdout (`ofr ... | head`) ends ofr quietly with exit 0, rather
/// than with a "failed printing to stdout" panic.
#[cfg(unix)]
#[test]
fn closed_stdout_does_not_panic() {
    let (reader, writer) = std::io::pipe().expect("pipe");
    drop(reader);
    let o = Command::new(env!("CARGO_BIN_EXE_ofr"))
        .args(["config", &corpus("valid/spec-docs")])
        .stdout(writer)
        .stderr(std::process::Stdio::piped())
        .output()
        .expect("ofr runs");
    let stderr = String::from_utf8_lossy(&o.stderr);
    assert!(!stderr.contains("panicked"), "{stderr}");
    assert!(!stderr.contains("Broken pipe"), "{stderr}");
    assert_eq!(o.status.code(), Some(0), "{:?}: {stderr}", o.status);
}

/// An ofrd that hangs up at once is "could not be reached": exit 2 with an
/// error, never a silent death by SIGPIPE.
#[cfg(unix)]
#[test]
fn ofrd_hanging_up_is_exit_2() {
    use std::os::unix::net::UnixListener;
    let dir = tmp("hangup");
    std::fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("ofrd.sock");
    let listener = UnixListener::bind(&sock).unwrap();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            drop(conn);
        }
    });
    let o = Command::new(env!("CARGO_BIN_EXE_ofr"))
        .args(["ps", "--all"])
        .env("OFR_HOST", format!("unix://{}", sock.display()))
        .env_remove("OFR_TOKEN")
        .output()
        .expect("ofr runs");
    let stderr = String::from_utf8_lossy(&o.stderr);
    assert_eq!(o.status.code(), Some(2), "{:?}: {stderr}", o.status);
    assert!(stderr.contains("error:"), "{stderr}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_label_needs_a_name_and_a_value() {
    for bad in ["project", "=web"] {
        let o = ofr(&["run", "do it", "--label", bad]);
        assert_eq!(o.status.code(), Some(2));
        let stderr = String::from_utf8_lossy(&o.stderr);
        assert!(stderr.contains("write NAME=VALUE"), "{stderr}");
    }
}
