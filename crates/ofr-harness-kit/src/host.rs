//! Agents installed on ofrd's machine, mounted read-only into sandboxes.
//!
//! An agent is either one Linux executable, or a Node.js program: a script in
//! an npm package. The second needs its package and Node.js itself, which come
//! from the same machine, so sandbox images need neither.

use std::io::Read;
use std::path::{Path, PathBuf};

use anyhow::{Context, anyhow, bail};
use ofr_core::Mount;

/// Where host programs appear in the sandbox.
pub const BIN_DIR: &str = "/opt/ofr/bin";

/// What a program file is, by how it starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Elf,
    NodeScript,
    OtherScript,
    Unknown,
}

/// A program on ofrd's machine, and how to run it in a sandbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Program {
    /// The file on the host, with links resolved.
    pub path: PathBuf,
    /// The start of its command line in a sandbox.
    pub argv: Vec<String>,
    pub mounts: Vec<Mount>,
}

fn mount(host: impl Into<PathBuf>, container: String) -> Mount {
    Mount {
        host: host.into(),
        container,
        read_only: true,
    }
}

/// The first `name` on PATH.
pub fn which(name: &str) -> Option<PathBuf> {
    std::env::var_os("PATH")
        .into_iter()
        .flat_map(|p| std::env::split_paths(&p).collect::<Vec<_>>())
        .map(|d| d.join(name))
        .find(|p| p.is_file())
}

pub fn kind(path: &Path) -> anyhow::Result<Kind> {
    let mut head = Vec::new();
    std::fs::File::open(path)
        .and_then(|f| f.take(256).read_to_end(&mut head))
        .with_context(|| format!("reading {}", path.display()))?;
    if head.starts_with(b"\x7fELF") {
        return Ok(Kind::Elf);
    }
    if !head.starts_with(b"#!") {
        return Ok(Kind::Unknown);
    }
    let first = String::from_utf8_lossy(head.split(|c| *c == b'\n').next().unwrap_or_default()).into_owned();
    let node = first[2..]
        .split_whitespace()
        .any(|w| Path::new(w).file_name().is_some_and(|n| n == "node"));
    Ok(if node { Kind::NodeScript } else { Kind::OtherScript })
}

/// The file `path` names, or `name` on PATH, with links resolved. `key` is the
/// ofrd.toml setting that names it.
pub fn locate(name: &str, path: Option<&Path>, key: &str) -> anyhow::Result<PathBuf> {
    let found = match path {
        Some(p) => p.to_path_buf(),
        None => which(name).ok_or_else(|| anyhow!("no `{name}` on PATH; install it, or set {key} in ofrd.toml"))?,
    };
    std::fs::canonicalize(&found).with_context(|| format!("resolving {}", found.display()))
}

/// One executable, mounted by itself.
pub fn executable(name: &str, path: &Path) -> Program {
    let container = format!("{BIN_DIR}/{name}");
    Program {
        path: path.to_path_buf(),
        argv: vec![container.clone()],
        mounts: vec![mount(path, container)],
    }
}

/// A Node.js program: the tree that holds its script and dependencies, and
/// the host's Node.js.
pub fn node_program(name: &str, script: &Path, node: Option<&Path>) -> anyhow::Result<Program> {
    let node =
        locate("node", node, "node_path").with_context(|| format!("{} is a Node.js program", script.display()))?;
    if kind(&node)? != Kind::Elf {
        bail!(
            "{} is not a Linux executable; set node_path in ofrd.toml to Node.js itself",
            node.display()
        );
    }
    let tree = package_tree(script)
        .ok_or_else(|| anyhow!("{} is not in an npm package, so ofr cannot mount it", script.display()))?;
    // Node.js finds packages by walking up to directories named node_modules.
    let container = match tree.file_name() {
        Some(n) if n == "node_modules" => format!("/opt/ofr/{name}/node_modules"),
        _ => format!("/opt/ofr/{name}"),
    };
    let inside = script.strip_prefix(&tree).expect("the tree holds the script");
    let node_in = format!("{BIN_DIR}/node");
    Ok(Program {
        path: script.to_path_buf(),
        argv: vec![node_in.clone(), format!("{container}/{}", inside.display())],
        mounts: vec![mount(&tree, container), mount(node, node_in)],
    })
}

/// The outermost `node_modules` above `script`, or the package it is in.
fn package_tree(script: &Path) -> Option<PathBuf> {
    script
        .ancestors()
        .filter(|a| a.file_name().is_some_and(|n| n == "node_modules"))
        .last()
        .or_else(|| script.ancestors().skip(1).find(|a| a.join("package.json").is_file()))
        .map(Path::to_path_buf)
}

/// Find an agent that ships as either one executable or an npm package.
pub fn agent(name: &str, path: Option<&Path>, key: &str, node: Option<&Path>) -> anyhow::Result<Program> {
    let path = locate(name, path, key)?;
    match kind(&path)? {
        Kind::Elf => Ok(executable(name, &path)),
        Kind::NodeScript => node_program(name, &path, node),
        // npm's bin files may lack a shebang ofr knows, but always end in .js.
        Kind::Unknown if path.extension().is_some_and(|e| e == "js" || e == "mjs" || e == "cjs") => {
            node_program(name, &path, node)
        }
        Kind::OtherScript | Kind::Unknown => bail!(
            "{} is neither a Linux executable nor a Node.js program; ofr mounts {name} into Linux sandboxes, \
             so set {key} in ofrd.toml to the program itself",
            path.display()
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write(path: &Path, text: &str) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    #[test]
    fn an_npm_agent_is_mounted_with_its_packages_and_node() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let script = root.join("lib/node_modules/@x/agent/bundle/agent.js");
        write(&script, "#!/usr/bin/env -S node --no-warnings\n");
        write(&root.join("node"), "\x7fELF....");
        std::fs::create_dir_all(root.join("bin")).unwrap();
        let link = root.join("bin/agent");
        std::os::unix::fs::symlink(&script, &link).unwrap();

        let p = agent("agent", Some(&link), "agent_path", Some(&root.join("node"))).unwrap();
        assert_eq!(p.path, script);
        assert_eq!(
            p.argv,
            [
                "/opt/ofr/bin/node",
                "/opt/ofr/agent/node_modules/@x/agent/bundle/agent.js"
            ]
        );
        assert_eq!(p.mounts[0].host, root.join("lib/node_modules"));
        assert!(p.mounts.iter().all(|m| m.read_only));
    }

    #[test]
    fn an_executable_is_mounted_alone_and_other_scripts_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("agent");
        write(&bin, "\x7fELF....");
        let p = agent("agent", Some(&bin), "agent_path", None).unwrap();
        assert_eq!(p.argv, ["/opt/ofr/bin/agent"]);
        assert_eq!(p.mounts.len(), 1);
        write(&bin, "#!/bin/sh\nexec agent\n");
        let e = agent("agent", Some(&bin), "agent_path", None).unwrap_err().to_string();
        assert!(e.contains("agent_path"), "{e}");
    }
}
