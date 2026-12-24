//! A session's files in the sandbox.

use anyhow::ensure;
use ofr_core::{ExecOptions, HarnessSession, Sandbox};

use crate::OFR_DIR;

/// Run a command as the agent and return its output; a failure is an error.
async fn run(s: &HarnessSession, argv: &[&str], what: &str) -> anyhow::Result<String> {
    let options = ExecOptions {
        user: Some(s.user.name.clone()),
        ..ExecOptions::default()
    };
    let argv: Vec<String> = argv.iter().map(|a| a.to_string()).collect();
    let out = s.sandbox.exec(&argv, &options).await?;
    ensure!(out.exit_code == 0, "{what}: {}", out.output.trim());
    Ok(out.output)
}

/// Make a directory as the agent, so what is above it stays the agent's own.
pub async fn make_dir(s: &HarnessSession, path: &str) -> anyhow::Result<()> {
    run(s, &["mkdir", "-p", path], &format!("could not create {path}")).await?;
    Ok(())
}

/// Write a file only the agent reads, such as one that holds credentials.
pub async fn write_private(s: &HarnessSession, path: &str, contents: &[u8]) -> anyhow::Result<()> {
    s.sandbox.write_file(path, contents, 0o600, Some(&s.user.name)).await
}

/// Write the worker's prompt where the agent reads it.
pub async fn write_prompt(s: &HarnessSession, path: &str) -> anyhow::Result<()> {
    s.sandbox
        .write_file(path, s.spec.prompt.as_bytes(), 0o644, Some(&s.user.name))
        .await
}

/// Install the run's skills, worker skills winning on a name collision (§4), as
/// the agent user's own under `dir` of its home, so a checked-out repository is
/// left untouched.
pub async fn install_skills(s: &HarnessSession, dir: &str) -> anyhow::Result<()> {
    if s.spec.skills.is_empty() {
        return Ok(());
    }
    let dir = format!("{}/{dir}", s.user.home);
    make_dir(s, &dir).await?;
    for skill in &s.spec.skills {
        s.sandbox
            .copy_dir(
                &s.factory_root.join(&skill.path),
                &format!("{dir}/{}", skill.name),
                Some(&s.user.name),
            )
            .await?;
    }
    Ok(())
}

/// Where the id an agent gave its session is kept, for a resumed run.
fn session_file() -> String {
    format!("{OFR_DIR}/session")
}

/// Keep the id the agent gave this session in the sandbox, beside the agent's
/// own state, so the session can continue after ofrd restarted.
pub async fn remember_session(sandbox: &dyn Sandbox, user: &str, id: &str) -> anyhow::Result<()> {
    sandbox
        .write_file(&session_file(), id.as_bytes(), 0o600, Some(user))
        .await
}

/// The id kept by [`remember_session`].
pub async fn remembered_session(s: &HarnessSession) -> anyhow::Result<String> {
    let id = run(
        s,
        &["cat", &session_file()],
        "the run's earlier session cannot be continued",
    )
    .await?;
    Ok(id.trim().to_string())
}
