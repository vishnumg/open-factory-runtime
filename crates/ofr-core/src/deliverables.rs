//! Deliverables: the files and links a run hands over for the person.
//!
//! The spec names none, so this is ofr's choice. Every run but a judge's gets
//! a `deliver` tool. A file is copied out of the sandbox at once, as the
//! agent's user, so it is there after the sandbox is gone. Judges get what
//! the work they judge delivered.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use futures::StreamExt;
use jiff::Timestamp;
use ofr_types::{ActivityKind, DeliverableId, DeliverableView, DeliveredFile, TaskId};
use serde_json::{Map, Value};
use tokio::io::AsyncWriteExt;

use crate::adapters::{ExecOptions, ProcessOutput, Sandbox};
use crate::control::RunControl;
use crate::runtime::{Inner, Runtime, RuntimeError, emit, redact};

/// The largest file ofr keeps.
const MAX_FILE: u64 = 100 * 1024 * 1024;
/// The most one task hands over, so that a loop does not fill the disk.
const MAX_COUNT: usize = 100;
const MAX_TITLE: usize = 200;
const MAX_URL: usize = 2000;

/// Where a run's agent works, to read its files as the agent would.
#[derive(Clone)]
pub(crate) struct Place {
    pub sandbox: Arc<dyn Sandbox>,
    pub user: String,
    pub workdir: String,
}

fn path(inner: &Inner, task: TaskId, id: DeliverableId) -> PathBuf {
    let dir = inner.adapters.store.blob_dir().join("deliverables");
    dir.join(task.to_string()).join(id.to_string())
}

/// The `deliver` tool. Returns what the agent reads.
pub(crate) async fn deliver(
    inner: &Arc<Inner>,
    control: &RunControl,
    args: &Map<String, Value>,
) -> Result<String, String> {
    let text = |k: &str| {
        let v = args.get(k).and_then(Value::as_str).map(str::trim);
        v.filter(|v| !v.is_empty()).map(String::from)
    };
    let title = text("title").ok_or("deliver needs `title`: what it is, in a few words")?;
    if title.chars().count() > MAX_TITLE {
        return Err(format!("the title is longer than {MAX_TITLE} characters"));
    }
    let ctx = inner.task_ctx(control.task).ok_or("the task has ended")?;
    let task = inner.adapters.store.task(control.task).ok().flatten();
    let task = task.ok_or("the task cannot be read")?;
    if task.deliverables.len() >= MAX_COUNT {
        return Err(format!("this task has delivered {MAX_COUNT} things, which is the most"));
    }
    let id = DeliverableId::new();
    let stored = path(inner, control.task, id);
    let (file, url) = match (text("path"), text("url")) {
        (Some(from), None) => {
            let name = file_name(&from).ok_or_else(|| format!("`{from}` does not name a file"))?;
            let size_bytes = match copy_out(&control.place, &from, &stored).await {
                Ok(Ok(size)) => size,
                Ok(Err(why)) => return Err(why),
                Err(e) => {
                    tracing::warn!(task = %control.task, error = %format!("{e:#}"), "could not keep a deliverable");
                    return Err(format!("could not copy `{from}`: {e:#}"));
                }
            };
            let media_type = media_type(&name).to_string();
            let file = DeliveredFile {
                name,
                media_type,
                size_bytes,
            };
            (Some(file), None)
        }
        (None, Some(url)) => {
            let web = url.starts_with("https://") || url.starts_with("http://");
            if !web || url.len() > MAX_URL || url.contains(char::is_whitespace) {
                return Err(format!(
                    "`url` has to be one http(s) link of at most {MAX_URL} characters"
                ));
            }
            (None, Some(url))
        }
        _ => return Err("deliver needs either `path`, a file in your sandbox, or `url`".into()),
    };
    let deliverable = Box::new(DeliverableView {
        id,
        run: control.run,
        title,
        file,
        url,
        delivered_at: Timestamp::now(),
    });
    let kind = redact(
        ActivityKind::Delivered { deliverable },
        &ctx.secret_values.read().unwrap(),
    );
    let ActivityKind::Delivered { deliverable } = &kind else {
        unreachable!("redacting keeps the kind")
    };
    if let Err(e) = inner.adapters.store.put_deliverable(control.task, deliverable) {
        let _ = std::fs::remove_file(&stored);
        return Err(format!("could not keep it: {e:#}"));
    }
    let said = format!(
        "Delivered: {}. The person sees it with the task, also after your sandbox is gone.",
        deliverable.title
    );
    emit(inner, &ctx, Some(control.run), kind);
    Ok(said)
}

/// Copy a file out of a sandbox. The inner error is one the agent can act on.
pub(crate) async fn copy_out(place: &Place, from: &str, to: &std::path::Path) -> anyhow::Result<Result<u64, String>> {
    const READ: &str = r#"if [ ! -e "$1" ]; then echo "there is no such file" >&2; exit 3; fi
if [ ! -f "$1" ]; then echo "it is not a file; to deliver a folder, make an archive of it" >&2; exit 3; fi
exec head -c "$2" -- "$1""#;
    let limit = (MAX_FILE + 1).to_string();
    let argv = ["sh", "-c", READ, "sh", from, &limit].map(String::from);
    let options = ExecOptions {
        user: Some(place.user.clone()),
        workdir: Some(place.workdir.clone()),
        env: vec![],
    };
    let mut process = place.sandbox.spawn(&argv, &options).await?;
    let dir = to.parent().context("a deliverable has a directory")?;
    tokio::fs::create_dir_all(dir).await?;
    let part = to.with_extension("part");
    let copied = async {
        let mut file = tokio::fs::File::create(&part).await?;
        let (mut size, mut said) = (0, vec![]);
        while let Some(chunk) = process.output.next().await {
            match chunk {
                ProcessOutput::Stdout(b) => {
                    size += b.len() as u64;
                    file.write_all(&b).await?;
                }
                ProcessOutput::Stderr(b) if said.len() < 1000 => said.extend_from_slice(&b),
                ProcessOutput::Stderr(_) => {}
            }
        }
        file.sync_all().await?;
        let code = process.exit.await;
        if code != Some(0) {
            let said = String::from_utf8_lossy(&said).trim().to_string();
            return Ok(Err(format!("could not read `{from}`: {said}")));
        }
        if size > MAX_FILE {
            return Ok(Err(format!(
                "`{from}` is larger than {} MB, the most ofr keeps",
                MAX_FILE / 1024 / 1024
            )));
        }
        tokio::fs::rename(&part, to).await?;
        anyhow::Ok(Ok(size))
    }
    .await;
    if !matches!(copied, Ok(Ok(_))) {
        let _ = tokio::fs::remove_file(&part).await;
    }
    copied
}

/// The last part of a path, as a name that is safe to save under anywhere.
fn file_name(path: &str) -> Option<String> {
    let name: String = path
        .trim_end_matches('/')
        .rsplit('/')
        .next()?
        .chars()
        .map(|c| {
            if c.is_control() || r#"\:*?"<>|"#.contains(c) {
                '-'
            } else {
                c
            }
        })
        .collect();
    // Room for a number in front, in a judge's sandbox.
    let too_long = name.len() > 200;
    (!name.is_empty() && name != "." && name != ".." && !too_long).then_some(name)
}

fn media_type(name: &str) -> &'static str {
    let extension = name.rsplit_once('.').map(|(_, e)| e.to_ascii_lowercase());
    match extension.as_deref().unwrap_or_default() {
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "html" | "htm" => "text/html; charset=utf-8",
        "md" => "text/markdown; charset=utf-8",
        "txt" | "log" | "diff" | "patch" => "text/plain; charset=utf-8",
        "csv" => "text/csv; charset=utf-8",
        "json" => "application/json",
        "zip" => "application/zip",
        "gz" | "tgz" => "application/gzip",
        "epub" => "application/epub+zip",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        _ => "application/octet-stream",
    }
}

/// A file for a judge's sandbox.
pub(crate) enum Evidence {
    Text(String),
    /// One on this machine, read when it is written there.
    Kept(PathBuf),
}

impl Evidence {
    pub fn read(&self) -> anyhow::Result<std::borrow::Cow<'_, [u8]>> {
        match self {
            Self::Text(t) => Ok(t.as_bytes().into()),
            Self::Kept(p) => {
                let bytes = std::fs::read(p).with_context(|| format!("reading {}", p.display()))?;
                Ok(bytes.into())
            }
        }
    }
}

/// What a judge gets of `delivered`: the last thing delivered under each
/// title, since later ones replace it, and a list that names them all.
pub(crate) fn evidence(inner: &Inner, task: TaskId, delivered: &[&DeliverableView]) -> Vec<(String, Evidence)> {
    let last: Vec<_> = delivered
        .iter()
        .enumerate()
        .filter(|(i, d)| !delivered[i + 1..].iter().any(|later| later.title == d.title))
        .map(|(_, d)| d)
        .collect();
    if last.is_empty() {
        return vec![];
    }
    let mut list = String::from("# What was delivered\n\n");
    let mut files = vec![];
    for (i, d) in last.into_iter().enumerate() {
        match (&d.file, &d.url) {
            (Some(f), _) => {
                let name = format!("{}-{}", i + 1, f.name);
                list.push_str(&format!("- {}: the file `{name}`\n", d.title));
                files.push((name, Evidence::Kept(path(inner, task, d.id))));
            }
            (_, url) => list.push_str(&format!("- {}: {}\n", d.title, url.as_deref().unwrap_or_default())),
        }
    }
    files.push(("list.md".into(), Evidence::Text(list)));
    files
}

impl Runtime {
    /// A deliverable's file: its view and where it is.
    pub fn deliverable(&self, task: &str, id: &str) -> Result<(DeliverableView, PathBuf), RuntimeError> {
        let task = self.task(task)?;
        let found = task.deliverables.into_iter().find(|d| d.id.to_string() == id);
        let d = found
            .ok_or_else(|| RuntimeError::NotFound(format!("task {} has no deliverable `{id}`", task.id.short())))?;
        if let Some(url) = &d.url {
            return Err(RuntimeError::Invalid(format!("it is a link, not a file: {url}")));
        }
        let path = path(&self.inner, task.id, d.id);
        Ok((d, path))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_names_are_safe_to_save_under() {
        for (path, name) in [
            ("book.pdf", Some("book.pdf")),
            ("/workspace/out/The book.pdf", Some("The book.pdf")),
            ("a/b/", Some("b")),
            ("a\n\"b\".txt", Some("a--b-.txt")),
            ("..", None),
            ("/", None),
        ] {
            assert_eq!(file_name(path).as_deref(), name, "{path}");
        }
        assert!(file_name(&"a".repeat(300)).is_none());
    }
}
