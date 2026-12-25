//! Tries (ofr's extension): one task with a factory that is not added, such
//! as a draft somebody is still writing.
//!
//! A try works from its own copy of the folder and is a sealed task (see
//! `sealed`), so nothing it does reaches a code forge. Nobody vouched for the
//! factory, so its runs get only the secrets named for this try, beside the
//! harness's own login. Its triggers never start. It carries the factory's
//! own name, but it is no task of an added factory with that name: task
//! lists, past tasks, scores and the month's limit leave it out.

use std::collections::BTreeSet;
use std::sync::Arc;

use jiff::Timestamp;
use ofr_types::{FactorySettings, FactoryView, TaskView, TryFactory};

use crate::runtime::{LoadedFactory, Runtime, RuntimeError, Start, launch_repos, view_of};
use crate::sealed::Seal;

impl Runtime {
    /// Do one task with the factory in a folder, without adding it.
    pub async fn try_factory(&self, request: TryFactory) -> Result<TaskView, RuntimeError> {
        if request.prompt.trim().is_empty() {
            return Err(RuntimeError::Invalid("the prompt is empty".into()));
        }
        crate::limits::check(request.limit_usd)?;
        let path = &request.path;
        let root = std::path::absolute(path).map_err(|e| RuntimeError::Invalid(format!("{path}: {e}")))?;
        self.check(&root, &root, true).await?;
        let commit = crate::journal::commit_of(&root).await.map(|(commit, _)| commit);

        // Held until the task is there to keep the copy.
        let _copies = self.inner.copies.lock().unwrap();
        let copy = self.inner.copies_dir().join(uuid::Uuid::new_v4().simple().to_string());
        let started = self.start_try(&request, &root, &copy, commit);
        if started.is_err() {
            let _ = std::fs::remove_dir_all(&copy);
        }
        started
    }

    fn start_try(
        &self,
        request: &TryFactory,
        root: &std::path::Path,
        copy: &std::path::Path,
        commit: Option<String>,
    ) -> Result<TaskView, RuntimeError> {
        crate::journal::copy_factory(root, copy)
            .map_err(|e| anyhow::anyhow!("copying the factory to {}: {e}", copy.display()))?;
        let factory = ofr_ofs::load(copy).ok().filter(|r| r.errors() == 0);
        let factory = factory.and_then(|r| r.factory).ok_or_else(|| {
            RuntimeError::Invalid(format!(
                "the factory at {} changed just now; try it again",
                root.display()
            ))
        })?;
        let chosen: BTreeSet<String> = request.secrets.iter().cloned().collect();
        let sealed = Seal::for_try(&factory, &self.inner.adapters, &chosen).map_err(RuntimeError::Invalid)?;
        let launch_repos = launch_repos(&factory, request.repo.as_slice())?;
        let view = FactoryView {
            commit,
            ..view_of(&factory, root.to_string_lossy().into_owned(), Timestamp::now())
        };
        // Its own limit, never that of an added factory with its name.
        let limit = request.limit_usd.or(FactorySettings::default().task_limit_usd);
        self.start_task(
            &Arc::new(LoadedFactory::new(view, factory)),
            Start {
                target: Default::default(),
                prompt: request.prompt.clone(),
                launch_repos,
                root_spec: None,
                trigger: None,
                payload: None,
                trial: None,
                sealed: Some(sealed),
                labels: Default::default(),
                limit_usd: limit,
                submission: None,
            },
        )
    }
}
