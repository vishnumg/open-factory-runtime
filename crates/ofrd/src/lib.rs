//! ofrd: the daemon that owns the ofr runtime.
//!
//! It is the only process that runs factories and the only writer to the
//! store. It serves the `/v1` API on an owner-only Unix socket, like Docker's;
//! the `ofr` CLI and any other tool are its clients.

pub mod api;
pub mod config;

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, anyhow};
use ofr_core::{Adapters, Harness, Runtime, RuntimeConfig};
use ofr_ofs::model::InstanceShape;

pub use config::Config;

/// Build the runtime from a config: SQLite store, env secrets, Docker runner
/// and the claude-code harness.
pub async fn runtime(config: &Config) -> anyhow::Result<Runtime> {
    let data = config.data_dir();
    let store = ofr_store_sqlite::SqliteStore::open(&data.join("ofr.db"), &data.join("blobs"))?;
    let daemon_id = data.to_string_lossy().into_owned();
    let runner = ofr_runner_docker::DockerRunner::connect(&daemon_id)?;
    let claude = ofr_harness_claude_cli::ClaudeCli::find(config.claude_path.as_deref())?;
    tracing::info!(claude = %claude.binary().display(), "claude-code harness ready");
    let harnesses: HashMap<String, Arc<dyn Harness>> = HashMap::from([(
        ofr_harness_claude_cli::HARNESS_TYPE.to_string(),
        Arc::new(claude) as Arc<dyn Harness>,
    )]);
    let defaults = RuntimeConfig::default();
    let rc = RuntimeConfig {
        default_shape: config
            .default_shape
            .as_ref()
            .map(|s| InstanceShape {
                vcpus: s.vcpus,
                memory_gb: s.memory_gb,
            })
            .unwrap_or(defaults.default_shape),
        default_image: config.default_image.clone().unwrap_or(defaults.default_image),
        control_listen: config.control_listen,
        control_host: config.control_host.clone(),
    };
    Runtime::start(
        Adapters {
            store: Arc::new(store),
            secrets: Arc::new(ofr_secrets_env::EnvSecrets::new()),
            runner: Arc::new(runner),
            harnesses,
        },
        rc,
    )
    .await
}

/// Bind the control socket: owner-only, in an owner-only directory. Refuses
/// when another ofrd answers on it.
pub async fn bind_socket(path: &Path) -> anyhow::Result<tokio::net::UnixListener> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("restricting {}", dir.display()))?;
    }
    if path.exists() {
        if tokio::net::UnixStream::connect(path).await.is_ok() {
            return Err(anyhow!("ofrd is already running on {}", path.display()));
        }
        std::fs::remove_file(path).with_context(|| format!("removing the stale socket {}", path.display()))?;
    }
    let listener = tokio::net::UnixListener::bind(path).with_context(|| format!("listening on {}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

/// Serve the API on `listener` until `shutdown` resolves, then stop the runtime.
pub async fn serve(
    rt: Runtime,
    listener: tokio::net::UnixListener,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let app = api::router(rt.clone());
    // Stopping the runtime first cancels its tasks and ends every activity
    // stream, so open `ofr attach` connections do not hold shutdown up.
    let stopping = rt.clone();
    let signal = async move {
        shutdown.await;
        stopping.shutdown().await;
    };
    axum::serve(listener, app).with_graceful_shutdown(signal).await?;
    Ok(())
}
