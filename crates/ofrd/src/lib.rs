//! ofrd: the daemon that owns the ofr runtime.
//!
//! It is the only process that runs factories and the only writer to the
//! store. It serves the `/v1` API on an owner-only Unix socket, like Docker's;
//! the `ofr` CLI and any other tool are its clients. When `api_listen` is set,
//! the same API is also served on TCP, with a bearer token and optional TLS,
//! like dockerd's `-H tcp://`. When `ingress_listen` is set, a separate TCP
//! listener takes webhook deliveries (§5.6).

pub mod api;
pub mod config;
pub mod harnesses;
pub mod ingress;
pub mod secrets;
pub mod telemetry;

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, anyhow};
use ofr_core::{Adapters, Forge, Integration, Runtime, RuntimeConfig};
use ofr_ofs::model::InstanceShape;

pub use config::Config;

/// Build the runtime from a config: SQLite store, env secrets (then Infisical,
/// when configured), Docker runner,
/// the harnesses found on this machine or configured, the GitHub forge and the Slack integration.
pub async fn runtime(config: &Config) -> anyhow::Result<Runtime> {
    let data = config.data_dir();
    let store = ofr_store_sqlite::SqliteStore::open(&data.join("ofr.db"), &data.join("blobs"))?;
    let daemon_id = data.to_string_lossy().into_owned();
    let mut runner = ofr_runner_docker::DockerRunner::connect(&daemon_id)?;
    if let Some(gb) = config.min_free_disk_gb {
        runner = runner.with_min_free_disk(gb.saturating_mul(1024 * 1024 * 1024));
    }
    if let Some(r) = &config.policy_subnets {
        runner = runner.with_subnets(ofr_runner_docker::subnets::range(r).map_err(|e| anyhow!("policy_subnets: {e}"))?);
    }
    let harnesses = harnesses::installed(config)?;
    let secrets = secrets::stores(config)?;
    let github = ofr_forge_github::GitHub::new(config.github_token_secret());
    let forges: HashMap<String, Arc<dyn Forge>> = HashMap::from([(
        ofr_forge_github::FORGE_NAME.to_string(),
        Arc::new(github) as Arc<dyn Forge>,
    )]);
    let defaults = RuntimeConfig::default();
    let rc = RuntimeConfig {
        update_every: defaults.update_every,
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
        conversation_sleep: config
            .conversation_sleep_minutes
            .map(|m| std::time::Duration::from_secs(m * 60))
            .unwrap_or(defaults.conversation_sleep),
        conversation_end: config
            .conversation_end_days
            .map(|d| std::time::Duration::from_secs(d * 24 * 3600))
            .unwrap_or(defaults.conversation_end),
        turn_silence: match config.turn_silence_hours {
            None => defaults.turn_silence,
            Some(0) => None,
            Some(h) => Some(std::time::Duration::from_secs(h * 3600)),
        },
        runs_at_once: match config.runs_at_once {
            None => defaults.runs_at_once,
            Some(0) => None,
            some => some,
        },
        follow_interval: defaults.follow_interval,
        identity_key: Some(data.join("oidc-signing-key.der")),
        secrets_file: Some(data.join("secrets.json")),
        ingress_url: config.ingress_base_url(),
        telemetry: telemetry::config(config, &data, |name| std::env::var(name).ok())?,
    };
    Runtime::start(
        Adapters {
            store: Arc::new(store),
            secrets,
            runner: Arc::new(runner),
            harnesses,
            forges,
            integrations: HashMap::from([
                (
                    ofr_integration_slack::INTEGRATION_TYPE.to_string(),
                    Arc::new(ofr_integration_slack::Slack::default()) as Arc<dyn Integration>,
                ),
                (
                    ofr_integration_linear::INTEGRATION_TYPE.to_string(),
                    Arc::new(ofr_integration_linear::Linear::default()) as _,
                ),
            ]),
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

/// Take the data directory for this process, like dockerd's pid file: a second
/// ofrd on the same data would share its store and remove its sandboxes. The
/// lock lasts as long as the returned file is open, so a killed ofrd frees it.
pub fn lock_data_dir(data: &Path) -> anyhow::Result<std::fs::File> {
    use std::io::{Read, Seek, Write};
    std::fs::create_dir_all(data).with_context(|| format!("creating {}", data.display()))?;
    let path = data.join("ofrd.pid");
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            let mut pid = String::new();
            let _ = file.read_to_string(&mut pid);
            let pid = pid.trim();
            let who = if pid.is_empty() {
                String::new()
            } else {
                format!(" (pid {pid})")
            };
            return Err(anyhow!(
                "ofrd is already running on {}{who}; stop it first",
                data.display()
            ));
        }
        Err(std::fs::TryLockError::Error(e)) => {
            return Err(e).with_context(|| format!("locking {}", path.display()));
        }
    }
    file.set_len(0)?;
    file.rewind()?;
    writeln!(file, "{}", std::process::id())?;
    Ok(file)
}

/// Whether a base URL names this machine only, so outside services such as
/// Slack and GitHub cannot deliver to it.
fn local_only(url: &str) -> bool {
    let host = url
        .split_once("://")
        .map_or(url, |(_, rest)| rest)
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default();
    let host = match host.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or_default(),
        None => host.rsplit_once(':').map_or(host, |(h, _)| h),
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback() || ip.is_unspecified())
}

/// How long ofrd waits for the runtime, then for open connections, once told to stop.
const STOP_GRACE: std::time::Duration = std::time::Duration::from_secs(30);

/// The ingress listener and the base URL senders use to reach it.
pub struct Ingress {
    pub listener: tokio::net::TcpListener,
    pub url: String,
}

/// Bind the ingress listener, when the config turns it on.
pub async fn bind_ingress(config: &Config) -> anyhow::Result<Option<Ingress>> {
    let (Some(addr), Some(url)) = (config.ingress_listen, config.ingress_base_url()) else {
        return Ok(None);
    };
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("listening for webhook deliveries on {addr}"))?;
    Ok(Some(Ingress { listener, url }))
}

/// The opt-in TCP listener for the `/v1` API.
pub struct TcpApi {
    pub listener: std::net::TcpListener,
    /// Every request must carry `Authorization: Bearer <token>`.
    pub token: String,
    pub tls: Option<axum_server::tls_rustls::RustlsConfig>,
    /// Browser origins allowed to call it (CORS).
    pub cors_origins: Vec<String>,
}

/// Bind the TCP listener, when the config turns it on. The token comes from
/// ofrd's environment, named by `api_token_secret`.
pub async fn bind_api(config: &Config) -> anyhow::Result<Option<TcpApi>> {
    let Some(addr) = config.api_listen else {
        return Ok(None);
    };
    let name = config.api_token_secret.as_deref().unwrap_or_default();
    let token = std::env::var(name)
        .ok()
        .filter(|t| !t.trim().is_empty())
        .ok_or_else(|| anyhow!("api_listen needs a token, but ${name} (api_token_secret) is not set"))?;
    let tls = match (&config.api_tls_cert, &config.api_tls_key) {
        (Some(cert), Some(key)) => {
            let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
            let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key)
                .await
                .with_context(|| {
                    format!(
                        "reading the TLS certificate {} and key {}",
                        cert.display(),
                        key.display()
                    )
                })?;
            Some(tls)
        }
        _ => None,
    };
    let listener = std::net::TcpListener::bind(addr).with_context(|| format!("listening for the /v1 API on {addr}"))?;
    listener.set_nonblocking(true)?;
    Ok(Some(TcpApi {
        listener,
        token: token.trim().to_string(),
        tls,
        cors_origins: config.api_cors_origins.clone(),
    }))
}

/// Serve the API on `listener`, on TCP when `tcp` is on, and webhook
/// deliveries on `ingress` when it is on, until `shutdown` resolves, then stop
/// the runtime.
pub async fn serve(
    rt: Runtime,
    listener: tokio::net::UnixListener,
    tcp: Option<TcpApi>,
    ingress: Option<Ingress>,
    secret_store: Option<ofr_types::SecretStoreView>,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    let system = ofr_types::SystemView {
        ingress_listen: ingress
            .as_ref()
            .and_then(|i| i.listener.local_addr().ok())
            .map(|a| a.to_string()),
        ingress_local_only: ingress.as_ref().is_some_and(|i| local_only(&i.url)),
        ingress_url: ingress.as_ref().map(|i| i.url.clone()),
        secret_store,
        telemetry: rt.telemetry(),
    };
    let app = api::router(rt.clone(), system);
    if let Some(t) = tcp {
        let app = api::tcp_router(app.clone(), t.token, &t.cors_origins)?;
        let addr = t.listener.local_addr()?;
        let handle = axum_server::Handle::new();
        let stopping = handle.clone();
        let stop = rt.stopped();
        tokio::spawn(async move {
            stop.await;
            stopping.graceful_shutdown(Some(STOP_GRACE));
        });
        let service = app.into_make_service();
        let server = match t.tls {
            Some(tls) => {
                tracing::info!(%addr, tls = true, "API listening on TCP");
                tokio::spawn(
                    axum_server::from_tcp_rustls(t.listener, tls)?
                        .handle(handle)
                        .serve(service),
                )
            }
            None => {
                tracing::info!(%addr, tls = false, "API listening on TCP");
                tokio::spawn(axum_server::from_tcp(t.listener)?.handle(handle).serve(service))
            }
        };
        tokio::spawn(async move {
            if let Ok(Err(e)) = server.await {
                tracing::error!(error = %e, "the TCP API listener stopped");
            }
        });
    }
    if let Some(i) = ingress {
        let app = ingress::router(rt.clone());
        let stop = rt.stopped();
        tracing::info!(addr = %i.listener.local_addr()?, url = %i.url, "ingress listening");
        tokio::spawn(async move {
            let server = axum::serve(i.listener, app).with_graceful_shutdown(stop);
            if let Err(e) = server.await {
                tracing::error!(error = %e, "the ingress listener stopped");
            }
        });
    }
    // Stopping the runtime first interrupts turns in progress, leaves waiting
    // tasks for the next ofrd, and ends every activity stream, so open
    // `ofr attach` connections do not hold shutdown up.
    let stopping = rt.clone();
    let (stopped_tx, stopped_rx) = tokio::sync::oneshot::channel::<()>();
    let signal = async move {
        shutdown.await;
        if tokio::time::timeout(STOP_GRACE, stopping.shutdown()).await.is_err() {
            tracing::warn!("the runtime did not stop within {}s", STOP_GRACE.as_secs());
            stopping.halt();
        }
        let _ = stopped_tx.send(());
    };
    let server = axum::serve(listener, app).with_graceful_shutdown(signal);
    // A client that keeps its connection open must not keep ofrd running.
    let deadline = async {
        if stopped_rx.await.is_ok() {
            tokio::time::sleep(STOP_GRACE).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        r = server => r?,
        _ = deadline => tracing::warn!("connections still open after {}s; stopping anyway", STOP_GRACE.as_secs()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::local_only;

    #[test]
    fn tells_loopback_ingress_urls_from_public_ones() {
        for u in [
            "http://127.0.0.1:8088",
            "http://localhost:8088/",
            "http://[::1]:9",
            "http://0.0.0.0:8088",
        ] {
            assert!(local_only(u), "{u}");
        }
        for u in [
            "https://ofr.example.com",
            "https://abc.trycloudflare.com/x",
            "http://10.0.0.5:8088",
        ] {
            assert!(!local_only(u), "{u}");
        }
    }
}
