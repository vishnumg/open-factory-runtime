//! ofr-runner-docker: the runner slot on a local Docker engine.
//!
//! Each run gets its own container from the runner's `platform.linux.dockerImage`
//! (§5.5). The container sleeps while ofr runs setup commands and the harness in
//! it with `docker exec`, and it is removed when the task finishes. There is no
//! Docker socket inside, and `host.docker.internal` reaches the host, where
//! ofr's control server listens.
//!
//! A run with a network policy (§5.1) gets a Docker network of its own, created
//! `internal` so it has no route out. ofrd listens on that network's gateway
//! with the run's egress proxy and a relay to the control server, and the
//! container's proxy variables point at the proxy (see `proxy`).

mod proxy;
mod registry;
pub mod subnets;

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use bollard::Docker;
use bollard::container::LogOutput;
use bollard::exec::{StartExecOptions, StartExecResults};
use bollard::models::{ContainerCreateBody, ExecConfig, HostConfig, Ipam, IpamConfig, NetworkCreateRequest};
use bollard::query_parameters::{
    CreateContainerOptions, CreateImageOptions, ListContainersOptions, ListNetworksOptions, RemoveContainerOptions,
    UploadToContainerOptions,
};
use bytes::Bytes;
use futures::StreamExt;
use ofr_core::{
    AgentUser, Egress, ExecOptions, ExecOutput, HostGateway, Process, ProcessOutput, Runner, Sandbox, SandboxNetwork,
    SandboxRequest,
};
use ofr_ofs::model::Os;
use tokio::sync::OnceCell;

use crate::subnets::Subnet;

/// The label every ofr container carries, with the owning daemon's id as its value.
pub const DAEMON_LABEL: &str = "ofr.daemon";

/// The name sandboxes use for the host.
pub const HOST_NAME: &str = "host.docker.internal";

/// The label naming a policy run's own network.
const NETWORK_LABEL: &str = "ofr.network";
/// The label holding the port of a policy run's egress proxy, so a restarted
/// ofrd listens where the container's proxy variables already point.
const PROXY_PORT_LABEL: &str = "ofr.proxy-port";

/// The listeners serving each policy run's container, by container id.
type Listeners = Arc<Mutex<HashMap<String, Vec<tokio::task::JoinHandle<()>>>>>;

/// Runs sandboxes as local Docker containers.
pub struct DockerRunner {
    docker: Docker,
    daemon: String,
    listeners: Listeners,
    /// Where policy runs' subnets come from.
    subnets: Subnet,
    /// Held while a policy run's subnet is picked and its network created, so
    /// two runs starting together do not pick the same one.
    allocating: tokio::sync::Mutex<()>,
    /// The free disk, in bytes, below which no new sandbox starts.
    min_free_disk: u64,
}

impl DockerRunner {
    /// Connect to the local Docker engine (`DOCKER_HOST` or the default socket).
    /// `daemon` identifies this ofrd, so cleanup touches only its own containers.
    pub fn connect(daemon: &str) -> anyhow::Result<Self> {
        let docker = Docker::connect_with_local_defaults().context("connecting to Docker")?;
        Ok(Self {
            docker,
            daemon: daemon.to_string(),
            listeners: Listeners::default(),
            subnets: subnets::range(subnets::DEFAULT_RANGE).expect("the default range is valid"),
            allocating: tokio::sync::Mutex::new(()),
            min_free_disk: DEFAULT_MIN_FREE_DISK,
        })
    }

    /// Refuse to start a sandbox while Docker's disk has less than `bytes`
    /// free; 0 turns the check off.
    pub fn with_min_free_disk(mut self, bytes: u64) -> Self {
        self.min_free_disk = bytes;
        self
    }

    /// Refuse a new sandbox when Docker's disk is below the floor, naming the
    /// sandboxes that hold the most. A disk that cannot be read is let pass.
    async fn check_free_disk(&self) -> Result<(), String> {
        if self.min_free_disk == 0 {
            return Ok(());
        }
        let root = match self.docker.info().await {
            Ok(i) => i.docker_root_dir.unwrap_or_else(|| "/var/lib/docker".into()),
            Err(e) => {
                tracing::warn!(error = %e, "could not ask Docker where it keeps its data; not checking free disk");
                return Ok(());
            }
        };
        let Some(free) = free_bytes(Path::new(&root)) else {
            return Ok(());
        };
        if free >= self.min_free_disk {
            return Ok(());
        }
        let biggest = match self.sandboxes().await {
            Ok(list) => {
                let mut list = list;
                list.sort_by_key(|s| std::cmp::Reverse(s.size_bytes));
                list.iter()
                    .take(3)
                    .filter_map(|s| s.size_bytes.map(|b| format!("task {} ({})", s.task.short(), gb(b))))
                    .collect::<Vec<_>>()
            }
            Err(_) => vec![],
        };
        Err(format!(
            "not starting a sandbox: Docker's disk ({root}) has {} free, below the {} floor (`min_free_disk_gb` \
             in ofrd.toml).{} See every sandbox's size with `ofr ps --size`, and end or cancel tasks you no \
             longer need to remove theirs",
            gb(free),
            gb(self.min_free_disk),
            if biggest.is_empty() {
                String::new()
            } else {
                format!(" The largest sandboxes belong to {}.", biggest.join(", "))
            }
        ))
    }

    /// Take policy runs' subnets from `range` instead of the default.
    pub fn with_subnets(mut self, range: Subnet) -> Self {
        self.subnets = range;
        self
    }

    /// Create a policy run's network, with no route out, on a /29 of its own
    /// from the range, and return its gateway.
    async fn create_network(&self, name: &str, labels: &HashMap<String, String>) -> Result<IpAddr, String> {
        let _picking = self.allocating.lock().await;
        let mut taken = self
            .subnets_in_use()
            .await
            .map_err(|e| format!("could not create the run's network {name}: listing Docker's networks: {e}"))?;
        taken.extend(subnets::host_routes());
        for subnet in self.subnets.free(&taken) {
            let created = self
                .docker
                .create_network(NetworkCreateRequest {
                    name: name.to_string(),
                    internal: Some(true),
                    labels: Some(labels.clone()),
                    ipam: Some(Ipam {
                        config: Some(vec![IpamConfig {
                            subnet: Some(subnet.to_string()),
                            gateway: Some(subnet.gateway().to_string()),
                            ..Default::default()
                        }]),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .await;
            match created {
                Ok(_) => return Ok(IpAddr::V4(subnet.gateway())),
                // Taken since the list, by something other than this ofrd: try the next.
                Err(e) if e.to_string().contains("overlaps") => continue,
                Err(e) => return Err(format!("could not create the run's network {name}: {e}")),
            }
        }
        Err(no_subnet_left(name, self.subnets))
    }

    /// The IPv4 subnets of every Docker network, ofr's or not.
    async fn subnets_in_use(&self) -> Result<Vec<Subnet>, bollard::errors::Error> {
        let networks = self.docker.list_networks(None::<ListNetworksOptions>).await?;
        Ok(networks
            .into_iter()
            .filter_map(|n| n.ipam.and_then(|i| i.config))
            .flatten()
            .filter_map(|c| c.subnet)
            .filter_map(|s| s.parse::<Subnet>().ok())
            .collect())
    }

    async fn gateway(&self, network: &str) -> Result<IpAddr, String> {
        let n = self
            .docker
            .inspect_network(network, None)
            .await
            .map_err(|e| format!("could not inspect the run's network {network}: {e}"))?;
        n.ipam
            .and_then(|i| i.config)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|c| c.gateway)
            .filter_map(|g| g.parse::<IpAddr>().ok())
            .find(|ip| ip.is_ipv4())
            .ok_or_else(|| format!("the run's network {network} has no IPv4 gateway"))
    }

    async fn remove_network(&self, name: &str) {
        match self.docker.remove_network(name).await {
            Ok(()) | Err(bollard::errors::Error::DockerResponseServerError { status_code: 404, .. }) => {}
            Err(e) => tracing::warn!(network = name, error = %e, "could not remove a run's network"),
        }
    }

    /// Listen on a policy run's gateway: relays to the host services at their
    /// own ports, then the egress proxy at `port` (any port when `None`).
    /// Returns the proxy's port and the listeners.
    async fn listen(
        gateway: IpAddr,
        port: Option<u16>,
        egress: Egress,
        host_services: &[SocketAddr],
    ) -> Result<(u16, Vec<tokio::task::JoinHandle<()>>), String> {
        let mut handles = vec![];
        let abort = |handles: &[tokio::task::JoinHandle<()>]| handles.iter().for_each(|h| h.abort());
        for service in host_services {
            let at = SocketAddr::new(gateway, service.port());
            match Self::bind_again(at).await {
                Ok(l) => handles.push(proxy::relay(l, *service)),
                Err(e) => {
                    abort(&handles);
                    return Err(format!("could not listen on {at} for the run's control server: {e}"));
                }
            }
        }
        let at = SocketAddr::new(gateway, port.unwrap_or(0));
        let listener = match Self::bind_again(at).await {
            Ok(l) => l,
            Err(e) => {
                abort(&handles);
                return Err(format!("could not listen on {at} for the run's egress proxy: {e}"));
            }
        };
        let port = listener.local_addr().map(|a| a.port()).unwrap_or_default();
        handles.push(proxy::serve(listener, egress));
        Ok((port, handles))
    }

    /// Bind `at`. When it names a port, an earlier runner in this process may
    /// still be closing its listener there: aborting a task drops its socket
    /// only when the task is next polled. So an address in use is tried again
    /// for up to two seconds before it counts as taken.
    async fn bind_again(at: SocketAddr) -> std::io::Result<tokio::net::TcpListener> {
        let mut tries = 0;
        loop {
            match tokio::net::TcpListener::bind(at).await {
                Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && at.port() != 0 && tries < 40 => {
                    tries += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
                other => return other,
            }
        }
    }

    fn close_listeners(listeners: &Listeners, id: &str) {
        if let Some(handles) = listeners.lock().unwrap().remove(id) {
            handles.iter().for_each(|h| h.abort());
        }
    }

    async fn ensure_image(
        &self,
        image: &str,
        credentials: Option<bollard::auth::DockerCredentials>,
        notice: &(dyn Fn(String) + Send + Sync),
    ) -> Result<(), String> {
        if self
            .docker
            .inspect_image(image, None::<bollard::query_parameters::InspectImageOptions>)
            .await
            .is_ok()
        {
            return Ok(());
        }
        notice(format!("pulling image {image}"));
        let options = CreateImageOptions {
            from_image: Some(image.to_string()),
            ..Default::default()
        };
        let mut pull = self.docker.create_image(Some(options), None, credentials);
        while let Some(step) = pull.next().await {
            step.map_err(|e| format!("could not pull image {image}: {e}"))?;
        }
        Ok(())
    }
}

impl Drop for DockerRunner {
    /// Stop serving policy runs' proxies; a later runner listens again when it
    /// attaches to their containers.
    fn drop(&mut self) {
        for (_, handles) in self.listeners.lock().unwrap().drain() {
            handles.iter().for_each(|h| h.abort());
        }
    }
}

fn host_arch() -> &'static str {
    std::env::consts::ARCH
}

#[async_trait]
impl Runner for DockerRunner {
    fn name(&self) -> &str {
        "docker"
    }

    async fn host_gateway(&self) -> anyhow::Result<HostGateway> {
        let bridge = self
            .docker
            .inspect_network("bridge", None)
            .await
            .context("inspecting Docker's bridge network")?;
        let gateway = bridge
            .ipam
            .and_then(|i| i.config)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|c| c.gateway)
            .filter_map(|g| g.parse::<IpAddr>().ok())
            .find(|ip| ip.is_ipv4())
            .ok_or_else(|| anyhow!("Docker's bridge network has no IPv4 gateway; set control_listen in ofrd.toml"))?;
        Ok(HostGateway {
            hostname: HOST_NAME.into(),
            bind: gateway,
        })
    }

    async fn create(
        &self,
        request: SandboxRequest,
        notice: &(dyn Fn(String) + Send + Sync),
    ) -> Result<Arc<dyn Sandbox>, String> {
        let name = &request.runner;
        let platform = request.spec.platform.clone().unwrap_or_default();
        let os = platform.os.unwrap_or_default();
        if os != Os::Linux {
            return Err(format!(
                "runner `{name}` is for {}; this ofrd's runner (docker) provides only Linux containers",
                match os {
                    Os::Macos => "macOS",
                    Os::Windows => "Windows",
                    Os::Linux => "Linux",
                }
            ));
        }
        if let Some(arch) = &platform.arch
            && arch != host_arch()
        {
            return Err(format!(
                "runner `{name}` asks for {arch}; this ofrd's runner (docker) provides only this host's {}",
                host_arch()
            ));
        }
        if request.spec.capabilities.as_ref().is_some_and(|c| c.computer_use) {
            return Err(format!(
                "runner `{name}` asks for computer use, which this ofrd's runner (docker) does not provide"
            ));
        }
        let linux = platform
            .linux
            .ok_or_else(|| format!("runner `{name}` declares no platform.linux.dockerImage (§5.5)"))?;
        let image = linux.docker_image;
        let credentials = match &request.registry_credentials {
            Some(config) => Some(registry::credentials(config, &image).map_err(|e| {
                format!(
                    "runner `{name}`'s registry credential ({}): {e}",
                    linux.registry_credential_secret_name.as_deref().unwrap_or_default()
                )
            })?),
            None => None,
        };
        self.check_free_disk().await?;
        self.ensure_image(&image, credentials, notice).await?;

        let mut labels = HashMap::from([
            (DAEMON_LABEL.to_string(), self.daemon.clone()),
            ("ofr.task".to_string(), request.task.to_string()),
            ("ofr.run".to_string(), request.run.to_string()),
        ]);
        let mut env = request.env.clone();
        let mut host = format!("{HOST_NAME}:host-gateway");
        let mut network = None;
        let mut handles = vec![];
        if let Some(egress) = &request.network.egress {
            let name = format!("ofr-{}", request.run.short());
            let gateway = self.create_network(&name, &labels).await?;
            let (port, h) = match Self::listen(gateway, None, egress.clone(), &request.network.host_services).await {
                Ok(l) => l,
                Err(e) => {
                    self.remove_network(&name).await;
                    return Err(e);
                }
            };
            handles = h;
            env.extend(proxy_env(port));
            host = format!("{HOST_NAME}:{gateway}");
            labels.insert(NETWORK_LABEL.into(), name.clone());
            labels.insert(PROXY_PORT_LABEL.into(), port.to_string());
            network = Some(name);
        }
        let undo = |network: Option<String>, handles: Vec<tokio::task::JoinHandle<()>>| async move {
            handles.iter().for_each(|h| h.abort());
            if let Some(n) = network {
                self.remove_network(&n).await;
            }
        };
        let binds = request
            .mounts
            .iter()
            .map(|m| {
                format!(
                    "{}:{}{}",
                    m.host.display(),
                    m.container,
                    if m.read_only { ":ro" } else { "" }
                )
            })
            .collect();
        let body = ContainerCreateBody {
            image: Some(image.clone()),
            entrypoint: Some(vec![]),
            cmd: Some(vec!["sleep".into(), "infinity".into()]),
            env: Some(env.iter().map(|(k, v)| format!("{k}={v}")).collect()),
            working_dir: Some(WORKSPACE.into()),
            labels: Some(labels),
            host_config: Some(HostConfig {
                binds: Some(binds),
                extra_hosts: Some(vec![host]),
                network_mode: network.clone(),
                init: Some(true),
                nano_cpus: Some(i64::from(request.shape.vcpus) * 1_000_000_000),
                memory: Some(i64::from(request.shape.memory_gb) * 1024 * 1024 * 1024),
                ..Default::default()
            }),
            ..Default::default()
        };
        let container_name = format!("ofr-{}", request.run.short());
        let created = match self
            .docker
            .create_container(
                Some(CreateContainerOptions {
                    name: Some(container_name),
                    ..Default::default()
                }),
                body,
            )
            .await
        {
            Ok(c) => c,
            Err(e) => {
                undo(network, handles).await;
                return Err(format!("could not create a container from {image}: {e}"));
            }
        };
        if !handles.is_empty() {
            self.listeners.lock().unwrap().insert(created.id.clone(), handles);
        }
        let sandbox = DockerSandbox {
            docker: self.docker.clone(),
            id: created.id,
            image: image.clone(),
            agent: OnceCell::new(),
            network,
            listeners: self.listeners.clone(),
        };
        if let Err(e) = self.docker.start_container(&sandbox.id, None).await {
            let _ = sandbox.release().await;
            return Err(format!("could not start a container from {image}: {e}"));
        }
        Ok(Arc::new(sandbox))
    }

    async fn attach(&self, id: &str, network: SandboxNetwork) -> Result<Arc<dyn Sandbox>, String> {
        let c = self
            .docker
            .inspect_container(id, None::<bollard::query_parameters::InspectContainerOptions>)
            .await
            .map_err(|e| format!("its container {id} is gone: {e}"))?;
        let mine = c
            .config
            .as_ref()
            .and_then(|c| c.labels.as_ref())
            .and_then(|l| l.get(DAEMON_LABEL))
            .is_some_and(|d| *d == self.daemon);
        if !mine {
            return Err(format!("container {id} does not belong to this ofrd"));
        }
        let labels = c.config.as_ref().and_then(|c| c.labels.clone()).unwrap_or_default();
        let own_network = labels.get(NETWORK_LABEL).cloned();
        let id = c.id.clone().unwrap_or_else(|| id.to_string());
        // A policy run's proxy and relay listen again where the container expects them.
        if let Some(egress) = network.egress {
            let (Some(name), Some(port)) = (
                own_network.as_ref(),
                labels.get(PROXY_PORT_LABEL).and_then(|p| p.parse::<u16>().ok()),
            ) else {
                return Err(format!(
                    "container {id} was created without a network of its own, and its run has a networkPolicy"
                ));
            };
            if !self.listeners.lock().unwrap().contains_key(&id) {
                let gateway = self.gateway(name).await?;
                let (_, handles) = Self::listen(gateway, Some(port), egress, &network.host_services).await?;
                self.listeners.lock().unwrap().insert(id.clone(), handles);
            }
        }
        let image = c.config.and_then(|c| c.image).unwrap_or_default();
        // A host restart stops every container; start it again.
        let running = c.state.and_then(|s| s.running).unwrap_or(false);
        if !running {
            self.docker
                .start_container(&id, None)
                .await
                .map_err(|e| format!("could not start its container {id} again: {e}"))?;
        }
        Ok(Arc::new(DockerSandbox {
            docker: self.docker.clone(),
            id,
            image,
            agent: OnceCell::new(),
            network: own_network,
            listeners: self.listeners.clone(),
        }))
    }

    async fn remove(&self, id: &str) -> anyhow::Result<()> {
        Self::close_listeners(&self.listeners, id);
        let network = self
            .docker
            .inspect_container(id, None::<bollard::query_parameters::InspectContainerOptions>)
            .await
            .ok()
            .and_then(|c| c.config)
            .and_then(|c| c.labels)
            .and_then(|l| l.get(NETWORK_LABEL).cloned());
        let removed = match self
            .docker
            .remove_container(
                id,
                Some(RemoveContainerOptions {
                    force: true,
                    ..Default::default()
                }),
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(bollard::errors::Error::DockerResponseServerError { status_code: 404, .. }) => Ok(()),
            Err(e) => Err(e).context("removing the container"),
        };
        if let Some(n) = network {
            self.remove_network(&n).await;
        }
        removed
    }

    async fn exists(&self, id: &str) -> anyhow::Result<bool> {
        match self
            .docker
            .inspect_container(id, None::<bollard::query_parameters::InspectContainerOptions>)
            .await
        {
            Ok(_) => Ok(true),
            Err(bollard::errors::Error::DockerResponseServerError { status_code: 404, .. }) => Ok(false),
            Err(e) => Err(e).context("looking for the container"),
        }
    }

    async fn stop(&self, id: &str) -> anyhow::Result<()> {
        match self
            .docker
            .stop_container(id, None::<bollard::query_parameters::StopContainerOptions>)
            .await
        {
            Ok(_) => Ok(()),
            Err(bollard::errors::Error::DockerResponseServerError {
                status_code: 304 | 404, ..
            }) => Ok(()),
            Err(e) => Err(e).context("stopping the container"),
        }
    }

    async fn sandboxes(&self) -> anyhow::Result<Vec<ofr_types::SandboxView>> {
        let options = ListContainersOptions {
            all: true,
            size: true,
            filters: Some(HashMap::from([(
                "label".to_string(),
                vec![format!("{DAEMON_LABEL}={}", self.daemon)],
            )])),
            ..Default::default()
        };
        let list = self.docker.list_containers(Some(options)).await?;
        Ok(list
            .into_iter()
            .filter_map(|c| {
                let labels = c.labels.unwrap_or_default();
                Some(ofr_types::SandboxView {
                    id: c.id?,
                    task: labels.get("ofr.task")?.parse().ok()?,
                    run: labels.get("ofr.run")?.parse().ok()?,
                    running: c.state == Some(bollard::models::ContainerSummaryStateEnum::RUNNING),
                    size_bytes: c.size_rw.and_then(|b| u64::try_from(b).ok()),
                })
            })
            .collect())
    }

    async fn cleanup(&self, keep: &[String]) -> anyhow::Result<()> {
        let options = ListContainersOptions {
            all: true,
            filters: Some(HashMap::from([("label".to_string(), vec![DAEMON_LABEL.to_string()])])),
            ..Default::default()
        };
        let mut kept_networks = HashSet::new();
        for c in self.docker.list_containers(Some(options)).await? {
            let (Some(id), Some(labels)) = (c.id, c.labels) else {
                continue;
            };
            let owner = labels.get(DAEMON_LABEL).map(String::as_str).unwrap_or_default();
            if keep.contains(&id) {
                if let Some(n) = labels.get(NETWORK_LABEL) {
                    kept_networks.insert(n.clone());
                }
                continue;
            }
            if owner == self.daemon {
                tracing::info!(container = %id, "removing a container an earlier ofrd left behind");
            } else if orphaned(owner) {
                tracing::info!(container = %id, daemon = owner, "removing a container whose ofrd's data dir is gone");
            } else {
                continue;
            }
            let _ = self
                .docker
                .remove_container(
                    &id,
                    Some(RemoveContainerOptions {
                        force: true,
                        ..Default::default()
                    }),
                )
                .await;
        }
        let networks = self
            .docker
            .list_networks(Some(ListNetworksOptions {
                filters: Some(HashMap::from([("label".to_string(), vec![DAEMON_LABEL.to_string()])])),
            }))
            .await?;
        for n in networks {
            let owner = n
                .labels
                .as_ref()
                .and_then(|l| l.get(DAEMON_LABEL))
                .cloned()
                .unwrap_or_default();
            if let Some(name) = n.name
                && !kept_networks.contains(&name)
                && (owner == self.daemon || orphaned(&owner))
            {
                tracing::info!(network = %name, daemon = %owner, "removing a network an earlier ofrd left behind");
                self.remove_network(&name).await;
            }
        }
        Ok(())
    }
}

/// The floor ofrd keeps free on Docker's disk when ofrd.toml names none: 10 GB.
pub const DEFAULT_MIN_FREE_DISK: u64 = 10 * GB;

const GB: u64 = 1024 * 1024 * 1024;

/// Bytes as gigabytes with one decimal, such as `12.5 GB`.
pub fn gb(bytes: u64) -> String {
    format!("{:.1} GB", bytes as f64 / GB as f64)
}

/// The bytes free to unprivileged users on the filesystem holding `path`.
/// Docker's data dir is usually readable only by root, so the nearest
/// ancestor ofrd can read stands in for it: the same filesystem, unless the
/// data dir is a mount of its own. `None` when nothing can be read.
fn free_bytes(path: &Path) -> Option<u64> {
    path.ancestors().find_map(|p| {
        rustix::fs::statvfs(p)
            .ok()
            .map(|s| s.f_bavail.saturating_mul(s.f_frsize))
    })
}

/// Whether an ofr container or network belongs to an ofrd whose data dir no
/// longer exists, such as a test run killed before it could clean up. An
/// ofrd's id is its data dir, so a missing one has no ofrd to come back.
fn orphaned(daemon: &str) -> bool {
    let dir = Path::new(daemon);
    dir.is_absolute() && matches!(dir.try_exists(), Ok(false))
}

/// Why a policy run's network could not be created: every /29 in the range
/// is in use. Say so, and how to free some or widen the range.
fn no_subnet_left(name: &str, range: Subnet) -> String {
    format!(
        "could not create the run's network {name}: all {} subnets in {range} are in use \
         (each run with a networkPolicy needs one). Remove unused networks with \
         `docker network prune`, or set a wider `policy_subnets` in ofrd.toml",
        range.runs()
    )
}

/// The variables that send a policy run's HTTP(S) traffic to its proxy. Most
/// tools read them: Claude Code, git, curl, apt, npm, cargo, pip and Go, and
/// Node's own fetch with `NODE_USE_ENV_PROXY`.
fn proxy_env(port: u16) -> Vec<(String, String)> {
    let url = format!("http://{HOST_NAME}:{port}");
    let direct = format!("{HOST_NAME},localhost,127.0.0.1");
    let mut env = vec![];
    for k in ["HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"] {
        env.push((k.to_string(), url.clone()));
    }
    for k in ["NO_PROXY", "no_proxy"] {
        env.push((k.to_string(), direct.clone()));
    }
    env.push(("NODE_USE_ENV_PROXY".to_string(), "1".to_string()));
    env
}

/// Where runs start.
const WORKSPACE: &str = "/workspace";

/// The user ofr creates when an image runs as root (ofr's choice, adopted from Warp).
const AGENT: &str = "agent";

struct DockerSandbox {
    docker: Docker,
    id: String,
    image: String,
    agent: OnceCell<AgentUser>,
    /// A policy run's own network, removed with the container.
    network: Option<String>,
    listeners: Listeners,
}

fn sh(script: impl Into<String>) -> Vec<String> {
    vec!["sh".into(), "-c".into(), script.into()]
}

fn root() -> ExecOptions {
    ExecOptions {
        user: Some("0".into()),
        ..Default::default()
    }
}

impl DockerSandbox {
    async fn start(
        &self,
        argv: &[String],
        options: &ExecOptions,
        stdin: bool,
    ) -> anyhow::Result<(String, StartExecResults)> {
        let config = ExecConfig {
            attach_stdin: Some(stdin),
            attach_stdout: Some(true),
            attach_stderr: Some(true),
            cmd: Some(argv.to_vec()),
            user: options.user.clone(),
            working_dir: options.workdir.clone(),
            env: Some(options.env.iter().map(|(k, v)| format!("{k}={v}")).collect()),
            ..Default::default()
        };
        let exec = self.docker.create_exec(&self.id, config).await?;
        let started = self
            .docker
            .start_exec(
                &exec.id,
                Some(StartExecOptions {
                    detach: false,
                    tty: false,
                    output_capacity: None,
                }),
            )
            .await?;
        Ok((exec.id, started))
    }

    /// Run a command as root and fail unless it exits 0.
    async fn root_ok(&self, script: &str) -> anyhow::Result<String> {
        let out = self.exec(&sh(script), &root()).await?;
        if out.exit_code != 0 {
            return Err(anyhow!(
                "`{script}` exited with {}: {}",
                out.exit_code,
                out.output.trim()
            ));
        }
        Ok(out.output)
    }

    async fn image_user(&self) -> anyhow::Result<String> {
        let info = self.docker.inspect_container(&self.id, None).await?;
        Ok(info.config.and_then(|c| c.user).unwrap_or_default())
    }

    async fn upload(&self, tar: Vec<u8>) -> anyhow::Result<()> {
        self.docker
            .upload_to_container(
                &self.id,
                Some(UploadToContainerOptions {
                    path: "/".into(),
                    ..Default::default()
                }),
                bollard::body_full(Bytes::from(tar)),
            )
            .await
            .context("copying into the container")
    }
}

fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

#[async_trait]
impl Sandbox for DockerSandbox {
    fn id(&self) -> &str {
        &self.id
    }

    fn image(&self) -> &str {
        &self.image
    }

    fn workspace(&self) -> &str {
        WORKSPACE
    }

    async fn exec(&self, argv: &[String], options: &ExecOptions) -> anyhow::Result<ExecOutput> {
        let (id, started) = self.start(argv, options, false).await?;
        let mut output = Vec::new();
        if let StartExecResults::Attached { output: mut stream, .. } = started {
            while let Some(chunk) = stream.next().await {
                match chunk? {
                    LogOutput::StdOut { message } | LogOutput::StdErr { message } | LogOutput::Console { message } => {
                        output.extend_from_slice(&message)
                    }
                    LogOutput::StdIn { .. } => {}
                }
            }
        }
        let exit_code = self.docker.inspect_exec(&id).await?.exit_code.unwrap_or(-1);
        Ok(ExecOutput {
            exit_code,
            output: String::from_utf8_lossy(&output).into_owned(),
        })
    }

    async fn spawn(&self, argv: &[String], options: &ExecOptions) -> anyhow::Result<Process> {
        let (id, started) = self.start(argv, options, true).await?;
        let StartExecResults::Attached { output, input } = started else {
            return Err(anyhow!("docker exec did not attach"));
        };
        let output = output.take_while(|r| std::future::ready(r.is_ok())).filter_map(|r| {
            std::future::ready(match r {
                Ok(LogOutput::StdOut { message }) | Ok(LogOutput::Console { message }) => {
                    Some(ProcessOutput::Stdout(message))
                }
                Ok(LogOutput::StdErr { message }) => Some(ProcessOutput::Stderr(message)),
                _ => None,
            })
        });
        let docker = self.docker.clone();
        Ok(Process {
            stdin: input,
            output: Box::pin(output),
            exit: Box::pin(async move { docker.inspect_exec(&id).await.ok().and_then(|i| i.exit_code) }),
        })
    }

    async fn write_file(&self, path: &str, contents: &[u8], mode: u32, owner: Option<&str>) -> anyhow::Result<()> {
        let path = path.trim_start_matches('/');
        if let Some(parent) = Path::new(path).parent().filter(|p| !p.as_os_str().is_empty()) {
            self.root_ok(&format!("mkdir -p {}", quote(&format!("/{}", parent.display()))))
                .await?;
        }
        let mut header = tar::Header::new_gnu();
        header.set_size(contents.len() as u64);
        header.set_mode(mode);
        header.set_mtime(0);
        let mut builder = tar::Builder::new(Vec::new());
        builder.append_data(&mut header, path, contents)?;
        self.upload(builder.into_inner()?).await?;
        if let Some(owner) = owner {
            self.root_ok(&format!("chown {} {}", quote(owner), quote(&format!("/{path}"))))
                .await?;
        }
        Ok(())
    }

    async fn copy_dir(&self, host: &Path, path: &str, owner: Option<&str>) -> anyhow::Result<()> {
        let path = path.trim_start_matches('/').to_string();
        let target = quote(&format!("/{path}"));
        self.root_ok(&format!("mkdir -p {target}")).await?;
        let host = host.to_path_buf();
        let tar = tokio::task::spawn_blocking(move || -> anyhow::Result<Vec<u8>> {
            let mut builder = tar::Builder::new(Vec::new());
            // Symlinks are copied as links, never followed (§2).
            builder.follow_symlinks(false);
            builder.append_dir_all(&path, &host)?;
            Ok(builder.into_inner()?)
        })
        .await??;
        self.upload(tar).await?;
        if let Some(owner) = owner {
            self.root_ok(&format!("chown -R {} {target}", quote(owner))).await?;
        }
        Ok(())
    }

    async fn agent_user(&self) -> anyhow::Result<AgentUser> {
        self.agent
            .get_or_try_init(|| async {
                let image_user = self.image_user().await?;
                let base = image_user.split(':').next().unwrap_or_default();
                let name = if base.is_empty() || base == "root" || base == "0" {
                    // Create a non-root user and give it sudo. The sudoers entry is
                    // written even before sudo is installed, because setup commands,
                    // which may install it, run after the agent user exists.
                    self.root_ok(&format!(
                        "id -u {AGENT} >/dev/null 2>&1 || useradd -m -s /bin/sh {AGENT} 2>/dev/null \
                         || adduser -D -s /bin/sh {AGENT}; \
                         mkdir -p /etc/sudoers.d && \
                         echo '{AGENT} ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/ofr-{AGENT} && \
                         chmod 0440 /etc/sudoers.d/ofr-{AGENT}"
                    ))
                    .await?;
                    AGENT.to_string()
                } else {
                    base.to_string()
                };
                let home = self
                    .exec(
                        &sh("printf %s \"$HOME\""),
                        &ExecOptions {
                            user: Some(name.clone()),
                            ..Default::default()
                        },
                    )
                    .await?
                    .output;
                let home = if home.is_empty() || home == "/" {
                    format!("/home/{name}")
                } else {
                    home
                };
                self.root_ok(&format!(
                    "mkdir -p {WORKSPACE} {h} && chown {n} {WORKSPACE} && chown {n} {h}",
                    h = quote(&home),
                    n = quote(&name)
                ))
                .await?;
                Ok(AgentUser { name, home })
            })
            .await
            .cloned()
    }

    async fn release(&self) -> anyhow::Result<()> {
        DockerRunner::close_listeners(&self.listeners, &self.id);
        let removed = self
            .docker
            .remove_container(
                &self.id,
                Some(RemoveContainerOptions {
                    force: true,
                    ..Default::default()
                }),
            )
            .await
            .context("removing the container");
        if let Some(n) = &self.network
            && let Err(e) = self.docker.remove_network(n).await
        {
            tracing::warn!(network = %n, error = %e, "could not remove a run's network");
        }
        removed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn free_disk_is_read_from_the_nearest_readable_ancestor() {
        assert!(free_bytes(Path::new("/nonexistent/docker")).is_some_and(|b| b > 0));
        assert_eq!(gb(DEFAULT_MIN_FREE_DISK), "10.0 GB");
        assert_eq!(gb(3 * GB / 2), "1.5 GB");
    }

    #[test]
    fn only_a_missing_data_dir_makes_an_orphan() {
        assert!(orphaned("/nonexistent/ofr-test/data"));
        assert!(!orphaned(env!("CARGO_MANIFEST_DIR")));
        assert!(!orphaned("relative/data"));
        assert!(!orphaned(""));
    }

    #[test]
    fn running_out_of_subnets_says_how_to_free_some() {
        let e = no_subnet_left("ofr-abc", subnets::range("10.213.0.0/28").unwrap());
        assert!(e.contains("all 2 subnets in 10.213.0.0/28 are in use"), "{e}");
        assert!(e.contains("docker network prune"), "{e}");
        assert!(e.contains("policy_subnets"), "{e}");
    }
}
