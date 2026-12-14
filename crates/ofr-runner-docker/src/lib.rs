//! ofr-runner-docker: the runner slot on a local Docker engine.
//!
//! Each run gets its own container from the runner's `platform.linux.dockerImage`
//! (§5.5). The container sleeps while ofr runs setup commands and the harness in
//! it with `docker exec`, and it is removed when the task finishes. There is no
//! Docker socket inside, and `host.docker.internal` reaches the host, where
//! ofr's control server listens.

use std::collections::HashMap;
use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use bollard::Docker;
use bollard::container::LogOutput;
use bollard::exec::{StartExecOptions, StartExecResults};
use bollard::models::{ContainerCreateBody, ExecConfig, HostConfig};
use bollard::query_parameters::{
    CreateContainerOptions, CreateImageOptions, ListContainersOptions, RemoveContainerOptions, UploadToContainerOptions,
};
use bytes::Bytes;
use futures::StreamExt;
use ofr_core::{
    AgentUser, ExecOptions, ExecOutput, HostGateway, Process, ProcessOutput, Runner, Sandbox, SandboxRequest,
};
use ofr_ofs::model::Os;
use tokio::sync::OnceCell;

/// The label every ofr container carries, with the owning daemon's id as its value.
pub const DAEMON_LABEL: &str = "ofr.daemon";

/// The name sandboxes use for the host.
pub const HOST_NAME: &str = "host.docker.internal";

/// Runs sandboxes as local Docker containers.
pub struct DockerRunner {
    docker: Docker,
    daemon: String,
}

impl DockerRunner {
    /// Connect to the local Docker engine (`DOCKER_HOST` or the default socket).
    /// `daemon` identifies this ofrd, so cleanup touches only its own containers.
    pub fn connect(daemon: &str) -> anyhow::Result<Self> {
        let docker = Docker::connect_with_local_defaults().context("connecting to Docker")?;
        Ok(Self {
            docker,
            daemon: daemon.to_string(),
        })
    }

    async fn ensure_image(&self, image: &str, notice: &(dyn Fn(String) + Send + Sync)) -> Result<(), String> {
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
        let mut pull = self.docker.create_image(Some(options), None, None);
        while let Some(step) = pull.next().await {
            step.map_err(|e| format!("could not pull image {image}: {e}"))?;
        }
        Ok(())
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
                "runner `{name}` is for {}; this ofrd runs Linux containers, and other platforms arrive in phase 4",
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
                "runner `{name}` asks for {arch}, and this host runs {}",
                host_arch()
            ));
        }
        if request.spec.capabilities.as_ref().is_some_and(|c| c.computer_use) {
            return Err(format!(
                "runner `{name}` asks for computer use, which ofr provides from phase 4"
            ));
        }
        let linux = platform
            .linux
            .ok_or_else(|| format!("runner `{name}` declares no platform.linux.dockerImage (§5.5)"))?;
        if linux.registry_credential_secret_name.is_some() {
            return Err(format!(
                "runner `{name}` needs registry credentials, which ofr does not support yet"
            ));
        }
        let image = linux.docker_image;
        self.ensure_image(&image, notice).await?;

        let labels = HashMap::from([
            (DAEMON_LABEL.to_string(), self.daemon.clone()),
            ("ofr.task".to_string(), request.task.to_string()),
            ("ofr.run".to_string(), request.run.to_string()),
        ]);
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
            env: Some(request.env.iter().map(|(k, v)| format!("{k}={v}")).collect()),
            working_dir: Some(WORKSPACE.into()),
            labels: Some(labels),
            host_config: Some(HostConfig {
                binds: Some(binds),
                extra_hosts: Some(vec![format!("{HOST_NAME}:host-gateway")]),
                init: Some(true),
                nano_cpus: Some(i64::from(request.shape.vcpus) * 1_000_000_000),
                memory: Some(i64::from(request.shape.memory_gb) * 1024 * 1024 * 1024),
                ..Default::default()
            }),
            ..Default::default()
        };
        let container_name = format!("ofr-{}", request.run.short());
        let created = self
            .docker
            .create_container(
                Some(CreateContainerOptions {
                    name: Some(container_name),
                    ..Default::default()
                }),
                body,
            )
            .await
            .map_err(|e| format!("could not create a container from {image}: {e}"))?;
        let sandbox = DockerSandbox {
            docker: self.docker.clone(),
            id: created.id,
            image: image.clone(),
            agent: OnceCell::new(),
        };
        if let Err(e) = self.docker.start_container(&sandbox.id, None).await {
            let _ = sandbox.release().await;
            return Err(format!("could not start a container from {image}: {e}"));
        }
        Ok(Arc::new(sandbox))
    }

    async fn attach(&self, id: &str) -> Result<Arc<dyn Sandbox>, String> {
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
        let image = c.config.and_then(|c| c.image).unwrap_or_default();
        // A host restart stops every container; start it again.
        let running = c.state.and_then(|s| s.running).unwrap_or(false);
        if !running {
            self.docker
                .start_container(id, None)
                .await
                .map_err(|e| format!("could not start its container {id} again: {e}"))?;
        }
        Ok(Arc::new(DockerSandbox {
            docker: self.docker.clone(),
            id: c.id.unwrap_or_else(|| id.to_string()),
            image,
            agent: OnceCell::new(),
        }))
    }

    async fn remove(&self, id: &str) -> anyhow::Result<()> {
        match self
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

    async fn cleanup(&self, keep: &[String]) -> anyhow::Result<()> {
        let options = ListContainersOptions {
            all: true,
            filters: Some(HashMap::from([(
                "label".to_string(),
                vec![format!("{DAEMON_LABEL}={}", self.daemon)],
            )])),
            ..Default::default()
        };
        for c in self.docker.list_containers(Some(options)).await? {
            if let Some(id) = c.id
                && !keep.contains(&id)
            {
                tracing::info!(container = %id, "removing a container an earlier ofrd left behind");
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
        }
        Ok(())
    }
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
        self.docker
            .remove_container(
                &self.id,
                Some(RemoveContainerOptions {
                    force: true,
                    ..Default::default()
                }),
            )
            .await
            .context("removing the container")
    }
}
