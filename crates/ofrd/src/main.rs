//! `ofrd`: the ofr daemon.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use ofrd::Config;

#[derive(Parser)]
#[command(name = "ofrd", version, about = "The ofr daemon: runs Open Factory Spec factories")]
struct Cli {
    /// The config file. Default: $XDG_CONFIG_HOME/ofr/ofrd.toml.
    #[arg(long, global = true)]
    config: Option<PathBuf>,
    /// The control socket, overriding the config file.
    #[arg(long, global = true)]
    socket: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Check the config file and exit.
    CheckConfig,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let config = match Config::load(cli.config.as_deref()) {
        Ok(mut c) => {
            if cli.socket.is_some() {
                c.socket = cli.socket.clone();
            }
            c
        }
        Err(e) => {
            eprintln!("error: {e:#}");
            return ExitCode::from(2);
        }
    };
    if let Some(Command::CheckConfig) = cli.command {
        println!(
            "config is valid; socket {}, data in {}",
            config.socket().display(),
            config.data_dir().display()
        );
        return ExitCode::SUCCESS;
    }

    tracing_subscriber::fmt()
        .json()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    let result = rt.block_on(run(config));
    // Do not wait on stray blocking work at exit.
    rt.shutdown_timeout(std::time::Duration::from_secs(5));
    match result {
        Ok(()) => {
            tracing::info!("ofrd stopped");
            ExitCode::SUCCESS
        }
        Err(e) => {
            tracing::error!(error = %format!("{e:#}"), "ofrd stopped");
            eprintln!("error: {e:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(config: Config) -> anyhow::Result<()> {
    let _lock = ofrd::lock_data_dir(&config.data_dir())?;
    let socket = config.socket();
    let listener = ofrd::bind_socket(&socket).await?;
    let tcp = ofrd::bind_api(&config).await?;
    let ingress = ofrd::bind_ingress(&config).await?;
    let runtime = ofrd::runtime(&config).await?;
    tracing::info!(socket = %socket.display(), "ofrd listening");
    let shutdown = async {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
        tracing::info!("shutting down");
    };
    let result = ofrd::serve(runtime, listener, tcp, ingress, ofrd::secrets::view(&config), shutdown).await;
    let _ = std::fs::remove_file(&socket);
    result
}
