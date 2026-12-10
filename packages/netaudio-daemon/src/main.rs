use anyhow::{Context, Result};
use clap::Parser;
use netaudio_daemon::configuration::{Backend, Configuration};
use netaudio_daemon::runtime::{self, RuntimeOptions};
use std::path::PathBuf;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::prelude::*;

#[cfg(target_os = "linux")]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(version, about = "NetAudio native daemon")]
struct Arguments {
    #[arg(long, env = "NETAUDIO_CONFIG")]
    config: Option<PathBuf>,
    #[arg(long, env = "NETAUDIO_PROFILE")]
    profile: Option<String>,
    #[arg(long, env = "NETAUDIO_DAEMON_PORT")]
    port: Option<u16>,
    #[arg(long)]
    interface: Option<String>,
    #[arg(long)]
    capture: bool,
    #[arg(long)]
    dissect: bool,
    #[arg(
        long,
        env = "NETAUDIO_BACKEND",
        help = "Serve only the web app, and send its requests to the NetAudio server at this address"
    )]
    backend: Option<String>,
    #[arg(
        long,
        env = "NETAUDIO_BACKEND_CERTIFICATE",
        help = "SHA-256 fingerprint of the backend server certificate to accept"
    )]
    backend_certificate: Option<String>,
    #[arg(long, help = "Serve the API without the web app")]
    no_web: bool,
    #[arg(long, help = "Print the HTTP API description as JSON, then exit")]
    describe_api: bool,
    #[arg(
        long,
        help = "Print the web addresses and TLS identity as JSON, then exit"
    )]
    describe_transport: bool,
}

fn main() -> Result<()> {
    let arguments = Arguments::parse();

    if arguments.describe_api {
        println!("{}", netaudio_daemon::http::documentation::description()?);
        return Ok(());
    }

    if arguments.describe_transport {
        let configuration =
            Configuration::load(arguments.config.as_deref(), arguments.profile.as_deref())?;
        let description = netaudio_daemon::transport::report::describe(&configuration)?;
        println!("{description}");
        return Ok(());
    }

    initialize_logging()?;
    runtime::raise_descriptor_limit();
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    if std::env::var_os("TOKIO_WORKER_THREADS").is_none() {
        let available = std::thread::available_parallelism()
            .context("determine available async executor parallelism")?;
        runtime.worker_threads(available.get().min(4));
    }
    runtime
        .enable_all()
        .build()
        .context("initialize async executor")?
        .block_on(run(arguments))
}

async fn run(arguments: Arguments) -> Result<()> {
    let configuration =
        Configuration::load(arguments.config.as_deref(), arguments.profile.as_deref())?;
    let cancellation = CancellationToken::new();

    let backend = match (arguments.backend, configuration.backend()?) {
        (Some(address), configured) => Some(Backend {
            address,
            certificate: arguments
                .backend_certificate
                .or_else(|| configured.and_then(|configured| configured.certificate)),
        }),
        (None, Some(configured)) => Some(Backend {
            certificate: arguments.backend_certificate.or(configured.certificate),
            ..configured
        }),
        (None, None) => {
            anyhow::ensure!(
                arguments.backend_certificate.is_none(),
                "--backend-certificate needs --backend"
            );
            None
        }
    };
    let mut daemon: std::pin::Pin<Box<dyn Future<Output = Result<()>>>> = match backend {
        Some(backend) => {
            anyhow::ensure!(
                !arguments.no_web,
                "--no-web cannot be combined with a backend address"
            );
            Box::pin(netaudio_daemon::frontend::run(
                configuration,
                backend,
                arguments.port,
                cancellation.clone(),
            ))
        }
        None => {
            let web = !arguments.no_web && configuration.web()?;
            Box::pin(runtime::run(
                configuration,
                RuntimeOptions {
                    capture: arguments.capture,
                    dissect: arguments.dissect,
                    embedded: None,
                    interface: arguments.interface,
                    port: arguments.port,
                    web,
                },
                cancellation.clone(),
            ))
        }
    };

    tokio::select! {
        result = &mut daemon => result,
        signal = shutdown_signal() => {
            cancellation.cancel();
            let result = daemon.await;
            signal?;
            result
        }
    }
}

fn initialize_logging() -> Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let subscriber = tracing_subscriber::registry().with(filter);

    #[cfg(target_os = "linux")]
    {
        if std::env::var_os("JOURNAL_STREAM").is_some() {
            subscriber
                .with(tracing_journald::layer().context("connect structured journal logging")?)
                .try_init()?;
            return Ok(());
        }
    }

    subscriber
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
        .try_init()?;
    Ok(())
}

async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result.context("receive interrupt signal"),
            result = terminate.recv() => result.context("termination signal stream closed"),
        }
    }

    #[cfg(not(unix))]
    tokio::signal::ctrl_c()
        .await
        .context("receive interrupt signal")
}
