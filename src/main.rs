//! Runs a Temporal activity and Nexus worker as a child process that has no network access of its
//! own. The worker speaks the sdk-rust stdio protocol over its stdin and stdout; this host holds
//! the server connection, forwards the worker's polls, heartbeats and responses, keeps it to the
//! tasks it was given, and kills it when a task runs past its timeout.

mod codec;
mod session;
mod tasks;

use anyhow::{Context, bail};
use clap::Parser;
use session::{Ctx, End};
use std::{process::ExitCode, time::Duration};
use temporalio_client::{ClientTlsOptions, Connection, ConnectionOptions, TlsOptions, Url, tonic};
use temporalio_common::protos::temporal::api::workflowservice::v1::DescribeNamespaceRequest;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    version,
    about = "Runs an untrusted Temporal activity/Nexus worker as a child process and proxies its server calls over stdio",
    after_help = "Example: temporal-secure-activity-proxy --task-queue untrusted -- python worker.py"
)]
struct Args {
    /// Temporal frontend address, host:port.
    #[arg(long, env = "TEMPORAL_ADDRESS", default_value = "localhost:7233")]
    address: String,
    #[arg(long, env = "TEMPORAL_NAMESPACE", default_value = "default")]
    namespace: String,
    #[arg(long, env = "TEMPORAL_TASK_QUEUE")]
    task_queue: String,
    /// API key. Turns on TLS.
    #[arg(long, env = "TEMPORAL_API_KEY", hide_env_values = true)]
    api_key: Option<String>,
    /// Connect with TLS.
    #[arg(long, env = "TEMPORAL_TLS")]
    tls: bool,
    #[arg(long, env = "TEMPORAL_TLS_CA_PATH")]
    tls_ca_path: Option<String>,
    /// Client certificate for mTLS. Needs --tls-key-path.
    #[arg(long, env = "TEMPORAL_TLS_CLIENT_CERT_PATH")]
    tls_cert_path: Option<String>,
    #[arg(long, env = "TEMPORAL_TLS_CLIENT_KEY_PATH")]
    tls_key_path: Option<String>,
    #[arg(long, env = "TEMPORAL_TLS_SERVER_NAME")]
    tls_server_name: Option<String>,
    /// Identity on every request the host makes for the worker. Default: <pid>@secure-activity-proxy.
    #[arg(long)]
    identity: Option<String>,
    /// Do not hand activity tasks to the worker.
    #[arg(long)]
    no_activities: bool,
    /// Do not hand Nexus tasks to the worker.
    #[arg(long)]
    no_nexus: bool,
    /// Time a task may run past its timeout before the host kills its worker.
    #[arg(long, default_value = "5s", value_parser = tasks::parse_cli_duration)]
    timeout_grace: Duration,
    /// Deadline for a Nexus task whose request carries no Request-Timeout header.
    #[arg(long, default_value = "60s", value_parser = tasks::parse_cli_duration)]
    nexus_default_timeout: Duration,
    /// Time the worker has to send Ready after it starts.
    #[arg(long, default_value = "30s", value_parser = tasks::parse_cli_duration)]
    startup_timeout: Duration,
    /// Time the worker has to finish its tasks and exit after SIGINT or SIGTERM.
    #[arg(long, default_value = "30s", value_parser = tasks::parse_cli_duration)]
    shutdown_grace: Duration,
    /// Longest wait between restarts of a worker that keeps failing.
    #[arg(long, default_value = "30s", value_parser = tasks::parse_cli_duration)]
    max_restart_delay: Duration,
    /// The worker command and its arguments.
    #[arg(last = true, required = true)]
    command: Vec<String>,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with_writer(std::io::stderr)
        .init();
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> anyhow::Result<()> {
    if args.no_activities && args.no_nexus {
        bail!("--no-activities and --no-nexus leave the worker nothing to do");
    }
    let identity = args
        .identity
        .clone()
        .unwrap_or_else(|| format!("{}@secure-activity-proxy", std::process::id()));
    let connection = connect(&args, &identity).await?;

    let mut namespace_info = connection
        .workflow_service()
        .describe_namespace(tonic::Request::new(DescribeNamespaceRequest {
            namespace: args.namespace.clone(),
            ..Default::default()
        }))
        .await
        .with_context(|| format!("describing namespace {:?}", args.namespace))?
        .into_inner();
    // The worker drops its open polls when it drains, so it must not wait for them to complete.
    if let Some(caps) = namespace_info
        .namespace_info
        .as_mut()
        .and_then(|i| i.capabilities.as_mut())
    {
        caps.worker_poll_complete_on_shutdown = false;
    }

    let ctx = Ctx {
        connection,
        namespace: args.namespace,
        task_queue: args.task_queue,
        identity,
        namespace_info,
        activities: !args.no_activities,
        nexus: !args.no_nexus,
        command: args.command,
        startup_timeout: args.startup_timeout,
        timeout_grace: args.timeout_grace,
        nexus_default_timeout: args.nexus_default_timeout,
        shutdown_grace: args.shutdown_grace,
    };
    info!(
        namespace = %ctx.namespace,
        task_queue = %ctx.task_queue,
        command = ?ctx.command,
        "Serving worker"
    );

    let shutdown = CancellationToken::new();
    tokio::spawn(watch_signals(shutdown.clone()));

    let min_delay = Duration::from_millis(500);
    let mut delay = min_delay;
    loop {
        let started = tokio::time::Instant::now();
        match session::run(&ctx, &shutdown).await {
            End::ShutDown => return Ok(()),
            End::Lost(_) if shutdown.is_cancelled() => return Ok(()),
            End::Lost(_) => {}
        }
        // A worker that ran for a while gets restarted at once; one that keeps dying backs off.
        if started.elapsed() > Duration::from_secs(60) {
            delay = min_delay;
        }
        warn!(?delay, "Restarting the worker");
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = shutdown.cancelled() => return Ok(()),
        }
        delay = (delay * 2).min(args.max_restart_delay);
    }
}

async fn connect(args: &Args, identity: &str) -> anyhow::Result<Connection> {
    let read = |p: &String| std::fs::read(p).with_context(|| format!("reading {p}"));
    let client_tls_options = match (&args.tls_cert_path, &args.tls_key_path) {
        (Some(cert), Some(key)) => Some(
            ClientTlsOptions::builder()
                .client_cert(read(cert)?)
                .client_private_key(read(key)?)
                .build(),
        ),
        (None, None) => None,
        _ => bail!("--tls-cert-path and --tls-key-path go together"),
    };
    let tls = args.tls
        || args.tls_ca_path.is_some()
        || client_tls_options.is_some()
        || args.tls_server_name.is_some();
    let tls_options = tls
        .then(|| -> anyhow::Result<TlsOptions> {
            Ok(TlsOptions::builder()
                .maybe_server_root_ca_cert(args.tls_ca_path.as_ref().map(read).transpose()?)
                .maybe_domain(args.tls_server_name.clone())
                .maybe_client_tls_options(client_tls_options)
                .build())
        })
        .transpose()?;
    let scheme = if tls || args.api_key.is_some() {
        "https"
    } else {
        "http"
    };
    let url = Url::parse(&format!("{scheme}://{}", args.address))
        .with_context(|| format!("invalid address {:?}", args.address))?;
    let options = ConnectionOptions::new(url)
        .identity(identity.to_string())
        .maybe_tls_options(tls_options)
        .maybe_api_key(args.api_key.clone())
        .build();
    Connection::connect(options)
        .await
        .with_context(|| format!("connecting to {}", args.address))
}

async fn watch_signals(shutdown: CancellationToken) {
    use tokio::signal::unix::{SignalKind, signal};
    let (Ok(mut term), Ok(mut int)) = (
        signal(SignalKind::terminate()),
        signal(SignalKind::interrupt()),
    ) else {
        error!("Could not install signal handlers");
        return;
    };
    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
    }
    info!("Shutting down: the worker gets the shutdown grace period to finish its tasks");
    shutdown.cancel();
    // A second signal skips the grace period.
    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
    }
    warn!("Second signal, exiting now");
    std::process::exit(130);
}
