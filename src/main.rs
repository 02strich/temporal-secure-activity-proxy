//! Runs a Temporal activity and Nexus worker as a child process that has no server access of its
//! own. The worker speaks the sdk-rust stdio protocol over its stdin and stdout. This proxy holds
//! the server connection, polls for tasks and dispatches them to the worker's open polls, keeps
//! the worker to the tasks it was given, and kills it when it is stuck in a task past its timeout.
//!
//! `docs/SPEC.md` describes the behavior.

mod codec;
mod config;
mod dispatch;
mod launcher;
mod pool;
mod server;
mod supervisor;
mod tasks;
mod workflow_sessions;

use clap::Parser;
use config::{Config, Lifecycle, SandboxConfig};
use dispatch::Dispatcher;
use server::{Server, ServerOptions};
use std::{path::PathBuf, process::ExitCode, sync::Arc};
use supervisor::{Ctx, Feed};
use tasks::TaskKind;
use tokio::{sync::mpsc, task::JoinSet};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;
use workflow_sessions::{Job, Settings};

#[derive(Parser, Debug)]
#[command(
    version,
    about = "Runs an untrusted Temporal activity/Nexus worker as a child process and dispatches tasks to it over stdio",
    after_help = "The server connection comes from the Temporal SDK environment configuration: TEMPORAL_* variables and temporal.toml."
)]
struct Args {
    /// Config file with the task queue and worker command.
    #[arg(long)]
    config: PathBuf,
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
    let config = Config::load(&args.config)?;
    let launcher = launcher::from_config(&config).await?;
    if matches!(config.sandbox, SandboxConfig::None {}) {
        warn!("Workers are not sandboxed: the config file says type = \"none\"");
    }
    let (server, mut namespace_info) = Server::connect(ServerOptions {
        task_queue: config.task_queue.clone(),
        deployment: config
            .deployment_name
            .clone()
            .zip(config.deployment_version.clone()),
        timeout_grace: config.timeout_grace,
    })
    .await?;

    // The worker drops its open polls when it drains, so it must not wait for them to complete.
    if let Some(caps) = namespace_info
        .namespace_info
        .as_mut()
        .and_then(|i| i.capabilities.as_mut())
    {
        caps.worker_poll_complete_on_shutdown = false;
    }

    info!(
        namespace = %server.namespace,
        task_queue = %server.task_queue,
        deployment = config.deployment_name,
        version = config.deployment_version,
        command = ?config.command,
        lifecycle = ?config.lifecycle,
        "Serving worker"
    );

    let dispatcher = Dispatcher::start(
        server.clone(),
        config.activities,
        config.nexus,
        config.max_concurrent_polls,
    );
    let ctx = Arc::new(Ctx {
        launcher,
        config,
        server,
        dispatcher,
        namespace_info,
        shutdown: Arc::default(),
    });
    tokio::spawn(watch_signals(ctx.clone()));

    let mut runners = JoinSet::new();
    match ctx.config.lifecycle {
        Lifecycle::Pool => {
            for _ in 0..ctx.config.pool_size() {
                runners.spawn(fill_place(ctx.clone()));
            }
        }
        Lifecycle::PerTask => {
            for (kind, enabled) in [
                (TaskKind::Activity, ctx.config.activities),
                (TaskKind::Nexus, ctx.config.nexus),
            ] {
                for _ in 0..if enabled {
                    ctx.config.max_concurrent_tasks()
                } else {
                    0
                } {
                    runners.spawn(run_tasks(ctx.clone(), kind));
                }
            }
        }
        Lifecycle::PerSession => {
            runners.spawn(run_sessions(ctx.clone()));
        }
    }
    ctx.shutdown.requested().await;
    ctx.dispatcher.close().await;
    runners.join_all().await;
    Ok(())
}

/// Keeps one place in the pool filled, until shutdown.
async fn fill_place(ctx: Arc<Ctx>) {
    let run_worker = |mut feed: Feed| {
        let ctx = ctx.clone();
        async move { supervisor::run(&ctx, None, None, &mut feed).await }
    };
    let startup_timeout = ctx.config.startup_timeout;
    pool::keep_running(&ctx.dispatcher, &ctx.shutdown, startup_timeout, run_worker).await;
}

/// Takes one task at a time and runs a worker process for it, until shutdown.
async fn run_tasks(ctx: Arc<Ctx>, kind: TaskKind) {
    while !ctx.shutdown.is_requested() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        ctx.dispatcher.request_task(kind, &tx);
        // Only the dispatcher can still send, so this ends when it closes without a task.
        drop(tx);
        let Some(task) = rx.recv().await else {
            return;
        };
        supervisor::run(&ctx, Some(task), None, &mut Feed::single()).await;
    }
}

/// Runs a worker process for each workflow ID that has tasks, until shutdown.
async fn run_sessions(ctx: Arc<Ctx>) {
    let kinds = [
        (TaskKind::Activity, ctx.config.activities),
        (TaskKind::Nexus, ctx.config.nexus),
    ];
    let config = &ctx.config;
    // The namespace by its id, because servers can have namespaces of the same name.
    let info = ctx.namespace_info.namespace_info.as_ref();
    let scope = format!(
        "{:?}",
        (
            info.map(|i| &i.id),
            &config.task_queue,
            &config.deployment_name,
            &config.deployment_version,
            &config.command,
            config.pass_env(),
        )
    );
    let settings = Settings {
        scope: Uuid::new_v5(&Uuid::nil(), scope.as_bytes()),
        namespace: ctx.server.namespace.clone(),
        kinds: kinds.iter().filter(|k| k.1).map(|k| k.0).collect(),
        max_sessions: config.max_sessions,
        max_polls: config.max_concurrent_polls,
        idle_timeout: config.session_idle_timeout,
    };
    let run_worker = |mut job: Job| {
        let ctx = ctx.clone();
        async move {
            let mut single = Feed::single();
            let feed = job.queue.as_mut().unwrap_or(&mut single);
            supervisor::run(&ctx, Some(job.task), job.room, feed).await;
            job.queue
        }
    };
    workflow_sessions::run(
        &ctx.dispatcher,
        settings,
        ctx.shutdown.requested(),
        run_worker,
    )
    .await;
}

async fn watch_signals(ctx: Arc<Ctx>) {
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
    info!("Shutting down: workers get the shutdown grace period to finish their tasks");
    ctx.shutdown.request();
    // A second signal skips the grace period.
    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
    }
    warn!("Second signal, exiting now");
    std::process::exit(130);
}
