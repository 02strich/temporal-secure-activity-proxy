//! Runs a Temporal activity and Nexus worker as a child process that has no server access of its
//! own. The worker speaks the sdk-rust stdio protocol over its stdin and stdout. This proxy holds
//! the server connection, polls for tasks and dispatches them to the worker's open polls, keeps
//! the worker to the tasks it was given, and kills it when a task runs past its timeout.
//!
//! `docs/SPEC.md` describes the behavior.

mod codec;
mod config;
mod dispatch;
mod launcher;
mod server;
mod session;
mod tasks;
mod workflow_sessions;

use clap::Parser;
use config::{Config, Lifecycle};
use dispatch::Dispatcher;
use server::{Server, ServerOptions};
use session::{Ctx, End, Handover, ShutdownSignal};
use std::{path::PathBuf, process::ExitCode, sync::Arc, time::Duration};
use tasks::TaskKind;
use tokio::{sync::mpsc, task::JoinSet};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;
use workflow_sessions::{Job, Settings};

/// Wait before a pool worker is restarted. Doubles up to the maximum while it keeps failing.
const MIN_RESTART_DELAY: Duration = Duration::from_millis(500);
const MAX_RESTART_DELAY: Duration = Duration::from_secs(30);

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
    if config.sandbox.is_none() {
        warn!("Workers are not sandboxed: the config file has no [sandbox] section");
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
        shutdown: ShutdownSignal::default(),
    });
    tokio::spawn(watch_signals(ctx.clone()));

    let mut runners = JoinSet::new();
    match ctx.config.lifecycle {
        Lifecycle::Pool => {
            for _ in 0..ctx.config.pool_size() {
                runners.spawn(keep_running(ctx.clone()));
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

/// Takes one task at a time and runs a worker process for it, until shutdown.
async fn run_tasks(ctx: Arc<Ctx>, kind: TaskKind) {
    while !ctx.shutdown.is_requested() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        ctx.dispatcher.wait_for_task(kind, 0, &tx);
        // Only the dispatcher can still send, so this ends when it closes without a task.
        drop(tx);
        let Some((_, task)) = rx.recv().await else {
            return;
        };
        session::run_for_task(&ctx, task).await;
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
            session::run_assigned(&ctx, job.task, job.queue.as_mut(), job.room).await;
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

/// Keeps one place in the pool filled: runs one worker process after another until shutdown.
async fn keep_running(ctx: Arc<Ctx>) {
    let mut delay = MIN_RESTART_DELAY;
    // Workers that finish their tasks after another took their place.
    let mut replaced = JoinSet::new();
    let mut predecessor = None;
    loop {
        let started = tokio::time::Instant::now();
        let handover = Handover::default();
        let mut worker = JoinSet::new();
        worker.spawn({
            let (ctx, handover) = (ctx.clone(), handover.clone());
            let predecessor = predecessor.clone();
            async move { session::run_pooled(&ctx, handover, predecessor).await }
        });
        let end = tokio::select! {
            end = worker.join_next() => end,
            _ = handover.due.cancelled() => {
                replaced.spawn(async move { worker.join_next().await });
                predecessor = Some(handover);
                delay = MIN_RESTART_DELAY;
                continue;
            }
        };
        if matches!(end, Some(Ok(End::ShutDown))) || ctx.shutdown.is_requested() {
            break;
        }
        // A worker that ran for a while gets restarted at once; one that keeps dying backs off.
        if started.elapsed() > Duration::from_secs(60) {
            delay = MIN_RESTART_DELAY;
        }
        warn!(?delay, "Restarting the worker");
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = ctx.shutdown.requested() => break,
        }
        delay = (delay * 2).min(MAX_RESTART_DELAY);
    }
    replaced.join_all().await;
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
