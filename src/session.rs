//! One worker process: spawn it, shake hands, and serve its calls until it exits or is killed.

use crate::{
    codec::{read_frame, write_frame},
    tasks::{InFlight, InFlightMap, TaskKind, activity_lost, nexus_lost},
};
use std::{process::Stdio, time::Duration};
use temporalio_client::{Connection, tonic};
use temporalio_common::protos::{
    coresdk::stdio::{
        Call, Error as StdioError, Frame, Hello, Ready, Reply, Shutdown, call, frame, reply,
    },
    temporal::api::{
        enums::v1::TaskQueueKind, taskqueue::v1::TaskQueue,
        workflowservice::v1::DescribeNamespaceResponse,
    },
};
use tokio::{
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::mpsc,
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval, sleep_until, timeout},
};
use tokio_util::sync::CancellationToken;
use tonic::{Code, Status};
use tracing::{debug, error, info, warn};

/// The stdio protocol version this host speaks.
pub const PROTOCOL_VERSION: u32 = 1;

/// Everything a session needs that outlives one worker process.
pub struct Ctx {
    pub connection: Connection,
    pub namespace: String,
    pub task_queue: String,
    pub identity: String,
    pub namespace_info: DescribeNamespaceResponse,
    pub activities: bool,
    pub nexus: bool,
    pub command: Vec<String>,
    pub startup_timeout: Duration,
    pub timeout_grace: Duration,
    pub nexus_default_timeout: Duration,
    pub shutdown_grace: Duration,
}

/// How a session ended.
pub enum End {
    /// The host asked the worker to shut down and it is gone.
    ShutDown,
    /// The worker exited, broke the protocol or was killed. The supervisor starts a new one.
    Lost(String),
}

type CallResult = Result<reply::Result, Status>;

pub async fn run(ctx: &Ctx, shutdown: &CancellationToken) -> End {
    let mut child = match Command::new(&ctx.command[0])
        .args(&ctx.command[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        // Its own process group, so a Ctrl-C at the terminal reaches only the host, which then
        // drains the worker instead of losing its tasks.
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
    {
        Ok(c) => c,
        Err(e) => return End::Lost(format!("could not start {:?}: {e}", ctx.command[0])),
    };
    let pid = child.id().unwrap_or_default();
    info!(pid, "Started worker process");

    let (out_tx, out_rx) = mpsc::unbounded_channel();
    tokio::spawn(write_loop(child.stdin.take().expect("piped stdin"), out_rx));
    let (in_tx, in_rx) = mpsc::channel(64);
    tokio::spawn(read_loop(child.stdout.take().expect("piped stdout"), in_tx));

    let mut session = Session {
        ctx,
        child,
        out_tx: Some(out_tx),
        in_rx,
        input_open: true,
        inflight: InFlightMap::new(),
        polls: JoinSet::new(),
        calls: JoinSet::new(),
        reports: JoinSet::new(),
        held_polls: Vec::new(),
        drain_deadline: None,
    };
    let end = session.serve(shutdown).await;
    session.finish(&end).await;
    end
}

struct Session<'a> {
    ctx: &'a Ctx,
    child: Child,
    /// Dropping it closes the worker's stdin once queued frames are written.
    out_tx: Option<mpsc::UnboundedSender<Frame>>,
    in_rx: mpsc::Receiver<Frame>,
    input_open: bool,
    inflight: InFlightMap,
    /// Server polls on the worker's behalf. Each yields the worker's call id and a task.
    polls: JoinSet<(u64, CallResult)>,
    /// Heartbeats and responses forwarded to the server.
    calls: JoinSet<(u64, CallResult)>,
    /// Failures the host reports itself for tasks of a lost worker.
    reports: JoinSet<()>,
    /// Polls for a task kind this host does not serve, or that came in while draining. They
    /// stay open until the worker exits.
    held_polls: Vec<u64>,
    drain_deadline: Option<Instant>,
}

impl Session<'_> {
    async fn serve(&mut self, shutdown: &CancellationToken) -> End {
        if let Err(end) = self.handshake(shutdown).await {
            return end;
        }
        let mut tick = interval(Duration::from_millis(500));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                frame = self.in_rx.recv(), if self.input_open => match frame {
                    Some(frame) => {
                        if let Err(e) = self.on_frame(frame) {
                            return self.kill(&format!("protocol error: {e}")).await;
                        }
                    }
                    None => {
                        debug!("Worker output closed");
                        self.input_open = false;
                    }
                },
                Some(done) = self.polls.join_next(), if !self.polls.is_empty() => {
                    if let Ok((id, result)) = done {
                        self.on_poll_result(id, result);
                    }
                }
                Some(done) = self.calls.join_next(), if !self.calls.is_empty() => {
                    if let Ok((id, result)) = done {
                        self.reply(id, result);
                    }
                }
                _ = tick.tick() => {
                    let now = std::time::Instant::now();
                    let expired = self
                        .inflight
                        .iter()
                        .find_map(|(token, task)| task.expired(now).map(|why| (token.clone(), why)));
                    if let Some((token, why)) = expired {
                        let task = self.inflight.remove(&token).expect("present");
                        warn!(task = %task.label, "Task exceeded {why}, killing its worker");
                        return self.kill(&format!("{} exceeded {why}", task.label)).await;
                    }
                }
                _ = shutdown.cancelled(), if self.drain_deadline.is_none() => {
                    self.start_drain();
                }
                _ = sleep_until(self.drain_deadline.unwrap_or_else(Instant::now)),
                    if self.drain_deadline.is_some() =>
                {
                    warn!("Worker did not exit within the shutdown grace period, killing it");
                    let end = self.kill("it did not exit within the shutdown grace period").await;
                    return match end {
                        End::Lost(_) => End::ShutDown,
                        e => e,
                    };
                }
                status = self.child.wait() => {
                    let status = status.map(|s| s.to_string()).unwrap_or_else(|e| e.to_string());
                    // Serve whatever the worker wrote before it exited.
                    while let Ok(frame) = self.in_rx.try_recv() {
                        let _ = self.on_frame(frame);
                    }
                    if self.drain_deadline.is_some() {
                        info!(%status, "Worker exited after shutdown");
                        self.fail_inflight("it exited during shutdown");
                        return End::ShutDown;
                    }
                    let reason = format!("it exited unexpectedly ({status})");
                    self.fail_inflight(&reason);
                    return End::Lost(reason);
                }
            }
        }
    }

    async fn handshake(&mut self, shutdown: &CancellationToken) -> Result<(), End> {
        self.send(frame::Kind::Hello(Hello {
            protocol_version: PROTOCOL_VERSION,
            namespace: self.ctx.namespace.clone(),
            task_queue: self.ctx.task_queue.clone(),
            identity: self.ctx.identity.clone(),
            namespace_info: Some(self.ctx.namespace_info.clone()),
            capabilities: vec![],
        }));
        let ready = tokio::select! {
            r = timeout(self.ctx.startup_timeout, wait_ready(&mut self.in_rx)) => r,
            _ = shutdown.cancelled() => {
                let _ = self.kill("the host shut down during the handshake").await;
                return Err(End::ShutDown);
            }
        };
        let ready = match ready {
            Ok(Some(ready)) => ready,
            Ok(None) => return Err(self.kill("it closed its output before sending Ready").await),
            Err(_) => return Err(self.kill("it did not send Ready in time").await),
        };
        if ready.protocol_version != PROTOCOL_VERSION {
            let reason = format!(
                "it speaks protocol version {}, the host speaks {PROTOCOL_VERSION}",
                ready.protocol_version
            );
            return Err(self.kill(&reason).await);
        }
        info!(
            sdk = %ready.sdk_name,
            sdk_version = %ready.sdk_version,
            "Worker is ready"
        );
        Ok(())
    }

    fn on_frame(&mut self, frame: Frame) -> Result<(), String> {
        match frame.kind {
            Some(frame::Kind::Call(call)) => {
                self.on_call(call);
                Ok(())
            }
            Some(frame::Kind::Ready(_)) => Err("a second Ready".to_string()),
            Some(frame::Kind::Hello(_) | frame::Kind::Reply(_) | frame::Kind::Shutdown(_)) => {
                Err("a frame only the host may send".to_string())
            }
            None => Err("an empty frame".to_string()),
        }
    }

    fn on_call(&mut self, call: Call) {
        let Call { id, request } = call;
        let ctx = self.ctx;
        let svc = || ctx.connection.workflow_service();
        let Some(request) = request else {
            // A call this host cannot decode: a newer worker using an optional call.
            self.reply(
                id,
                Err(Status::unimplemented(
                    "this host does not support that call",
                )),
            );
            return;
        };
        match request {
            call::Request::PollActivityTask(mut req) => {
                if !ctx.activities || self.drain_deadline.is_some() {
                    self.held_polls.push(id);
                    return;
                }
                req.namespace = ctx.namespace.clone();
                req.identity = ctx.identity.clone();
                req.task_queue = Some(self.task_queue());
                let mut svc = svc();
                self.polls.spawn(async move {
                    loop {
                        match svc
                            .poll_activity_task_queue(tonic::Request::new(req.clone()))
                            .await
                        {
                            Ok(r) if r.get_ref().task_token.is_empty() => continue,
                            Ok(r) => {
                                return (id, Ok(reply::Result::PollActivityTask(r.into_inner())));
                            }
                            Err(e) => return (id, Err(e)),
                        }
                    }
                });
            }
            call::Request::PollNexusTask(mut req) => {
                if !ctx.nexus || self.drain_deadline.is_some() {
                    self.held_polls.push(id);
                    return;
                }
                req.namespace = ctx.namespace.clone();
                req.identity = ctx.identity.clone();
                req.task_queue = Some(self.task_queue());
                let mut svc = svc();
                self.polls.spawn(async move {
                    loop {
                        match svc
                            .poll_nexus_task_queue(tonic::Request::new(req.clone()))
                            .await
                        {
                            Ok(r) if r.get_ref().task_token.is_empty() => continue,
                            Ok(r) => return (id, Ok(reply::Result::PollNexusTask(r.into_inner()))),
                            Err(e) => return (id, Err(e)),
                        }
                    }
                });
            }
            call::Request::RecordActivityTaskHeartbeat(mut req) => {
                match self.inflight.get_mut(&req.task_token) {
                    Some(task) if task.kind == TaskKind::Activity => task.heartbeat(),
                    _ => return self.reply(id, Err(unknown_token())),
                }
                req.namespace = ctx.namespace.clone();
                req.identity = ctx.identity.clone();
                let mut svc = svc();
                self.calls.spawn(async move {
                    let r = svc
                        .record_activity_task_heartbeat(tonic::Request::new(req))
                        .await;
                    (
                        id,
                        r.map(|r| reply::Result::RecordActivityTaskHeartbeat(r.into_inner())),
                    )
                });
            }
            call::Request::RespondActivityTaskCompleted(mut req) => {
                if !self.take(&req.task_token, TaskKind::Activity) {
                    return self.reply(id, Err(unknown_token()));
                }
                req.namespace = ctx.namespace.clone();
                req.identity = ctx.identity.clone();
                let mut svc = svc();
                self.calls.spawn(async move {
                    let r = svc
                        .respond_activity_task_completed(tonic::Request::new(req))
                        .await;
                    (
                        id,
                        r.map(|r| reply::Result::RespondActivityTaskCompleted(r.into_inner())),
                    )
                });
            }
            call::Request::RespondActivityTaskFailed(mut req) => {
                if !self.take(&req.task_token, TaskKind::Activity) {
                    return self.reply(id, Err(unknown_token()));
                }
                req.namespace = ctx.namespace.clone();
                req.identity = ctx.identity.clone();
                let mut svc = svc();
                self.calls.spawn(async move {
                    let r = svc
                        .respond_activity_task_failed(tonic::Request::new(req))
                        .await;
                    (
                        id,
                        r.map(|r| reply::Result::RespondActivityTaskFailed(r.into_inner())),
                    )
                });
            }
            call::Request::RespondActivityTaskCanceled(mut req) => {
                if !self.take(&req.task_token, TaskKind::Activity) {
                    return self.reply(id, Err(unknown_token()));
                }
                req.namespace = ctx.namespace.clone();
                req.identity = ctx.identity.clone();
                let mut svc = svc();
                self.calls.spawn(async move {
                    let r = svc
                        .respond_activity_task_canceled(tonic::Request::new(req))
                        .await;
                    (
                        id,
                        r.map(|r| reply::Result::RespondActivityTaskCanceled(r.into_inner())),
                    )
                });
            }
            call::Request::RespondNexusTaskCompleted(mut req) => {
                if !self.take(&req.task_token, TaskKind::Nexus) {
                    return self.reply(id, Err(unknown_token()));
                }
                req.namespace = ctx.namespace.clone();
                req.identity = ctx.identity.clone();
                let mut svc = svc();
                self.calls.spawn(async move {
                    let r = svc
                        .respond_nexus_task_completed(tonic::Request::new(req))
                        .await;
                    (
                        id,
                        r.map(|r| reply::Result::RespondNexusTaskCompleted(r.into_inner())),
                    )
                });
            }
            call::Request::RespondNexusTaskFailed(mut req) => {
                if !self.take(&req.task_token, TaskKind::Nexus) {
                    return self.reply(id, Err(unknown_token()));
                }
                req.namespace = ctx.namespace.clone();
                req.identity = ctx.identity.clone();
                let mut svc = svc();
                self.calls.spawn(async move {
                    let r = svc
                        .respond_nexus_task_failed(tonic::Request::new(req))
                        .await;
                    (
                        id,
                        r.map(|r| reply::Result::RespondNexusTaskFailed(r.into_inner())),
                    )
                });
            }
        }
    }

    fn on_poll_result(&mut self, id: u64, result: CallResult) {
        match &result {
            Ok(reply::Result::PollActivityTask(task)) => {
                let entry = InFlight::activity(task, self.ctx.timeout_grace);
                debug!(task = %entry.label, "Handing task to worker");
                self.inflight.insert(task.task_token.clone(), entry);
            }
            Ok(reply::Result::PollNexusTask(task)) => {
                let entry =
                    InFlight::nexus(task, self.ctx.nexus_default_timeout, self.ctx.timeout_grace);
                debug!(task = %entry.label, "Handing task to worker");
                self.inflight.insert(task.task_token.clone(), entry);
            }
            _ => {}
        }
        self.reply(id, result);
    }

    /// Removes a task the worker is reporting, if it holds a task of that kind with that token.
    fn take(&mut self, token: &[u8], kind: TaskKind) -> bool {
        match self.inflight.get(token) {
            Some(task) if task.kind == kind => {
                self.inflight.remove(token);
                true
            }
            _ => false,
        }
    }

    fn task_queue(&self) -> TaskQueue {
        TaskQueue {
            name: self.ctx.task_queue.clone(),
            kind: TaskQueueKind::Normal as i32,
            normal_name: String::new(),
        }
    }

    fn start_drain(&mut self) {
        info!(
            in_flight = self.inflight.len(),
            "Asking the worker to finish its tasks and exit"
        );
        // The worker drops its open polls when it drains, so nothing is waiting for these.
        self.polls.abort_all();
        self.send(frame::Kind::Shutdown(Shutdown {}));
        self.drain_deadline = Some(Instant::now() + self.ctx.shutdown_grace);
    }

    fn send(&self, kind: frame::Kind) {
        if let Some(tx) = &self.out_tx {
            let _ = tx.send(Frame { kind: Some(kind) });
        }
    }

    fn reply(&self, id: u64, result: CallResult) {
        let result = result.unwrap_or_else(|status| {
            reply::Result::Error(StdioError {
                code: status.code() as i32,
                message: status.message().to_string(),
            })
        });
        self.send(frame::Kind::Reply(Reply {
            id,
            result: Some(result),
        }));
    }

    /// Kills the worker and reports its other tasks to the server as retryable failures.
    async fn kill(&mut self, reason: &str) -> End {
        self.out_tx = None;
        if let Err(e) = self.child.kill().await {
            error!(error = %e, "Could not kill the worker process");
        }
        self.fail_inflight(reason);
        End::Lost(format!("killed because {reason}"))
    }

    fn fail_inflight(&mut self, reason: &str) {
        let ctx = self.ctx;
        for (token, task) in self.inflight.drain() {
            warn!(task = %task.label, "Reporting the task as failed: {reason}");
            let mut svc = ctx.connection.workflow_service();
            let (ns, identity, reason) = (
                ctx.namespace.clone(),
                ctx.identity.clone(),
                reason.to_string(),
            );
            self.reports.spawn(async move {
                let result = match task.kind {
                    TaskKind::Activity => svc
                        .respond_activity_task_failed(tonic::Request::new(activity_lost(
                            &ns, &identity, token, &reason,
                        )))
                        .await
                        .map(|_| ()),
                    TaskKind::Nexus => svc
                        .respond_nexus_task_failed(tonic::Request::new(nexus_lost(
                            &ns, &identity, token, &reason,
                        )))
                        .await
                        .map(|_| ()),
                };
                if let Err(e) = result
                    && e.code() != Code::NotFound
                {
                    warn!(error = %e, task = %task.label, "Could not report the task as failed");
                }
            });
        }
    }

    /// Stops polling for this worker and lets responses already on their way to the server land.
    async fn finish(&mut self, end: &End) {
        self.out_tx = None;
        self.polls.abort_all();
        if let End::Lost(reason) = end {
            warn!("Worker process lost: {reason}");
        }
        if !self.held_polls.is_empty() {
            debug!(count = self.held_polls.len(), "Dropping held polls");
        }
        let pending = async {
            while self.calls.join_next().await.is_some() {}
            while self.reports.join_next().await.is_some() {}
        };
        if timeout(Duration::from_secs(30), pending).await.is_err() {
            warn!("Gave up waiting for responses to reach the server");
        }
    }
}

fn unknown_token() -> Status {
    Status::not_found("this worker holds no such task")
}

async fn wait_ready(in_rx: &mut mpsc::Receiver<Frame>) -> Option<Ready> {
    loop {
        match in_rx.recv().await?.kind {
            Some(frame::Kind::Ready(ready)) => return Some(ready),
            other => warn!(?other, "Ignoring a frame the worker sent before Ready"),
        }
    }
}

async fn read_loop(mut stdout: ChildStdout, tx: mpsc::Sender<Frame>) {
    loop {
        match read_frame(&mut stdout).await {
            Ok(Some(frame)) => {
                if tx.send(frame).await.is_err() {
                    return;
                }
            }
            Ok(None) => return,
            Err(e) => {
                error!(error = %e, "Could not read from the worker");
                return;
            }
        }
    }
}

async fn write_loop(mut stdin: ChildStdin, mut rx: mpsc::UnboundedReceiver<Frame>) {
    while let Some(frame) = rx.recv().await {
        if let Err(e) = write_frame(&mut stdin, &frame).await {
            debug!(error = %e, "Could not write to the worker");
            return;
        }
    }
}
