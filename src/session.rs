//! One worker process: start it, shake hands, and serve its calls until it exits or is killed.

use crate::{
    codec::{read_frame, write_frame},
    config::Config,
    dispatch::{Dispatcher, Response, Task, TaskReceiver, TaskSender},
    launcher::{Launched, Launcher, RunningWorker},
    server::Server,
    tasks::{InFlight, InFlightMap, TaskKind},
};
use std::{
    collections::VecDeque,
    sync::{Arc, OnceLock},
    time::{Duration, Instant as StdInstant},
};
use temporalio_client::tonic::Status;
use temporalio_common::protos::{
    coresdk::stdio::{
        Call, Error as StdioError, Frame, Hello, Ready, Reply, Shutdown, call, frame, reply,
    },
    temporal::api::workflowservice::v1::DescribeNamespaceResponse,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::mpsc,
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval, sleep, sleep_until, timeout, timeout_at},
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, error, info, info_span, warn};
use uuid::Uuid;

/// The stdio protocol version this host speaks.
pub const PROTOCOL_VERSION: u32 = 1;

/// Time to kill a worker that does not exit when it is replaced, before it ends anyway.
const RETIRE_MARGIN: Duration = Duration::from_secs(10);
/// Time for a new worker to open its polls before the one it replaces stops getting tasks. Without
/// an open worker poll, the proxy would have to give back what its server polls return.
const HANDOVER_TIME: Duration = Duration::from_secs(1);

/// A worker gets no more tasks from this long before one it has times out. The time is for the
/// server to count from a bit earlier than the proxy.
const HOLD_MARGIN: Duration = Duration::from_millis(500);

/// How a pool worker that cannot run for much longer is replaced without a gap.
#[derive(Clone, Default)]
pub struct Handover {
    /// Set when it is time to start the next worker.
    pub due: CancellationToken,
    /// Set when the next worker is ready.
    successor_ready: CancellationToken,
}

/// Tasks for a worker that serves one workflow ID.
pub struct MoreTasks {
    /// Stands for the workflow ID. The same in every proxy that serves the same workers.
    pub session: Uuid,
    /// Ends when no more tasks will come. The worker then finishes those it has and exits.
    pub tasks: mpsc::UnboundedReceiver<Task>,
    /// How many tasks the worker took so far, the one it was started for included.
    pub taken: u64,
    /// Is told `taken` whenever the worker has finished all of them.
    pub idle: Box<dyn Fn(u64) + Send>,
    /// Set when the worker has to make room for another. Only while it has no task.
    pub evicted: CancellationToken,
    pub ended: bool,
}

/// Everything a session needs that outlives one worker process.
pub struct Ctx {
    pub config: Config,
    pub server: Server,
    pub dispatcher: Arc<Dispatcher<Server>>,
    pub launcher: Arc<dyn Launcher>,
    pub namespace_info: DescribeNamespaceResponse,
    pub shutdown: ShutdownSignal,
}

/// The proxy's own shutdown. The grace period runs from the signal for every worker.
#[derive(Default)]
pub struct ShutdownSignal {
    requested: CancellationToken,
    requested_at: OnceLock<Instant>,
}

impl ShutdownSignal {
    pub fn request(&self) {
        self.requested_at.get_or_init(Instant::now);
        self.requested.cancel();
    }

    pub fn is_requested(&self) -> bool {
        self.requested.is_cancelled()
    }

    /// Waits for the signal and returns when it came.
    pub async fn requested(&self) -> Instant {
        self.requested.cancelled().await;
        *self.requested_at.get().expect("set before the signal")
    }
}

/// How a session ended.
pub enum End {
    /// The host asked the worker to shut down and it is gone.
    ShutDown,
    /// The worker exited, broke the protocol or was killed.
    Lost(String),
}

type CallResult = Result<reply::Result, Status>;

/// Runs a pool worker, which gets tasks as the dispatcher has them until it exits. It may take over
/// from a `predecessor`.
pub async fn run_pooled(ctx: &Ctx, handover: Handover, predecessor: Option<Handover>) -> End {
    let limit = StartLimit {
        ready_by: Instant::now() + ctx.config.startup_timeout,
        // It has no task yet, so there is no reason to wait for it.
        grace: Duration::ZERO,
    };
    match start(ctx, &limit, None, None, None).await {
        Ok((mut session, id)) => {
            session.handover = handover;
            session.predecessor = predecessor;
            let span = info_span!("worker", id);
            session.run(limit).instrument(span).await
        }
        Err(end) => {
            if let End::Lost(reason) = &end {
                warn!("Worker process lost: {reason}");
            }
            end
        }
    }
}

/// Runs a worker for one task and returns once the process is gone.
pub async fn run_for_task(ctx: &Ctx, task: Task) {
    run_assigned(ctx, task, None, None).await;
}

/// Runs a worker for `task` and, if there is a `queue`, those that come through it. Returns once
/// the process is gone. Tasks that are left in the queue then were not touched. The worker is
/// started once `room` is set.
pub async fn run_assigned(
    ctx: &Ctx,
    task: Task,
    queue: Option<&mut MoreTasks>,
    room: Option<CancellationToken>,
) {
    let token = task.response.token().to_vec();
    let ready_by = Instant::now() + ctx.config.startup_timeout;
    let limit = StartLimit {
        // Starting the worker counts against the task's deadline.
        ready_by: task
            .inflight
            .next_deadline()
            .map_or(ready_by, |d| ready_by.min(d.into())),
        grace: ctx.config.shutdown_grace,
    };
    let run_limit = match &queue {
        // Nobody knows how long tasks will come.
        Some(_) => None,
        // After its task, the worker still has time to exit.
        None => task
            .inflight
            .time_left()
            .map(|left| left + ctx.config.shutdown_grace),
    };
    let shared = queue.as_ref().map(|queue| queue.session);
    match start(ctx, &limit, run_limit, room, shared).await {
        Ok((mut session, id)) => {
            session.inflight.insert(token, task.inflight);
            session.assignment = Some(Assignment {
                undelivered: VecDeque::from([task.response]),
                polls: VecDeque::new(),
                queue,
            });
            let span = info_span!("worker", id);
            session.run(limit).instrument(span).await;
        }
        Err(end) => {
            let reason = match end {
                End::Lost(reason) => reason,
                End::ShutDown => "the proxy shut down before it started".to_string(),
            };
            ctx.server.report_lost(token, task.inflight, &reason).await;
        }
    }
}

/// How long a worker has from its launch until it is ready.
struct StartLimit {
    ready_by: Instant,
    /// Time it still gets when the proxy shuts down.
    grace: Duration,
}

enum NotReady {
    Late,
    ShutDown,
}

impl StartLimit {
    async fn apply<T>(&self, ctx: &Ctx, step: impl Future<Output = T>) -> Result<T, NotReady> {
        let shut_down = async { sleep_until(ctx.shutdown.requested().await + self.grace).await };
        tokio::select! {
            r = timeout_at(self.ready_by, step) => r.map_err(|_| NotReady::Late),
            _ = shut_down => Err(NotReady::ShutDown),
        }
    }
}

/// Launches a worker that may run for `run_limit`, once `room` is set if there is one. Workers of
/// other proxies that belong to the same session, `shared`, can be in the same sandbox. Returns the
/// worker's session and the id to log it under.
async fn start<'a>(
    ctx: &'a Ctx,
    limit: &StartLimit,
    run_limit: Option<Duration>,
    room: Option<CancellationToken>,
    shared: Option<Uuid>,
) -> Result<(Session<'a>, String), End> {
    let launch = async {
        if let Some(room) = room {
            room.cancelled().await;
        }
        ctx.launcher.launch(run_limit, shared).await
    };
    let Launched {
        id,
        input,
        output,
        worker,
        ends_at,
    } = match limit.apply(ctx, launch).await {
        Ok(Ok(launched)) => launched,
        Ok(Err(e)) => return Err(End::Lost(format!("{e:#}"))),
        Err(NotReady::Late) => return Err(End::Lost("it did not start in time".to_string())),
        Err(NotReady::ShutDown) => return Err(End::ShutDown),
    };
    info!(id, "Started worker process");

    let (out_tx, out_rx) = mpsc::unbounded_channel();
    tokio::spawn(write_loop(input, out_rx));
    let (in_tx, in_rx) = mpsc::channel(64);
    tokio::spawn(read_loop(output, in_tx));

    let (tasks_tx, tasks_rx) = mpsc::unbounded_channel();

    let session = Session {
        ctx,
        worker,
        out_tx: Some(out_tx),
        in_rx,
        input_open: true,
        inflight: InFlightMap::new(),
        assignment: None,
        tasks_tx,
        tasks_rx,
        closing: JoinSet::new(),
        calls: JoinSet::new(),
        reports: JoinSet::new(),
        told_to_exit: false,
        // A worker with a task was started where it has enough time for that.
        retire_at: ends_at
            .filter(|_| run_limit.is_none())
            .map(|end| end - ctx.config.shutdown_grace - RETIRE_MARGIN),
        retiring: false,
        handover: Handover::default(),
        predecessor: None,
        drain_deadline: None,
    };
    Ok((session, id))
}

/// What a worker is there for that does not serve the dispatcher.
struct Assignment<'a> {
    /// Tasks the worker has not polled for yet.
    undelivered: VecDeque<Response>,
    /// Polls of the worker that wait for a task.
    polls: VecDeque<(u64, TaskKind)>,
    /// Brings more tasks. Without it, the worker runs for a single one.
    queue: Option<&'a mut MoreTasks>,
}

impl Assignment<'_> {
    /// The next poll that can be answered, with its answer.
    fn next_delivery(&mut self) -> Option<(u64, Response)> {
        let (poll, task) = self
            .polls
            .iter()
            .enumerate()
            .find_map(|(poll, (_, kind))| {
                let task = self.undelivered.iter().position(|r| r.kind() == *kind)?;
                Some((poll, task))
            })?;
        let (id, _) = self.polls.remove(poll)?;
        Some((id, self.undelivered.remove(task)?))
    }
}

/// The next task from the queue of an assignment. `None` when it ended. Waits forever if there is
/// none to wait for, and from `hold_at` on.
async fn next_queued(
    assignment: &mut Option<Assignment<'_>>,
    hold_at: Option<Instant>,
) -> Option<Task> {
    let Some(queue) = assignment.as_mut().and_then(|a| a.queue.as_mut()) else {
        return std::future::pending().await;
    };
    tokio::select! {
        biased;
        _ = sleep_until(hold_at.unwrap_or_else(Instant::now)), if hold_at.is_some() => {}
        task = queue.tasks.recv(), if !queue.ended => return task,
        else => {}
    }
    std::future::pending().await
}

struct Session<'a> {
    ctx: &'a Ctx,
    worker: Box<dyn RunningWorker>,
    /// Dropping it closes the worker's input once queued frames are written.
    out_tx: Option<mpsc::UnboundedSender<Frame>>,
    in_rx: mpsc::Receiver<Frame>,
    input_open: bool,
    inflight: InFlightMap,
    /// Set if the worker runs for certain tasks instead of serving the dispatcher.
    assignment: Option<Assignment<'a>>,
    /// Given to the dispatcher with each poll of this worker.
    tasks_tx: TaskSender,
    tasks_rx: TaskReceiver,
    /// Set while the dispatcher closes, before the worker is told to shut down.
    closing: JoinSet<()>,
    /// Heartbeats and responses forwarded to the server.
    calls: JoinSet<(u64, CallResult)>,
    /// Failures the host reports itself for tasks of a lost worker.
    reports: JoinSet<()>,
    told_to_exit: bool,
    /// When the worker has to stop getting tasks, because it cannot run for much longer. That
    /// happens earlier if another worker is ready to take over.
    retire_at: Option<Instant>,
    retiring: bool,
    handover: Handover,
    predecessor: Option<Handover>,
    drain_deadline: Option<Instant>,
}

impl Session<'_> {
    async fn run(mut self, limit: StartLimit) -> End {
        let end = self.serve(limit).await;
        self.finish(&end).await;
        end
    }

    async fn serve(&mut self, limit: StartLimit) -> End {
        if let Err(end) = self.handshake(limit).await {
            return end;
        }
        if let Some(predecessor) = &self.predecessor {
            predecessor.successor_ready.cancel();
        }
        let ctx = self.ctx;
        let handover = self.handover.clone();
        // Only a pool needs another worker before there is a task for it.
        let handover_at = self
            .retire_at
            .filter(|_| self.assignment.is_none())
            .map(|at| at - ctx.config.startup_timeout);
        let evicted = self
            .assignment
            .as_ref()
            .and_then(|a| a.queue.as_ref())
            .map(|queue| queue.evicted.clone())
            .unwrap_or_default();
        let taken_over = async {
            handover.successor_ready.cancelled().await;
            sleep(HANDOVER_TIME).await;
        };
        tokio::pin!(taken_over);
        let mut tick = interval(Duration::from_millis(500));
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let hold_at = self.hold_at();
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
                Some((id, task)) = self.tasks_rx.recv() => self.on_task(id, task),
                // What still comes when the worker is about to exit stays in the queue.
                task = next_queued(&mut self.assignment, hold_at), if !self.told_to_exit => {
                    self.on_queued(task);
                }
                _ = evicted.cancelled() => {
                    info!("Ending the worker to make room for another");
                    let _ = self.kill("another worker needs its place").await;
                    return End::ShutDown;
                }
                Some(_) = self.closing.join_next(), if !self.closing.is_empty() => {
                    self.shut_down_worker();
                }
                Some(done) = self.calls.join_next(), if !self.calls.is_empty() => {
                    if let Ok((id, result)) = done {
                        self.reply(id, result);
                    }
                    self.check_assignment();
                }
                _ = tick.tick() => {
                    let now = StdInstant::now();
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
                at = ctx.shutdown.requested(), if self.drain_deadline.is_none() => {
                    self.drain_deadline = Some(at + ctx.config.shutdown_grace);
                    // A worker with an assignment is told to exit once that is done, as always.
                    if self.assignment.is_none() {
                        self.finish_polls();
                    }
                }
                _ = sleep_until(handover_at.unwrap_or_else(Instant::now)),
                    if handover_at.is_some() && !handover.due.is_cancelled() =>
                {
                    info!("Starting another worker, because the place this one runs in ends soon");
                    handover.due.cancel();
                }
                _ = &mut taken_over, if !self.retiring && self.drain_deadline.is_none() => {
                    self.retire();
                }
                _ = sleep_until(self.retire_at.unwrap_or_else(Instant::now)),
                    if self.retire_at.is_some() && self.drain_deadline.is_none() =>
                {
                    self.retire();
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
                status = self.worker.wait() => {
                    let status = status.map(|s| s.to_string()).unwrap_or_else(|e| e.to_string());
                    // Serve whatever the worker wrote before it exited.
                    while let Ok(frame) = self.in_rx.try_recv() {
                        let _ = self.on_frame(frame);
                    }
                    if self.drain_deadline.is_some() {
                        info!(%status, "Worker exited");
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

    async fn handshake(&mut self, limit: StartLimit) -> Result<(), End> {
        self.send(frame::Kind::Hello(Hello {
            protocol_version: PROTOCOL_VERSION,
            namespace: self.ctx.server.namespace.clone(),
            task_queue: self.ctx.server.task_queue.clone(),
            identity: self.ctx.server.identity.clone(),
            namespace_info: Some(self.ctx.namespace_info.clone()),
            capabilities: vec![],
        }));
        let ready = match limit.apply(self.ctx, wait_ready(&mut self.in_rx)).await {
            Ok(Some(ready)) => ready,
            Ok(None) => return Err(self.kill("it closed its output before sending Ready").await),
            Err(NotReady::Late) => return Err(self.kill("it did not send Ready in time").await),
            Err(NotReady::ShutDown) => {
                let _ = self.kill("the host shut down during the handshake").await;
                return Err(End::ShutDown);
            }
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
        let server = self.ctx.server.clone();
        match request {
            // What the worker put into a poll is ignored: the proxy polls with its own settings.
            call::Request::PollActivityTask(_) => self.on_poll(id, TaskKind::Activity),
            call::Request::PollNexusTask(_) => self.on_poll(id, TaskKind::Nexus),
            call::Request::RecordActivityTaskHeartbeat(req) => {
                let resource_id = match self.inflight.get_mut(&req.task_token) {
                    Some(task) if task.kind == TaskKind::Activity => {
                        task.heartbeat();
                        task.resource_id.clone()
                    }
                    _ => return self.reply(id, Err(unknown_token())),
                };
                self.calls.spawn(async move {
                    let task = (req.task_token.clone(), resource_id);
                    let r = server.heartbeat(task, req).await;
                    (id, r.map(reply::Result::RecordActivityTaskHeartbeat))
                });
            }
            call::Request::RespondActivityTaskCompleted(req) => {
                let Some(task) = self.take(&req.task_token, TaskKind::Activity) else {
                    return self.reply(id, Err(unknown_token()));
                };
                self.calls.spawn(async move {
                    let r = server.complete_activity(task, req).await;
                    (id, r.map(reply::Result::RespondActivityTaskCompleted))
                });
            }
            call::Request::RespondActivityTaskFailed(req) => {
                let Some(task) = self.take(&req.task_token, TaskKind::Activity) else {
                    return self.reply(id, Err(unknown_token()));
                };
                self.calls.spawn(async move {
                    let r = server.fail_activity(task, req).await;
                    (id, r.map(reply::Result::RespondActivityTaskFailed))
                });
            }
            call::Request::RespondActivityTaskCanceled(req) => {
                let Some(task) = self.take(&req.task_token, TaskKind::Activity) else {
                    return self.reply(id, Err(unknown_token()));
                };
                self.calls.spawn(async move {
                    let r = server.cancel_activity(task, req).await;
                    (id, r.map(reply::Result::RespondActivityTaskCanceled))
                });
            }
            call::Request::RespondNexusTaskCompleted(req) => {
                let Some(task) = self.take(&req.task_token, TaskKind::Nexus) else {
                    return self.reply(id, Err(unknown_token()));
                };
                self.calls.spawn(async move {
                    let r = server.complete_nexus(task, req).await;
                    (id, r.map(reply::Result::RespondNexusTaskCompleted))
                });
            }
            call::Request::RespondNexusTaskFailed(req) => {
                let Some(task) = self.take(&req.task_token, TaskKind::Nexus) else {
                    return self.reply(id, Err(unknown_token()));
                };
                self.calls.spawn(async move {
                    let r = server.fail_nexus(task, req).await;
                    (id, r.map(reply::Result::RespondNexusTaskFailed))
                });
            }
        }
    }

    fn on_poll(&mut self, id: u64, kind: TaskKind) {
        if self.retiring {
            return; // As with every poll nobody has a task for, the worker drops it when it exits.
        }
        match &mut self.assignment {
            None => self.ctx.dispatcher.wait_for_task(kind, id, &self.tasks_tx),
            // Polls without a task stay open until the worker exits.
            Some(assignment) => {
                assignment.polls.push_back((id, kind));
                self.deliver();
            }
        }
    }

    /// From when on the worker gets no tasks from its queue, because one it has is out of time. If
    /// that does not end within the grace period the worker is killed, with all its tasks.
    fn hold_at(&self) -> Option<Instant> {
        let deadline = self.inflight.values().filter_map(InFlight::next_deadline);
        let early = self.ctx.config.timeout_grace + HOLD_MARGIN;
        let now = Instant::now();
        deadline
            .min()
            .map(|d| Instant::from(d).checked_sub(early).unwrap_or(now))
    }

    /// Answers polls of a worker that has an assignment, as far as there are tasks.
    fn deliver(&mut self) {
        while let Some((id, response)) =
            self.assignment.as_mut().and_then(Assignment::next_delivery)
        {
            self.hand_over(id, response);
        }
    }

    /// Takes a task from the queue of the assignment, or learns that it ended.
    fn on_queued(&mut self, task: Option<Task>) {
        let Some(assignment) = &mut self.assignment else {
            return;
        };
        let Some(queue) = &mut assignment.queue else {
            return;
        };
        match task {
            Some(task) => {
                queue.taken += 1;
                if task.is_expired() {
                    // It would only get the worker killed.
                    warn!(task = %task.inflight.label, "Dropping a task that timed out while it waited");
                    return self.check_assignment();
                }
                self.inflight
                    .insert(task.response.token().to_vec(), task.inflight);
                assignment.undelivered.push_back(task.response);
                self.deliver();
            }
            None => {
                queue.ended = true;
                self.check_assignment();
            }
        }
    }

    /// Once the worker has finished its tasks, tells it to exit unless more can come.
    fn check_assignment(&mut self) {
        let Some(assignment) = &self.assignment else {
            return;
        };
        if self.told_to_exit || !self.inflight.is_empty() || !self.calls.is_empty() {
            return;
        }
        if let Some(queue) = &assignment.queue
            && !queue.ended
        {
            return (queue.idle)(queue.taken);
        }
        self.shut_down_worker();
        let deadline = Instant::now() + self.ctx.config.shutdown_grace;
        self.drain_deadline = Some(self.drain_deadline.map_or(deadline, |d| d.min(deadline)));
    }

    fn on_task(&mut self, id: u64, task: Task) {
        self.inflight
            .insert(task.response.token().to_vec(), task.inflight);
        self.hand_over(id, task.response);
    }

    /// Answers a poll of the worker with a task that is in flight.
    fn hand_over(&self, id: u64, response: Response) {
        if let Some(task) = self.inflight.get(response.token()) {
            debug!(task = %task.label, "Handing task to worker");
        }
        let result = match response {
            Response::Activity(t) => reply::Result::PollActivityTask(*t),
            Response::Nexus(t) => reply::Result::PollNexusTask(*t),
        };
        self.reply(id, Ok(result));
    }

    /// Removes a task the worker is reporting, if it holds a task of that kind with that token.
    fn take(&mut self, token: &[u8], kind: TaskKind) -> Option<InFlight> {
        match self.inflight.get(token) {
            Some(task) if task.kind == kind => self.inflight.remove(token),
            _ => None,
        }
    }

    /// Stops polling first and tells the worker to shut down only afterwards, so that a task the
    /// server hands out in the meantime still finds an open worker poll.
    fn finish_polls(&mut self) {
        info!("Finishing open server polls");
        let dispatcher = self.ctx.dispatcher.clone();
        self.closing.spawn(async move { dispatcher.close().await });
    }

    /// Gives this worker no more tasks and lets it finish those it has. Other workers go on.
    fn retire(&mut self) {
        self.retiring = true;
        self.drain_deadline = Some(Instant::now() + self.ctx.config.shutdown_grace);
        self.ctx.dispatcher.detach(&self.tasks_tx);
        self.shut_down_worker();
    }

    fn shut_down_worker(&mut self) {
        while let Ok((id, task)) = self.tasks_rx.try_recv() {
            self.on_task(id, task);
        }
        info!(
            in_flight = self.inflight.len(),
            "Asking the worker to finish its tasks and exit"
        );
        self.told_to_exit = true;
        self.send(frame::Kind::Shutdown(Shutdown {}));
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
        if let Err(e) = self.worker.kill().await {
            error!(error = %e, "Could not kill the worker process");
        }
        self.fail_inflight(reason);
        End::Lost(format!("killed because {reason}"))
    }

    fn fail_inflight(&mut self, reason: &str) {
        for (token, task) in self.inflight.drain() {
            let (server, reason) = (self.ctx.server.clone(), reason.to_string());
            self.reports
                .spawn(async move { server.report_lost(token, task, &reason).await });
        }
    }

    /// Reports tasks the worker never got and lets responses already on their way to the server
    /// land.
    async fn finish(mut self, end: &End) {
        self.out_tx = None;
        self.ctx.dispatcher.detach(&self.tasks_tx);
        while let Ok((_, task)) = self.tasks_rx.try_recv() {
            self.inflight
                .insert(task.response.token().to_vec(), task.inflight);
        }
        self.fail_inflight("it was gone before it got the task");
        if let End::Lost(reason) = end {
            warn!("Worker process lost: {reason}");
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

async fn read_loop(mut output: impl AsyncRead + Unpin, tx: mpsc::Sender<Frame>) {
    loop {
        match read_frame(&mut output).await {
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

async fn write_loop(mut input: impl AsyncWrite + Unpin, mut rx: mpsc::UnboundedReceiver<Frame>) {
    while let Some(frame) = rx.recv().await {
        if let Err(e) = write_frame(&mut input, &frame).await {
            debug!(error = %e, "Could not write to the worker");
            return;
        }
    }
}
