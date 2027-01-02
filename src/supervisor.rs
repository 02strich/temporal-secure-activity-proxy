//! The supervisor of one worker process: starts it, shakes hands, and serves its calls until it exits
//! or is killed.
//!
//! Which tasks it gets is up to the lifecycle that started it. The worker gets them through its
//! [Feed], in every lifecycle.

use crate::{
    codec::{read_frame, write_frame},
    config::Config,
    dispatch::{Dispatcher, Response, Task},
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
    time::{Instant, MissedTickBehavior, interval, sleep_until, timeout, timeout_at},
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, error, info, info_span, warn};
use uuid::Uuid;

/// The stdio protocol version this host speaks.
pub const PROTOCOL_VERSION: u32 = 1;

/// Time to kill a worker that does not exit when it is replaced, before it ends anyway.
const RETIRE_MARGIN: Duration = Duration::from_secs(10);

/// A worker gets no more tasks from this long before one it has times out. The time is for the
/// server to count from a bit earlier than the proxy.
const HOLD_MARGIN: Duration = Duration::from_millis(500);

/// How a worker gets its tasks, and what it tells the lifecycle that started it.
pub struct Feed {
    /// Brings tasks. Ends when no more will come.
    pub tasks: mpsc::UnboundedReceiver<Task>,
    /// Whether `tasks` has ended.
    pub ended: bool,
    /// How many tasks the worker took so far, the one it was started for included.
    pub taken: u64,
    pub purpose: Purpose,
    /// Stands for the workflow ID if the worker serves one. The same in every proxy that serves the
    /// same workers.
    pub session: Option<Uuid>,
    /// Tells the lifecycle what happens to the worker.
    pub tell: Box<dyn Fn(Event) + Send>,
    /// Set when the worker must get no more tasks and exit once it has finished those it has.
    pub retire: CancellationToken,
    /// Set when the worker has to make room for another. Only while it has no task.
    pub evicted: CancellationToken,
}

impl Feed {
    /// For a worker that gets only the task it is started for.
    pub fn single() -> Self {
        Self {
            tasks: mpsc::unbounded_channel().1,
            ended: true,
            taken: 1,
            purpose: Purpose::Own,
            session: None,
            tell: Box::new(|_| {}),
            retire: CancellationToken::new(),
            evicted: CancellationToken::new(),
        }
    }
}

/// Whose tasks a worker gets. That decides how it ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Purpose {
    /// Any, each for a poll it has open. It is told to shut down as soon as no more will come. Tasks
    /// that are still on their way when it is gone are reported as lost.
    Any,
    /// Those that belong to it, which can come before it polls for them. It is told to shut down
    /// once it has finished them. Those it did not take stay in the feed, for the next worker.
    Own,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    /// The worker is ready. At `retire_at` it stops getting tasks, because the place it runs in ends.
    Ready { retire_at: Option<Instant> },
    /// The worker has another poll open, and so a free slot for a task of this kind.
    Polled(TaskKind),
    /// The worker has finished all tasks it has `taken`.
    Idle { taken: u64 },
}

/// Everything a supervisor needs that outlives one worker process.
pub struct Ctx {
    pub config: Config,
    pub server: Server,
    pub dispatcher: Arc<Dispatcher<Server>>,
    pub launcher: Arc<dyn Launcher>,
    pub namespace_info: DescribeNamespaceResponse,
    pub shutdown: Arc<ShutdownSignal>,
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

/// How a worker ended.
pub enum End {
    /// The host asked the worker to shut down and it is gone.
    ShutDown,
    /// The worker exited, broke the protocol or was killed.
    Lost(String),
}

type CallResult = Result<reply::Result, Status>;

/// Runs a worker for the tasks that come through `feed` and, if there is one, the `first` task it is
/// started for. Returns once the process is gone. The worker is started once `room` is set.
pub async fn run(
    ctx: &Ctx,
    first: Option<Task>,
    room: Option<CancellationToken>,
    feed: &mut Feed,
) -> End {
    let ready_by = Instant::now() + ctx.config.startup_timeout;
    let limit = match &first {
        Some(task) => StartLimit {
            // Starting the worker counts against the task's deadline.
            ready_by: task
                .inflight
                .next_deadline()
                .map_or(ready_by, |d| ready_by.min(d.into())),
            grace: ctx.config.shutdown_grace,
        },
        None => StartLimit {
            ready_by,
            // It has no task yet, so there is no reason to wait for it.
            grace: Duration::ZERO,
        },
    };
    let run_limit = first
        .as_ref()
        // Nobody knows how long more tasks will come.
        .filter(|_| feed.ended)
        .and_then(|task| task.inflight.time_left())
        // After its task, the worker still has time to exit.
        .map(|left| left + ctx.config.shutdown_grace);
    match start(ctx, &limit, run_limit, room, feed).await {
        Ok((mut supervisor, id)) => {
            if let Some(task) = first {
                supervisor.accept(task);
            }
            let span = info_span!("worker", id);
            supervisor.run(limit).instrument(span).await
        }
        Err(end) => {
            let reason = match &end {
                End::Lost(reason) => reason,
                End::ShutDown => "the proxy shut down before it started",
            };
            if let Some(task) = first {
                let token = task.response.token().to_vec();
                ctx.server.report_lost(token, task.inflight, reason).await;
            } else if let End::Lost(reason) = &end {
                warn!("Worker process lost: {reason}");
            }
            end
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

/// Launches a worker that may run for `run_limit`, once `room` is set if there is one. Returns the
/// worker's supervisor and the id to log it under.
async fn start<'a>(
    ctx: &'a Ctx,
    limit: &StartLimit,
    run_limit: Option<Duration>,
    room: Option<CancellationToken>,
    feed: &'a mut Feed,
) -> Result<(Supervisor<'a>, String), End> {
    let launch = async {
        if let Some(room) = room {
            room.cancelled().await;
        }
        ctx.launcher.launch(run_limit, feed.session).await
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

    let supervisor = Supervisor {
        ctx,
        worker,
        out_tx: Some(out_tx),
        in_rx,
        input_open: true,
        inflight: InFlightMap::new(),
        feed,
        undelivered: VecDeque::new(),
        polls: VecDeque::new(),
        calls: JoinSet::new(),
        reports: JoinSet::new(),
        told_to_exit: false,
        // A worker with a task was started where it has enough time for that.
        retire_at: ends_at
            .filter(|_| run_limit.is_none())
            .map(|end| end - ctx.config.shutdown_grace - RETIRE_MARGIN),
        drain_deadline: None,
    };
    Ok((supervisor, id))
}

/// The next task from a feed. `None` when it ended. Waits forever if it had ended before, and from
/// `hold_at` on.
async fn next_task(feed: &mut Feed, hold_at: Option<Instant>) -> Option<Task> {
    tokio::select! {
        biased;
        _ = sleep_until(hold_at.unwrap_or_else(Instant::now)), if hold_at.is_some() => {}
        task = feed.tasks.recv(), if !feed.ended => return task,
        else => {}
    }
    std::future::pending().await
}

struct Supervisor<'a> {
    ctx: &'a Ctx,
    worker: Box<dyn RunningWorker>,
    /// Dropping it closes the worker's input once queued frames are written.
    out_tx: Option<mpsc::UnboundedSender<Frame>>,
    in_rx: mpsc::Receiver<Frame>,
    input_open: bool,
    inflight: InFlightMap,
    feed: &'a mut Feed,
    /// Tasks the worker has not polled for yet. They are in flight already.
    undelivered: VecDeque<Response>,
    /// Polls of the worker that wait for a task, oldest first.
    polls: VecDeque<(u64, TaskKind)>,
    /// Heartbeats and responses forwarded to the server.
    calls: JoinSet<(u64, CallResult)>,
    /// Failures the host reports itself for tasks of a lost worker.
    reports: JoinSet<()>,
    told_to_exit: bool,
    /// When the worker has to stop getting tasks, because it cannot run for much longer.
    retire_at: Option<Instant>,
    drain_deadline: Option<Instant>,
}

impl Supervisor<'_> {
    async fn run(mut self, limit: StartLimit) -> End {
        let end = self.serve(limit).await;
        self.finish(&end).await;
        end
    }

    async fn serve(&mut self, limit: StartLimit) -> End {
        if let Err(end) = self.handshake(limit).await {
            return end;
        }
        (self.feed.tell)(Event::Ready {
            retire_at: self.retire_at,
        });
        let ctx = self.ctx;
        let evicted = self.feed.evicted.clone();
        let retire = self.feed.retire.clone();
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
                // What still comes when the worker is about to exit stays in the feed.
                task = next_task(self.feed, hold_at), if !self.told_to_exit => self.on_task(task),
                _ = evicted.cancelled() => {
                    info!("Ending the worker to make room for another");
                    let _ = self.kill("another worker needs its place").await;
                    return End::ShutDown;
                }
                Some(done) = self.calls.join_next(), if !self.calls.is_empty() => {
                    if let Ok((id, result)) = done {
                        self.reply(id, result);
                    }
                    self.check_finished();
                }
                _ = tick.tick() => {
                    if let Some(reason) = self.drop_expired() {
                        return self.kill(&reason).await;
                    }
                }
                at = ctx.shutdown.requested(), if self.drain_deadline.is_none() => {
                    // The lifecycle ends the feed, and only then the worker is told to exit.
                    self.drain_deadline = Some(at + ctx.config.shutdown_grace);
                }
                _ = retire.cancelled(), if self.drain_deadline.is_none() => self.retire(),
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
        if self.told_to_exit {
            return; // As with every poll nobody has a task for, the worker drops it when it exits.
        }
        self.polls.push_back((id, kind));
        (self.feed.tell)(Event::Polled(kind));
        self.deliver();
    }

    /// Gives up on tasks that are out of time, which the server has timed out already. Returns a
    /// reason to kill the worker if that leaves it nothing to do: it may be stuck, and killing it then
    /// costs no other task. So a worker whose slots are all stuck does not stay.
    fn drop_expired(&mut self) -> Option<String> {
        let now = StdInstant::now();
        let mut reason = None;
        self.inflight.retain(|token, task| {
            let Some(why) = task.expired(now) else {
                return true;
            };
            warn!(task = %task.label, "Task exceeded {why}");
            reason = Some(format!("{} exceeded {why}", task.label));
            self.undelivered.retain(|r| r.token() != token.as_slice());
            false
        });
        // Tasks it did not poll for do not count: a stuck worker never does.
        reason.filter(|_| self.inflight.len() == self.undelivered.len())
    }

    /// From when on the worker gets none of its own tasks, because one it has is out of time. If that
    /// was its only one, the worker is killed after the grace period.
    fn hold_at(&self) -> Option<Instant> {
        if self.feed.purpose == Purpose::Any {
            return None; // Nobody else would get a task that is held here.
        }
        let deadline = self.inflight.values().filter_map(InFlight::next_deadline);
        let early = self.ctx.config.timeout_grace + HOLD_MARGIN;
        let now = Instant::now();
        deadline
            .min()
            .map(|d| Instant::from(d).checked_sub(early).unwrap_or(now))
    }

    /// Answers polls of the worker, as far as there are tasks.
    fn deliver(&mut self) {
        while let Some((id, response)) = self.next_delivery() {
            if let Some(task) = self.inflight.get(response.token()) {
                debug!(task = %task.label, "Handing task to worker");
            }
            let result = match response {
                Response::Activity(t) => reply::Result::PollActivityTask(*t),
                Response::Nexus(t) => reply::Result::PollNexusTask(*t),
            };
            self.reply(id, Ok(result));
        }
    }

    /// The oldest poll that can be answered, with its answer.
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

    /// Takes responsibility for a task, which the worker gets when it polls for it.
    fn accept(&mut self, task: Task) {
        self.inflight
            .insert(task.response.token().to_vec(), task.inflight);
        self.undelivered.push_back(task.response);
    }

    /// Takes a task from the feed, or learns that it ended.
    fn on_task(&mut self, task: Option<Task>) {
        let Some(task) = task else {
            self.feed.ended = true;
            return match self.feed.purpose {
                Purpose::Any => self.shut_down_worker(),
                Purpose::Own => self.check_finished(),
            };
        };
        self.feed.taken += 1;
        // Only its own tasks can have waited here. One that did for too long would only get the worker
        // killed.
        if self.feed.purpose == Purpose::Own && task.is_expired() {
            warn!(task = %task.inflight.label, "Dropping a task that timed out while it waited");
            return self.check_finished();
        }
        self.accept(task);
        self.deliver();
    }

    /// Once the worker has finished its tasks, tells it to exit unless more can come.
    fn check_finished(&mut self) {
        if self.told_to_exit || !self.inflight.is_empty() || !self.calls.is_empty() {
            return;
        }
        if self.feed.ended {
            self.shut_down_worker();
        } else {
            (self.feed.tell)(Event::Idle {
                taken: self.feed.taken,
            });
        }
    }

    /// Removes a task the worker is reporting, if it holds a task of that kind with that token.
    fn take(&mut self, token: &[u8], kind: TaskKind) -> Option<InFlight> {
        match self.inflight.get(token) {
            Some(task) if task.kind == kind => self.inflight.remove(token),
            _ => None,
        }
    }

    /// Gives this worker no more tasks and lets it finish those it has. Other workers go on.
    fn retire(&mut self) {
        self.limit_drain();
        match self.feed.purpose {
            // Voids its open requests. It still gets the tasks that are on their way, and then the
            // feed ends.
            Purpose::Any => self.feed.tasks.close(),
            Purpose::Own => self.shut_down_worker(),
        }
    }

    fn shut_down_worker(&mut self) {
        info!(
            in_flight = self.inflight.len(),
            "Asking the worker to finish its tasks and exit"
        );
        self.told_to_exit = true;
        self.send(frame::Kind::Shutdown(Shutdown {}));
        self.limit_drain();
    }

    /// Starts the grace period, unless one runs already.
    fn limit_drain(&mut self) {
        let deadline = Instant::now() + self.ctx.config.shutdown_grace;
        self.drain_deadline = Some(self.drain_deadline.map_or(deadline, |d| d.min(deadline)));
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
        if self.feed.purpose == Purpose::Any {
            self.feed.tasks.close();
            while let Ok(task) = self.feed.tasks.try_recv() {
                self.accept(task);
            }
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
