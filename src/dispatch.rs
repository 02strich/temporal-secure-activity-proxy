//! Matches tasks the proxy polls from the server with whoever waits for one: polls that pool
//! workers have open, or free slots for a process of its own per task.
//!
//! The dispatcher outlives worker processes. It polls the server only while something waits for a
//! task, so a task is not taken from the server without room to run it. The one exception is a
//! worker that goes away while server polls are open: a task such a poll returns with nobody
//! waiting is given back to the server.

use crate::tasks::{InFlight, TaskKind};
use std::{
    collections::VecDeque,
    future::Future,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};
use temporalio_client::tonic::Status;
use temporalio_common::protos::temporal::api::workflowservice::v1::{
    PollActivityTaskQueueResponse, PollNexusTaskQueueResponse,
};
use tokio::{
    sync::{Notify, OnceCell, mpsc},
    time::{sleep, timeout},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::warn;

const MIN_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(10);
/// How long the server gets to complete open polls once asked to.
const POLL_COMPLETION_TIMEOUT: Duration = Duration::from_secs(5);

/// A task as the server handed it out.
#[derive(Debug)]
pub enum Response {
    Activity(Box<PollActivityTaskQueueResponse>),
    Nexus(Box<PollNexusTaskQueueResponse>),
}

impl Response {
    pub fn kind(&self) -> TaskKind {
        match self {
            Self::Activity(_) => TaskKind::Activity,
            Self::Nexus(_) => TaskKind::Nexus,
        }
    }

    pub fn token(&self) -> &[u8] {
        match self {
            Self::Activity(t) => &t.task_token,
            Self::Nexus(t) => &t.task_token,
        }
    }
}

/// A polled task. Its deadlines run from when the server handed it out, not from when a worker
/// gets it, because that is how the server counts.
#[derive(Debug)]
pub struct Task {
    pub response: Response,
    pub inflight: InFlight,
}

impl Task {
    /// Whether it waited so long that the server has already timed it out.
    pub fn is_expired(&self) -> bool {
        self.inflight.expired(Instant::now()).is_some()
    }
}

/// Where tasks come from.
pub trait TaskSource: Send + Sync + 'static {
    /// One long poll. `None` when it ended without a task.
    fn poll(&self, kind: TaskKind) -> impl Future<Output = Result<Option<Task>, Status>> + Send;

    /// Reports a task that nobody could take, so that the server retries it.
    fn give_back(&self, task: Task) -> impl Future<Output = ()> + Send;

    /// Asks the server to complete every open poll now. False if it cannot do that.
    fn complete_polls(&self) -> impl Future<Output = bool> + Send;
}

/// Tasks for one waiting party, each with the id it waited with.
pub type TaskSender = mpsc::UnboundedSender<(u64, Task)>;
pub type TaskReceiver = mpsc::UnboundedReceiver<(u64, Task)>;

pub struct Dispatcher<S> {
    source: S,
    activity: Lane,
    nexus: Lane,
    pollers: TaskTracker,
    /// No new server polls.
    stopping: CancellationToken,
    /// Give up on open server polls.
    aborted: CancellationToken,
    closed: OnceCell<()>,
}

/// One task kind.
struct Lane {
    kind: TaskKind,
    state: Mutex<LaneState>,
    /// Signalled when a worker poll starts to wait.
    demand: Notify,
}

#[derive(Default)]
struct LaneState {
    /// Whoever waits for a task, oldest first.
    waiting: VecDeque<(u64, TaskSender)>,
    /// Pollers that have a server poll open or are backing off after one failed.
    polling: usize,
    /// No more tasks will come.
    closed: bool,
}

impl Lane {
    fn new(kind: TaskKind) -> Self {
        Self {
            kind,
            state: Mutex::default(),
            demand: Notify::new(),
        }
    }

    fn state(&self) -> MutexGuard<'_, LaneState> {
        self.state.lock().expect("lane lock poisoned")
    }

    /// Reserves the right to open one server poll, if a worker poll is not yet covered by one.
    fn claim(&self) -> bool {
        let mut state = self.state();
        let wanted = state.polling < state.waiting.len();
        if wanted {
            state.polling += 1;
        }
        wanted
    }

    /// Ends a claim and sends the task the poll returned to whoever has waited longest. Returns the
    /// task if nobody waits.
    fn finish(&self, task: Option<Task>) -> Option<Task> {
        let mut state = self.state();
        state.polling -= 1;
        let task = task?;
        match state.waiting.pop_front() {
            Some((call, worker)) => worker.send((call, task)).err().map(|e| e.0.1),
            None => Some(task),
        }
    }
}

impl<S: TaskSource> Dispatcher<S> {
    /// Starts up to `max_polls` pollers for each of the enabled kinds.
    pub fn start(source: S, activities: bool, nexus: bool, max_polls: usize) -> Arc<Self> {
        let this = Arc::new(Self {
            source,
            activity: Lane::new(TaskKind::Activity),
            nexus: Lane::new(TaskKind::Nexus),
            pollers: TaskTracker::new(),
            stopping: CancellationToken::new(),
            aborted: CancellationToken::new(),
            closed: OnceCell::new(),
        });
        for (kind, enabled) in [(TaskKind::Activity, activities), (TaskKind::Nexus, nexus)] {
            for _ in 0..if enabled { max_polls } else { 0 } {
                let poller = this.clone();
                this.pollers
                    .spawn(async move { poller.run_poller(kind).await });
            }
        }
        this
    }

    fn lane(&self, kind: TaskKind) -> &Lane {
        match kind {
            TaskKind::Activity => &self.activity,
            TaskKind::Nexus => &self.nexus,
        }
    }

    /// Registers a wait for one task, which is sent to `worker` with `call`. For a kind that is not
    /// enabled, none ever is. The registration keeps a clone of `worker` until the task is sent or
    /// the dispatcher is closed.
    pub fn wait_for_task(&self, kind: TaskKind, call: u64, worker: &TaskSender) {
        let lane = self.lane(kind);
        let mut state = lane.state();
        if state.closed {
            return;
        }
        state.waiting.push_back((call, worker.clone()));
        drop(state);
        lane.demand.notify_waiters();
    }

    /// Forgets the polls of a worker process that is gone. Nothing is sent to it after this.
    pub fn detach(&self, worker: &TaskSender) {
        for lane in [&self.activity, &self.nexus] {
            lane.state()
                .waiting
                .retain(|(_, waiting)| !waiting.same_channel(worker));
        }
    }

    /// Stops polling the server and waits for open polls to end. Tasks they still return are
    /// dispatched as usual; after that all registered waits are dropped. Safe to call more than
    /// once.
    pub async fn close(&self) {
        self.closed
            .get_or_init(|| async {
                self.stopping.cancel();
                self.pollers.close();
                if !self.pollers.is_empty()
                    && self.source.complete_polls().await
                    && timeout(POLL_COMPLETION_TIMEOUT, self.pollers.wait())
                        .await
                        .is_err()
                {
                    warn!("The server did not complete all open polls, cancelling them");
                }
                self.aborted.cancel();
                self.pollers.wait().await;
                for lane in [&self.activity, &self.nexus] {
                    let mut state = lane.state();
                    state.closed = true;
                    state.waiting.clear();
                }
            })
            .await;
    }

    async fn run_poller(&self, kind: TaskKind) {
        let lane = self.lane(kind);
        let mut backoff = MIN_BACKOFF;
        loop {
            loop {
                // Created before the check so demand that arrives right after it is not missed.
                let demand = lane.demand.notified();
                if self.stopping.is_cancelled() {
                    return;
                }
                if lane.claim() {
                    break;
                }
                tokio::select! {
                    _ = demand => {}
                    _ = self.stopping.cancelled() => return,
                }
            }
            let result = tokio::select! {
                r = self.source.poll(kind) => r,
                _ = self.aborted.cancelled() => {
                    lane.finish(None);
                    return;
                }
            };
            match result {
                Ok(task) => {
                    backoff = MIN_BACKOFF;
                    if let Some(task) = lane.finish(task) {
                        self.source.give_back(task).await;
                    }
                }
                Err(e) => {
                    warn!(kind = ?lane.kind, code = ?e.code(), error = e.message(), retry_in = ?backoff, "Poll failed");
                    // The claim is held meanwhile, or an idle poller would retry at once.
                    tokio::select! {
                        _ = sleep(backoff) => {}
                        _ = self.stopping.cancelled() => {}
                    }
                    lane.finish(None);
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::{Mutex as AsyncMutex, oneshot};

    type PollReply = oneshot::Sender<Result<Option<Task>, Status>>;

    /// Hands every poll to the test, which answers it.
    struct FakeSource {
        polls: mpsc::UnboundedSender<PollReply>,
        given_back: mpsc::UnboundedSender<Task>,
        close_requests: mpsc::UnboundedSender<oneshot::Sender<bool>>,
    }

    impl TaskSource for FakeSource {
        async fn poll(&self, _kind: TaskKind) -> Result<Option<Task>, Status> {
            let (tx, rx) = oneshot::channel();
            self.polls.send(tx).unwrap();
            rx.await.unwrap_or(Ok(None))
        }

        async fn give_back(&self, task: Task) {
            self.given_back.send(task).unwrap();
        }

        async fn complete_polls(&self) -> bool {
            let (tx, rx) = oneshot::channel();
            self.close_requests.send(tx).unwrap();
            rx.await.unwrap()
        }
    }

    struct Fixture {
        dispatcher: Arc<Dispatcher<FakeSource>>,
        polls: AsyncMutex<mpsc::UnboundedReceiver<PollReply>>,
        given_back: AsyncMutex<mpsc::UnboundedReceiver<Task>>,
        close_requests: AsyncMutex<mpsc::UnboundedReceiver<oneshot::Sender<bool>>>,
    }

    impl Fixture {
        fn new(max_polls: usize) -> Self {
            let (polls_tx, polls) = mpsc::unbounded_channel();
            let (given_back_tx, given_back) = mpsc::unbounded_channel();
            let (close_tx, close_requests) = mpsc::unbounded_channel();
            let source = FakeSource {
                polls: polls_tx,
                given_back: given_back_tx,
                close_requests: close_tx,
            };
            Self {
                dispatcher: Dispatcher::start(source, true, false, max_polls),
                polls: AsyncMutex::new(polls),
                given_back: AsyncMutex::new(given_back),
                close_requests: AsyncMutex::new(close_requests),
            }
        }

        async fn next_poll(&self) -> PollReply {
            timeout(Duration::from_secs(5), async {
                self.polls.lock().await.recv().await.unwrap()
            })
            .await
            .expect("the dispatcher should poll")
        }

        /// Lets every other task run until it blocks, then checks that none of them polled.
        async fn assert_no_poll(&self) {
            for _ in 0..50 {
                tokio::task::yield_now().await;
            }
            assert!(self.polls.lock().await.try_recv().is_err());
        }
    }

    fn task(token: &str, start_to_close_secs: i64) -> Task {
        let response = PollActivityTaskQueueResponse {
            task_token: token.as_bytes().to_vec(),
            start_to_close_timeout: Some(prost_wkt_types::Duration {
                seconds: start_to_close_secs,
                nanos: 0,
            }),
            ..Default::default()
        };
        Task {
            inflight: InFlight::activity(&response, Duration::ZERO),
            response: Response::Activity(Box::new(response)),
        }
    }

    async fn received(rx: &mut TaskReceiver) -> (u64, Vec<u8>) {
        let (call, task) = timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("a task should be dispatched")
            .unwrap();
        (call, task.response.token().to_vec())
    }

    #[tokio::test]
    async fn polls_only_for_waiting_workers_and_up_to_the_limit() {
        let f = Fixture::new(2);
        let (tx, mut rx) = mpsc::unbounded_channel();
        f.assert_no_poll().await;

        for call in 1..=3 {
            f.dispatcher.wait_for_task(TaskKind::Activity, call, &tx);
        }
        let first = f.next_poll().await;
        let _second = f.next_poll().await;
        f.assert_no_poll().await;

        first.send(Ok(Some(task("a", 60)))).unwrap();
        assert_eq!(received(&mut rx).await, (1, b"a".to_vec()));
        // Call 3 is now covered by the poller that became free; nothing waits beyond that.
        let third = f.next_poll().await;
        third.send(Ok(Some(task("b", 60)))).unwrap();
        assert_eq!(received(&mut rx).await, (2, b"b".to_vec()));
        f.assert_no_poll().await;
    }

    #[tokio::test]
    async fn empty_poll_is_repeated_without_answering_the_worker() {
        let f = Fixture::new(1);
        let (tx, mut rx) = mpsc::unbounded_channel();
        f.dispatcher.wait_for_task(TaskKind::Activity, 1, &tx);
        f.next_poll().await.send(Ok(None)).unwrap();
        f.next_poll()
            .await
            .send(Err(Status::unavailable("down")))
            .unwrap();
        let poll = f.next_poll().await;
        assert!(rx.try_recv().is_err());
        poll.send(Ok(Some(task("a", 60)))).unwrap();
        assert_eq!(received(&mut rx).await, (1, b"a".to_vec()));
    }

    #[tokio::test]
    async fn longest_waiting_worker_gets_the_task() {
        let f = Fixture::new(1);
        let (a_tx, mut a) = mpsc::unbounded_channel();
        let (b_tx, mut b) = mpsc::unbounded_channel();
        for (call, worker) in [(1, &a_tx), (1, &b_tx), (2, &a_tx)] {
            f.dispatcher.wait_for_task(TaskKind::Activity, call, worker);
        }
        for token in ["first", "second", "third"] {
            f.next_poll().await.send(Ok(Some(task(token, 60)))).unwrap();
        }
        assert_eq!(received(&mut a).await, (1, b"first".to_vec()));
        assert_eq!(received(&mut b).await, (1, b"second".to_vec()));
        assert_eq!(received(&mut a).await, (2, b"third".to_vec()));
    }

    #[tokio::test]
    async fn task_nobody_waits_for_is_given_back() {
        let f = Fixture::new(2);
        let (gone, _gone_rx) = mpsc::unbounded_channel();
        let (tx, mut rx) = mpsc::unbounded_channel();
        f.dispatcher.wait_for_task(TaskKind::Activity, 1, &gone);
        f.dispatcher.wait_for_task(TaskKind::Activity, 1, &tx);
        let (first, second) = (f.next_poll().await, f.next_poll().await);
        f.dispatcher.detach(&gone);

        // The other worker still waits and takes the first task. The second has no taker.
        first.send(Ok(Some(task("taken", 60)))).unwrap();
        assert_eq!(received(&mut rx).await, (1, b"taken".to_vec()));
        second.send(Ok(Some(task("extra", 60)))).unwrap();
        let given_back = timeout(Duration::from_secs(5), async {
            f.given_back.lock().await.recv().await.unwrap()
        })
        .await
        .expect("the task should be given back");
        assert_eq!(given_back.response.token(), b"extra");
        f.assert_no_poll().await;
    }

    #[tokio::test]
    async fn close_dispatches_tasks_from_polls_the_server_completes() {
        let f = Fixture::new(2);
        let (tx, mut rx) = mpsc::unbounded_channel();
        f.dispatcher.wait_for_task(TaskKind::Activity, 1, &tx);
        f.dispatcher.wait_for_task(TaskKind::Activity, 2, &tx);
        let (first, second) = (f.next_poll().await, f.next_poll().await);

        let server = async {
            let supported = f.close_requests.lock().await.recv().await.unwrap();
            first.send(Ok(Some(task("last", 60)))).unwrap();
            second.send(Ok(None)).unwrap();
            supported.send(true).unwrap();
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(f.dispatcher.close(), server)
        })
        .await
        .expect("close should finish");
        assert_eq!(received(&mut rx).await, (1, b"last".to_vec()));
        f.dispatcher.wait_for_task(TaskKind::Activity, 3, &tx);
        f.assert_no_poll().await;
        // Nothing holds on to the channel, so whoever still waits learns that no task will come.
        drop(tx);
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn close_cancels_polls_the_server_cannot_complete() {
        let f = Fixture::new(1);
        let (tx, _rx) = mpsc::unbounded_channel();
        f.dispatcher.wait_for_task(TaskKind::Activity, 1, &tx);
        let _never_answered = f.next_poll().await;
        let server = async {
            let supported = f.close_requests.lock().await.recv().await.unwrap();
            supported.send(false).unwrap();
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(f.dispatcher.close(), server)
        })
        .await
        .expect("close should not wait for the open poll");
    }
}
