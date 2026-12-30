//! Keeps long-lived workers running that serve any task. A worker of the pool has room for a task
//! whenever it has a poll open, so each of its polls becomes a request to the dispatcher.

use crate::{
    dispatch::{Dispatcher, TaskSender, TaskSource},
    supervisor::{End, Event, Feed, Purpose, ShutdownSignal},
};
use std::{future::Future, sync::Arc, time::Duration};
use tokio::{
    sync::mpsc,
    task::JoinSet,
    time::{Instant, sleep, sleep_until},
};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// Wait before a worker is restarted. Doubles up to the maximum while it keeps failing.
const MIN_RESTART_DELAY: Duration = Duration::from_millis(500);
const MAX_RESTART_DELAY: Duration = Duration::from_secs(30);
/// Time for a new worker to open its polls before the one it replaces stops getting tasks. Without
/// an open request, the proxy would have to give back what its server polls return.
const HANDOVER_TIME: Duration = Duration::from_secs(1);

/// How a worker that cannot run for much longer is replaced without a gap.
#[derive(Clone, Default)]
struct Handover {
    /// Set when it is time to start the next worker.
    due: CancellationToken,
    /// Set when the next worker is ready.
    successor_ready: CancellationToken,
}

/// Keeps one place in the pool filled: runs one worker process after another until shutdown.
/// `run_worker` runs one until it is gone.
pub async fn keep_running<S, F, W>(
    dispatcher: &Arc<Dispatcher<S>>,
    shutdown: &Arc<ShutdownSignal>,
    startup_timeout: Duration,
    run_worker: F,
) where
    S: TaskSource,
    F: Fn(Feed) -> W,
    W: Future<Output = End> + Send + 'static,
{
    let mut delay = MIN_RESTART_DELAY;
    // Workers that finish their tasks after another took their place.
    let mut replaced = JoinSet::new();
    let mut predecessor = None;
    loop {
        let started = Instant::now();
        let handover = Handover::default();
        let (feed, line) = connect();
        let mut worker = JoinSet::new();
        worker.spawn(serve(
            dispatcher.clone(),
            shutdown.clone(),
            startup_timeout,
            run_worker(feed),
            line,
            handover.clone(),
            predecessor.clone(),
        ));
        let end = tokio::select! {
            end = worker.join_next() => end,
            _ = handover.due.cancelled() => {
                replaced.spawn(async move { worker.join_next().await });
                predecessor = Some(handover);
                delay = MIN_RESTART_DELAY;
                continue;
            }
        };
        if matches!(end, Some(Ok(End::ShutDown))) || shutdown.is_requested() {
            break;
        }
        // A worker that ran for a while gets restarted at once; one that keeps dying backs off.
        if started.elapsed() > Duration::from_secs(60) {
            delay = MIN_RESTART_DELAY;
        }
        warn!(?delay, "Restarting the worker");
        tokio::select! {
            _ = sleep(delay) => {}
            _ = shutdown.requested() => break,
        }
        delay = (delay * 2).min(MAX_RESTART_DELAY);
    }
    replaced.join_all().await;
}

/// The pool's end of a [Feed].
struct Line {
    tasks: TaskSender,
    events: mpsc::UnboundedReceiver<Event>,
    retire: CancellationToken,
}

fn connect() -> (Feed, Line) {
    let (tasks_tx, tasks) = mpsc::unbounded_channel();
    let (events_tx, events) = mpsc::unbounded_channel();
    let retire = CancellationToken::new();
    let feed = Feed {
        tasks,
        ended: false,
        taken: 0,
        purpose: Purpose::Any,
        session: None,
        tell: Box::new(move |event| {
            let _ = events_tx.send(event);
        }),
        retire: retire.clone(),
        evicted: CancellationToken::new(),
    };
    let line = Line {
        tasks: tasks_tx,
        events,
        retire,
    };
    (feed, line)
}

/// Requests a task for each poll of a worker until that is gone. It may take over from a
/// `predecessor`, and hand over to another itself.
async fn serve<S: TaskSource>(
    dispatcher: Arc<Dispatcher<S>>,
    shutdown: Arc<ShutdownSignal>,
    startup_timeout: Duration,
    worker: impl Future<Output = End>,
    line: Line,
    handover: Handover,
    predecessor: Option<Handover>,
) -> End {
    let Line {
        tasks,
        mut events,
        retire,
    } = line;
    // Dropped when the dispatcher is closed. That ends the feed, because then nobody else can send.
    let mut tasks = Some(tasks);
    // Until then the worker's polls stay open, so that a task the server still hands out finds one.
    let closed = async {
        shutdown.requested().await;
        dispatcher.close().await;
    };
    let taken_over = async {
        handover.successor_ready.cancelled().await;
        sleep(HANDOVER_TIME).await;
    };
    let mut handover_at: Option<Instant> = None;
    tokio::pin!(worker, closed, taken_over);
    loop {
        tokio::select! {
            end = &mut worker => return end,
            Some(event) = events.recv() => match event {
                Event::Ready { retire_at } => {
                    if let Some(predecessor) = &predecessor {
                        predecessor.successor_ready.cancel();
                    }
                    handover_at = retire_at.map(|at| at - startup_timeout);
                }
                Event::Polled(kind) => {
                    if let Some(tasks) = &tasks {
                        dispatcher.request_task(kind, tasks);
                    }
                }
                Event::Idle { .. } => {}
            },
            _ = &mut closed, if tasks.is_some() => tasks = None,
            _ = sleep_until(handover_at.unwrap_or_else(Instant::now)), if handover_at.is_some() => {
                info!("Starting another worker, because the place this one runs in ends soon");
                handover_at = None;
                handover.due.cancel();
            }
            _ = &mut taken_over, if !retire.is_cancelled() => retire.cancel(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        dispatch::{Response, Task},
        tasks::{InFlight, TaskKind},
    };
    use temporalio_client::tonic::Status;
    use temporalio_common::protos::temporal::api::workflowservice::v1::PollActivityTaskQueueResponse;
    use tokio::{
        sync::{Mutex, oneshot},
        time::timeout,
    };

    /// Answers polls with the tasks of the test, and one more when it is asked to complete them.
    struct FakeSource {
        tasks: Mutex<mpsc::UnboundedReceiver<Task>>,
        last: mpsc::UnboundedSender<Task>,
    }

    impl TaskSource for FakeSource {
        async fn poll(&self, _kind: TaskKind) -> Result<Option<Task>, Status> {
            Ok(self.tasks.lock().await.recv().await)
        }

        async fn give_back(&self, _task: Task) {
            panic!("there should be a request for every task");
        }

        async fn complete_polls(&self) -> bool {
            self.last.send(task("last")).is_ok()
        }
    }

    struct Worker {
        feed: Feed,
        end: oneshot::Sender<End>,
    }

    impl Worker {
        fn poll(&self) {
            (self.feed.tell)(Event::Polled(TaskKind::Activity));
        }

        async fn next(&mut self) -> Option<String> {
            let task = soon(self.feed.tasks.recv()).await?;
            Some(String::from_utf8(task.response.token().to_vec()).unwrap())
        }
    }

    struct Fixture {
        tasks: mpsc::UnboundedSender<Task>,
        workers: mpsc::UnboundedReceiver<Worker>,
        shutdown: Arc<ShutdownSignal>,
        place: tokio::task::JoinHandle<()>,
    }

    impl Fixture {
        fn new() -> Self {
            let (tasks, tasks_rx) = mpsc::unbounded_channel();
            let (started, workers) = mpsc::unbounded_channel();
            let source = FakeSource {
                tasks: Mutex::new(tasks_rx),
                last: tasks.clone(),
            };
            let shutdown = Arc::<ShutdownSignal>::default();
            let signal = shutdown.clone();
            let place = tokio::spawn(async move {
                let dispatcher = Dispatcher::start(source, true, false, 1);
                let run_worker = |feed| {
                    let (end, ended) = oneshot::channel();
                    let _ = started.send(Worker { feed, end });
                    async { ended.await.unwrap() }
                };
                keep_running(&dispatcher, &signal, STARTUP, run_worker).await;
            });
            Self {
                tasks,
                workers,
                shutdown,
                place,
            }
        }

        fn send(&self, token: &str) {
            self.tasks.send(task(token)).unwrap();
        }

        async fn worker(&mut self) -> Worker {
            soon(self.workers.recv()).await.unwrap()
        }
    }

    const STARTUP: Duration = Duration::from_secs(20);

    fn task(token: &str) -> Task {
        let response = PollActivityTaskQueueResponse {
            task_token: token.as_bytes().to_vec(),
            ..Default::default()
        };
        Task {
            inflight: InFlight::activity(&response, Duration::ZERO),
            response: Response::Activity(Box::new(response)),
        }
    }

    async fn soon<T>(what: impl Future<Output = T>) -> T {
        timeout(Duration::from_secs(5), what)
            .await
            .expect("should not take this long")
    }

    #[tokio::test]
    async fn a_worker_gets_one_task_for_each_poll() {
        let mut f = Fixture::new();
        let mut worker = f.worker().await;
        for token in ["1", "2", "3"] {
            f.send(token);
        }
        worker.poll();
        worker.poll();
        assert_eq!(worker.next().await.unwrap(), "1");
        assert_eq!(worker.next().await.unwrap(), "2");
        let third = timeout(Duration::from_millis(100), worker.feed.tasks.recv()).await;
        assert!(third.is_err());
        // Another worker takes its place and gets what is left.
        let _ = worker.end.send(End::Lost("test".to_string()));
        let mut next = f.worker().await;
        next.poll();
        assert_eq!(next.next().await.unwrap(), "3");
    }

    #[tokio::test]
    async fn a_worker_that_ends_soon_gets_tasks_until_the_next_is_ready() {
        let mut f = Fixture::new();
        let mut old = f.worker().await;
        let ready = |retire_at| Event::Ready { retire_at };
        (old.feed.tell)(ready(Some(Instant::now() + STARTUP)));
        let mut new = f.worker().await;
        old.poll();
        f.send("1");
        assert_eq!(old.next().await.unwrap(), "1");
        assert!(!old.feed.retire.is_cancelled());

        (new.feed.tell)(ready(None));
        soon(old.feed.retire.cancelled()).await;
        // As a worker does that is told to retire. Its open request is void then.
        old.poll();
        old.feed.tasks.close();
        new.poll();
        f.send("2");
        assert_eq!(new.next().await.unwrap(), "2");
        assert!(old.next().await.is_none());
        // The place is still taken by the new one.
        let _ = old.end.send(End::Lost("test".to_string()));
        assert!(f.workers.try_recv().is_err());
    }

    #[tokio::test]
    async fn at_shutdown_a_worker_still_gets_what_open_polls_return() {
        let mut f = Fixture::new();
        let mut worker = f.worker().await;
        worker.poll();
        // Until the server poll is open.
        f.send("1");
        assert_eq!(worker.next().await.unwrap(), "1");
        worker.poll();
        tokio::time::sleep(Duration::from_millis(50)).await;
        f.shutdown.request();
        assert_eq!(worker.next().await.unwrap(), "last");
        assert!(worker.next().await.is_none());
        assert!(!f.place.is_finished());
        let _ = worker.end.send(End::ShutDown);
        soon(f.place).await.unwrap();
    }
}
