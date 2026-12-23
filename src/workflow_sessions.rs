//! Gives all activities of a workflow ID to the same worker process. Decides when such a worker
//! starts, which tasks it gets and when it ends; [crate::session] runs it.
//!
//! The dispatcher is asked for tasks only while fewer than the most sessions are busy. So for each
//! task it sends there is a free place, or a session without a task that can be ended for it.

use crate::{
    dispatch::{Dispatcher, Response, Task, TaskSource},
    session::MoreTasks,
    tasks::TaskKind,
};
use std::{future::Future, time::Duration};
use tokio::{
    sync::mpsc,
    task::JoinSet,
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

pub struct Limits {
    pub max_sessions: usize,
    /// How long a session waits for another task.
    pub idle_timeout: Duration,
}

/// What a worker is started for.
pub struct Job {
    pub task: Task,
    /// Brings the other tasks of the workflow ID. Absent if there is no workflow ID.
    pub queue: Option<MoreTasks>,
    /// The worker must not start before this is set.
    pub room: Option<CancellationToken>,
}

/// One worker process, from before its start until it is gone.
struct Session {
    id: u64,
    /// `None` for an activity that was not started by a workflow.
    workflow_id: Option<String>,
    /// `None` once the session gets no more tasks.
    tasks: Option<mpsc::UnboundedSender<Task>>,
    /// How many tasks it was given.
    given: u64,
    /// Since when it has finished all of them.
    idle_since: Option<Instant>,
    evict: CancellationToken,
    /// Set when the process is gone.
    gone: CancellationToken,
}

struct Sessions<F> {
    limits: Limits,
    run_worker: F,
    /// Those that take up a place. An evicted session is not among them, because its place already
    /// belongs to the one that waits for its end.
    sessions: Vec<Session>,
    workers: JoinSet<(u64, Option<MoreTasks>)>,
    last_id: u64,
    idle_tx: mpsc::UnboundedSender<(u64, u64)>,
    /// No more tasks will come from the dispatcher.
    closed: bool,
}

/// Serves activities until the dispatcher is closed after `shutdown`, and every worker is gone.
/// `run_worker` runs one worker until it is gone, and returns the queue it was given.
pub async fn run<S, F, W>(
    dispatcher: &Dispatcher<S>,
    limits: Limits,
    shutdown: impl Future,
    run_worker: F,
) where
    S: TaskSource,
    F: Fn(Job) -> W,
    W: Future<Output = Option<MoreTasks>> + Send + 'static,
{
    let (idle_tx, mut idle_rx) = mpsc::unbounded_channel();
    let mut sessions = Sessions {
        limits,
        run_worker,
        sessions: Vec::new(),
        workers: JoinSet::new(),
        last_id: 0,
        idle_tx,
        closed: false,
    };
    let (tx, mut rx) = mpsc::unbounded_channel();
    // Dropped at shutdown. Then only the dispatcher can still send, until it closes.
    let mut tx = Some(tx);
    let mut waiting = 0;
    tokio::pin!(shutdown);
    while !(sessions.closed && sessions.workers.is_empty()) {
        if let Some(tx) = &tx {
            while waiting + sessions.busy() < sessions.limits.max_sessions {
                dispatcher.wait_for_task(TaskKind::Activity, 0, tx);
                waiting += 1;
            }
        }
        let idle_end = sessions.next_idle_end();
        tokio::select! {
            _ = &mut shutdown, if tx.is_some() => tx = None,
            task = rx.recv(), if !sessions.closed => match task {
                Some((_, task)) => {
                    waiting -= 1;
                    sessions.assign(task);
                }
                None => sessions.close(),
            },
            Some((id, taken)) = idle_rx.recv() => sessions.on_idle(id, taken),
            Some(ended) = sessions.workers.join_next() => match ended {
                Ok((id, queue)) => sessions.on_gone(id, queue),
                Err(e) => {
                    error!("A session failed: {e}");
                    sessions.sessions.retain(|s| !s.gone.is_cancelled());
                }
            },
            _ = sleep_until(idle_end.unwrap_or_else(Instant::now)), if idle_end.is_some() => {
                sessions.end_idle();
            }
        }
    }
}

impl<F, W> Sessions<F>
where
    F: Fn(Job) -> W,
    W: Future<Output = Option<MoreTasks>> + Send + 'static,
{
    fn busy(&self) -> usize {
        self.sessions
            .iter()
            .filter(|s| s.idle_since.is_none())
            .count()
    }

    /// Gives a task to the session of its workflow ID, which is started if there is none.
    fn assign(&mut self, task: Task) {
        let workflow_id = workflow_id(&task.response);
        let session = self.sessions.iter_mut().find_map(|s| {
            let tasks = s.tasks.clone()?;
            (s.workflow_id == workflow_id).then_some((s, tasks))
        });
        let Some((session, tasks)) = session else {
            return self.start(workflow_id, task);
        };
        // Works even if the worker is on its way out: see `on_gone`.
        match tasks.send(task) {
            Ok(()) => {
                session.given += 1;
                session.idle_since = None;
            }
            Err(e) => {
                session.tasks = None;
                self.start(workflow_id, e.0);
            }
        }
    }

    fn start(&mut self, workflow_id: Option<String>, task: Task) {
        let room = (self.sessions.len() >= self.limits.max_sessions)
            .then(|| self.evict())
            .flatten();
        self.last_id += 1;
        let id = self.last_id;
        let (tasks_tx, tasks) = mpsc::unbounded_channel();
        let session = Session {
            id,
            tasks: (workflow_id.is_some() && !self.closed).then_some(tasks_tx),
            given: 1,
            idle_since: None,
            evict: CancellationToken::new(),
            gone: CancellationToken::new(),
            workflow_id,
        };
        let idle_tx = self.idle_tx.clone();
        let queue = session.workflow_id.is_some().then(|| MoreTasks {
            tasks,
            taken: 1,
            idle: Box::new(move |taken| {
                let _ = idle_tx.send((id, taken));
            }),
            evicted: session.evict.clone(),
            ended: false,
        });
        info!(
            workflow_id = session.workflow_id,
            "Starting a worker for a session"
        );
        let worker = (self.run_worker)(Job { task, queue, room });
        let gone = session.gone.clone().drop_guard();
        self.workers.spawn(async move {
            let _gone = gone;
            (id, worker.await)
        });
        self.sessions.push(session);
    }

    /// Ends the session that had no task for the longest time. Returns what is set when it is gone.
    fn evict(&mut self) -> Option<CancellationToken> {
        let (index, _) = self
            .sessions
            .iter()
            .enumerate()
            .filter(|(_, s)| s.idle_since.is_some())
            .min_by_key(|(_, s)| s.idle_since)?;
        let session = self.sessions.swap_remove(index);
        warn!(
            workflow_id = session.workflow_id,
            "Ending an idle session early, because max_sessions is reached"
        );
        session.evict.cancel();
        Some(session.gone)
    }

    /// A worker finished all tasks it `taken`. It may have been given more since.
    fn on_idle(&mut self, id: u64, taken: u64) {
        if let Some(session) = self.sessions.iter_mut().find(|s| s.id == id)
            && session.given == taken
        {
            session.idle_since = Some(Instant::now());
        }
    }

    fn on_gone(&mut self, id: u64, queue: Option<MoreTasks>) {
        self.sessions.retain(|s| s.id != id);
        // Tasks that came while the worker was on its way out get another.
        if let Some(mut queue) = queue {
            while let Ok(task) = queue.tasks.try_recv() {
                if !task.is_expired() {
                    self.assign(task);
                }
            }
        }
    }

    fn next_idle_end(&self) -> Option<Instant> {
        self.sessions
            .iter()
            .filter(|s| s.tasks.is_some())
            .filter_map(|s| s.idle_since)
            .min()
            .map(|since| since + self.limits.idle_timeout)
    }

    /// Lets the workers exit that waited long enough for another task.
    fn end_idle(&mut self) {
        let now = Instant::now();
        for session in &mut self.sessions {
            if session
                .idle_since
                .is_some_and(|since| since + self.limits.idle_timeout <= now)
                && session.tasks.take().is_some()
            {
                info!(
                    workflow_id = session.workflow_id,
                    "Ending a session that had no activity for a while"
                );
            }
        }
    }

    /// Lets every worker exit once it has finished its tasks.
    fn close(&mut self) {
        self.closed = true;
        for session in &mut self.sessions {
            session.tasks = None;
        }
    }
}

fn workflow_id(response: &Response) -> Option<String> {
    match response {
        Response::Activity(task) => task
            .workflow_execution
            .as_ref()
            .map(|e| e.workflow_id.clone())
            .filter(|id| !id.is_empty()),
        Response::Nexus(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tasks::InFlight;
    use temporalio_client::tonic::Status;
    use temporalio_common::protos::temporal::api::{
        common::v1::WorkflowExecution, workflowservice::v1::PollActivityTaskQueueResponse,
    };
    use tokio::{
        sync::{Mutex, oneshot},
        time::timeout,
    };

    /// Answers polls with the tasks of the test.
    struct FakeSource(Mutex<mpsc::UnboundedReceiver<Task>>);

    impl TaskSource for FakeSource {
        async fn poll(&self, _kind: TaskKind) -> Result<Option<Task>, Status> {
            match self.0.lock().await.recv().await {
                Some(task) => Ok(Some(task)),
                None => std::future::pending().await,
            }
        }

        async fn give_back(&self, _task: Task) {
            panic!("there should be room for every task");
        }

        async fn complete_polls(&self) -> bool {
            false
        }
    }

    struct Worker {
        token: String,
        more: Option<MoreTasks>,
        room: Option<CancellationToken>,
        end: oneshot::Sender<Option<MoreTasks>>,
    }

    impl Worker {
        async fn next(&mut self) -> Option<String> {
            let more = self.more.as_mut().unwrap();
            let task = soon(more.tasks.recv()).await?;
            more.taken += 1;
            Some(token(&task))
        }

        fn finish_tasks(&self) {
            let more = self.more.as_ref().unwrap();
            (more.idle)(more.taken);
        }

        fn exit(self) {
            let _ = self.end.send(self.more);
        }
    }

    struct Fixture {
        tasks: mpsc::UnboundedSender<Task>,
        workers: mpsc::UnboundedReceiver<Worker>,
        shutdown: CancellationToken,
        served: tokio::task::JoinHandle<()>,
    }

    impl Fixture {
        fn new(max_sessions: usize, idle_timeout: Duration) -> Self {
            let (tasks, source) = mpsc::unbounded_channel();
            let (started, workers) = mpsc::unbounded_channel();
            let shutdown = CancellationToken::new();
            let requested = shutdown.clone();
            let served = tokio::spawn(async move {
                let source = FakeSource(Mutex::new(source));
                let dispatcher = Dispatcher::start(source, true, false, 5);
                let limits = Limits {
                    max_sessions,
                    idle_timeout,
                };
                let run_worker = |job: Job| {
                    let (end, ended) = oneshot::channel();
                    let worker = Worker {
                        token: token(&job.task),
                        more: job.queue,
                        room: job.room,
                        end,
                    };
                    let _ = started.send(worker);
                    async { ended.await.unwrap() }
                };
                let close = async {
                    requested.cancelled().await;
                    dispatcher.close().await;
                };
                tokio::join!(
                    run(&dispatcher, limits, requested.cancelled(), run_worker),
                    close
                );
            });
            Self {
                tasks,
                workers,
                shutdown,
                served,
            }
        }

        fn send(&self, workflow_id: &str, token: &str) {
            let response = PollActivityTaskQueueResponse {
                task_token: token.as_bytes().to_vec(),
                activity_id: "a".to_string(),
                workflow_execution: (!workflow_id.is_empty()).then(|| WorkflowExecution {
                    workflow_id: workflow_id.to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let task = Task {
                inflight: InFlight::activity(&response, Duration::ZERO),
                response: Response::Activity(Box::new(response)),
            };
            self.tasks.send(task).unwrap();
        }

        async fn worker(&mut self) -> Worker {
            soon(self.workers.recv()).await.unwrap()
        }

        async fn assert_no_worker(&mut self) {
            let started = timeout(Duration::from_millis(100), self.workers.recv()).await;
            assert!(started.is_err());
        }
    }

    const LONG: Duration = Duration::from_secs(600);

    fn token(task: &Task) -> String {
        String::from_utf8(task.response.token().to_vec()).unwrap()
    }

    async fn soon<T>(what: impl Future<Output = T>) -> T {
        timeout(Duration::from_secs(5), what)
            .await
            .expect("should not take this long")
    }

    #[tokio::test]
    async fn a_workflow_id_keeps_its_worker() {
        let mut f = Fixture::new(5, LONG);
        f.send("w1", "w1 first");
        let mut w1 = f.worker().await;
        assert_eq!(w1.token, "w1 first");
        // While the first still runs, and after both are done.
        f.send("w1", "w1 second");
        assert_eq!(w1.next().await.unwrap(), "w1 second");
        w1.finish_tasks();
        f.send("w1", "w1 third");
        assert_eq!(w1.next().await.unwrap(), "w1 third");

        f.send("w2", "w2 first");
        assert_eq!(f.worker().await.token, "w2 first");
        // Without a workflow there is nothing to share a worker for.
        for token in ["alone", "also alone"] {
            f.send("", token);
            let worker = f.worker().await;
            assert_eq!(worker.token, token);
            assert!(worker.more.is_none());
        }
    }

    #[tokio::test]
    async fn at_the_limit_a_new_session_replaces_the_longest_idle() {
        let mut f = Fixture::new(2, LONG);
        f.send("w1", "1");
        let w1 = f.worker().await;
        f.send("w2", "2");
        let w2 = f.worker().await;
        // Both are busy, so the task stays with the server.
        f.send("w3", "3");
        f.assert_no_worker().await;

        w2.finish_tasks();
        let w3 = f.worker().await;
        assert_eq!(w3.token, "3");
        assert!(w2.more.as_ref().unwrap().evicted.is_cancelled());
        assert!(!w1.more.as_ref().unwrap().evicted.is_cancelled());
        let room = w3.room.as_ref().unwrap();
        assert!(!room.is_cancelled());
        w2.exit();
        soon(room.cancelled()).await;
    }

    #[tokio::test]
    async fn an_idle_session_ends_and_the_next_task_gets_a_new_one() {
        let mut f = Fixture::new(5, Duration::from_millis(100));
        f.send("w1", "1");
        let mut old = f.worker().await;
        // A busy session does not end.
        f.assert_no_worker().await;
        assert!(old.more.as_mut().unwrap().tasks.try_recv().is_err());
        assert!(!old.more.as_ref().unwrap().tasks.is_closed());
        old.finish_tasks();
        assert_eq!(old.next().await, None);
        // Even while the old worker is still about to exit.
        f.send("w1", "2");
        assert_eq!(f.worker().await.token, "2");
    }

    #[tokio::test]
    async fn tasks_a_worker_did_not_take_before_it_ended_get_another() {
        let mut f = Fixture::new(1, LONG);
        f.send("w1", "1");
        let first = f.worker().await;
        first.finish_tasks();
        f.send("w1", "2");
        while first.more.as_ref().unwrap().tasks.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        first.exit();
        let mut second = f.worker().await;
        assert_eq!(second.token, "2");
        second.finish_tasks();
        f.send("w1", "3");
        assert_eq!(second.next().await.unwrap(), "3");
    }

    #[tokio::test]
    async fn shutdown_lets_every_worker_finish() {
        let mut f = Fixture::new(5, LONG);
        f.send("w1", "1");
        let mut worker = f.worker().await;
        f.shutdown.cancel();
        assert_eq!(worker.next().await, None);
        assert!(!f.served.is_finished());
        worker.exit();
        soon(f.served).await.unwrap();
    }
}
