//! Gives all tasks of a workflow ID to the same worker process. Decides when such a worker starts,
//! which tasks it gets and when it ends; [crate::supervisor] runs it.
//!
//! Activities and Nexus tasks have the same number of places each, so that neither can keep the
//! other out. A place is taken by an open request to the dispatcher for a task of that kind, and
//! then by the session that this task made busy. An idle session takes none, and is ended if the
//! place it runs in is needed. So there is room for each task the dispatcher sends.

use crate::{
    dispatch::{Dispatcher, Response, Task, TaskSource},
    supervisor::{Event, Feed, Purpose},
    tasks::TaskKind,
};
use std::{future::Future, time::Duration};
use temporalio_common::protos::temporal::api::{
    common::v1::link,
    nexus::v1::{request, workflow_event_link_from_nexus},
};
use tokio::{
    sync::mpsc,
    task::JoinSet,
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use uuid::Uuid;

pub struct Settings {
    /// Differs between proxies whose workers must not share a sandbox.
    pub scope: Uuid,
    /// Where the workflows are that activities belong to.
    pub namespace: String,
    /// The kinds of tasks to serve.
    pub kinds: Vec<TaskKind>,
    /// Most sessions for each kind. Without it there is no limit.
    pub max_sessions: Option<usize>,
    /// How many polls of each kind the dispatcher makes at once.
    pub max_polls: usize,
    /// How long a session waits for another task. Without it there is no limit.
    pub idle_timeout: Option<Duration>,
}

/// Workflows of other namespaces can come up as callers of Nexus operations.
#[derive(Clone, Debug, PartialEq, Eq)]
struct WorkflowKey {
    namespace: String,
    workflow_id: String,
}

/// What a worker is started for.
pub struct Job {
    pub task: Task,
    /// Brings the other tasks of the workflow ID. Absent if there is no workflow ID.
    pub queue: Option<Feed>,
    /// The worker must not start before this is set.
    pub room: Option<CancellationToken>,
}

/// One worker process, from before its start until it is gone.
struct Session {
    id: u64,
    /// `None` for a task that does not say which workflow it is for.
    workflow: Option<WorkflowKey>,
    /// `None` once the session gets no more tasks.
    tasks: Option<mpsc::UnboundedSender<Task>>,
    /// How many tasks it was given.
    given: u64,
    /// Since when it has finished all of them.
    idle_since: Option<Instant>,
    /// Whose place it takes while it is not idle.
    place: TaskKind,
    evict: CancellationToken,
    /// Set when the process is gone.
    gone: CancellationToken,
}

struct Sessions<F> {
    settings: Settings,
    run_worker: F,
    /// Without evicted sessions, which are replaced by one that waits for their end.
    sessions: Vec<Session>,
    workers: JoinSet<(u64, Option<Feed>)>,
    last_id: u64,
    idle_tx: mpsc::UnboundedSender<(u64, u64)>,
    /// No more tasks will come from the dispatcher.
    closed: bool,
}

/// Serves tasks until the dispatcher is closed after `shutdown`, and every worker is gone.
/// `run_worker` runs one worker until it is gone, and returns the queue it was given.
pub async fn run<S, F, W>(
    dispatcher: &Dispatcher<S>,
    settings: Settings,
    shutdown: impl Future,
    run_worker: F,
) where
    S: TaskSource,
    F: Fn(Job) -> W,
    W: Future<Output = Option<Feed>> + Send + 'static,
{
    let (idle_tx, mut idle_rx) = mpsc::unbounded_channel();
    let mut sessions = Sessions {
        settings,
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
    // How many requests to the dispatcher are open.
    let mut waiting: Vec<_> = sessions.settings.kinds.iter().map(|k| (*k, 0)).collect();
    tokio::pin!(shutdown);
    while !(sessions.closed && sessions.workers.is_empty()) {
        if let Some(tx) = &tx {
            for (kind, waiting) in &mut waiting {
                while *waiting < sessions.free(*kind) {
                    dispatcher.request_task(*kind, tx);
                    *waiting += 1;
                }
            }
        }
        let idle_end = sessions.next_idle_end();
        tokio::select! {
            _ = &mut shutdown, if tx.is_some() => tx = None,
            task = rx.recv(), if !sessions.closed => match task {
                Some(task) => {
                    let kind = task.response.kind();
                    for (_, waiting) in waiting.iter_mut().filter(|(k, _)| *k == kind) {
                        *waiting -= 1;
                    }
                    sessions.assign(task, kind);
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
    W: Future<Output = Option<Feed>> + Send + 'static,
{
    /// How many more tasks of a kind to ask for.
    fn free(&self, kind: TaskKind) -> usize {
        match self.settings.max_sessions {
            Some(max) => max.saturating_sub(self.busy(kind)),
            None => self.settings.max_polls,
        }
    }

    /// How many places of a kind are taken by sessions.
    fn busy(&self, kind: TaskKind) -> usize {
        self.sessions
            .iter()
            .filter(|s| s.idle_since.is_none() && s.place == kind)
            .count()
    }

    /// Gives a task to the session of its workflow ID, which is started if there is none. If that
    /// makes a session busy, it takes a place of the kind `place`.
    fn assign(&mut self, task: Task, place: TaskKind) {
        let workflow = self.workflow_of(&task.response);
        let session = self.sessions.iter_mut().find_map(|s| {
            let tasks = s.tasks.clone()?;
            (s.workflow == workflow).then_some((s, tasks))
        });
        let Some((session, tasks)) = session else {
            return self.start(workflow, task, place);
        };
        // Works even if the worker is on its way out: see `on_gone`.
        match tasks.send(task) {
            Ok(()) => {
                session.given += 1;
                if session.idle_since.take().is_some() {
                    session.place = place;
                }
            }
            Err(e) => {
                session.tasks = None;
                self.start(workflow, e.0, place);
            }
        }
    }

    fn start(&mut self, workflow: Option<WorkflowKey>, task: Task, place: TaskKind) {
        let kinds = self.settings.kinds.len();
        let room = match self.settings.max_sessions {
            Some(max) if self.sessions.len() >= kinds * max => self.evict(),
            _ => None,
        };
        self.last_id += 1;
        let id = self.last_id;
        let (tasks_tx, tasks) = mpsc::unbounded_channel();
        let session = Session {
            id,
            tasks: (workflow.is_some() && !self.closed).then_some(tasks_tx),
            given: 1,
            idle_since: None,
            place,
            evict: CancellationToken::new(),
            gone: CancellationToken::new(),
            workflow,
        };
        let idle_tx = self.idle_tx.clone();
        let queue = session.workflow.as_ref().map(|workflow| Feed {
            purpose: Purpose::Own,
            session: Some(Uuid::new_v5(
                &self.settings.scope,
                format!("{workflow:?}").as_bytes(),
            )),
            tasks,
            taken: 1,
            ended: false,
            tell: Box::new(move |event| {
                if let Event::Idle { taken } = event {
                    let _ = idle_tx.send((id, taken));
                }
            }),
            retire: CancellationToken::new(),
            evicted: session.evict.clone(),
        });
        info!(
            workflow_id = session.workflow_id(),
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
            workflow_id = session.workflow_id(),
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

    fn on_gone(&mut self, id: u64, queue: Option<Feed>) {
        let session = self.sessions.iter().position(|s| s.id == id);
        // Not found if it was evicted, and then it was given no more tasks.
        let Some(session) = session.map(|index| self.sessions.swap_remove(index)) else {
            return;
        };
        // Tasks that came while the worker was on its way out get another.
        if let Some(mut queue) = queue {
            while let Ok(task) = queue.tasks.try_recv() {
                if !task.is_expired() {
                    self.assign(task, session.place);
                }
            }
        }
    }

    fn next_idle_end(&self) -> Option<Instant> {
        let idle_timeout = self.settings.idle_timeout?;
        self.sessions
            .iter()
            .filter(|s| s.tasks.is_some())
            .filter_map(|s| s.idle_since)
            .min()
            .map(|since| since + idle_timeout)
    }

    /// Lets the workers exit that waited long enough for another task.
    fn end_idle(&mut self) {
        let Some(idle_timeout) = self.settings.idle_timeout else {
            return;
        };
        let now = Instant::now();
        for session in &mut self.sessions {
            if session
                .idle_since
                .is_some_and(|since| since + idle_timeout <= now)
                && session.tasks.take().is_some()
            {
                info!(
                    workflow_id = session.workflow_id(),
                    "Ending a session that had no task for a while"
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

    /// The workflow that started an activity, or that called a Nexus operation.
    fn workflow_of(&self, response: &Response) -> Option<WorkflowKey> {
        let key = match response {
            Response::Activity(task) => WorkflowKey {
                namespace: self.settings.namespace.clone(),
                workflow_id: task.workflow_execution.as_ref()?.workflow_id.clone(),
            },
            Response::Nexus(task) => {
                // Only the start of an operation has links.
                let Some(request::Variant::StartOperation(start)) = &task.request.as_ref()?.variant
                else {
                    return None;
                };
                start.links.iter().find_map(|link| {
                    match workflow_event_link_from_nexus(link).ok()?.variant? {
                        link::Variant::WorkflowEvent(event) => Some(WorkflowKey {
                            namespace: event.namespace,
                            workflow_id: event.workflow_id,
                        }),
                        _ => None,
                    }
                })?
            }
        };
        (!key.workflow_id.is_empty()).then_some(key)
    }
}

impl Session {
    /// For logs.
    fn workflow_id(&self) -> Option<&str> {
        self.workflow.as_ref().map(|w| w.workflow_id.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tasks::InFlight;
    use temporalio_client::tonic::Status;
    use temporalio_common::protos::temporal::api::{
        common::v1::WorkflowExecution,
        nexus::v1::{CancelOperationRequest, Link, Request, StartOperationRequest},
        workflowservice::v1::{PollActivityTaskQueueResponse, PollNexusTaskQueueResponse},
    };
    use tokio::{
        sync::{Mutex, oneshot},
        time::timeout,
    };

    /// Answers polls with the tasks of the test.
    struct FakeSource {
        activities: Mutex<mpsc::UnboundedReceiver<Task>>,
        nexus: Mutex<mpsc::UnboundedReceiver<Task>>,
    }

    impl TaskSource for FakeSource {
        async fn poll(&self, kind: TaskKind) -> Result<Option<Task>, Status> {
            let tasks = match kind {
                TaskKind::Activity => &self.activities,
                TaskKind::Nexus => &self.nexus,
            };
            match tasks.lock().await.recv().await {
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
        more: Option<Feed>,
        room: Option<CancellationToken>,
        end: oneshot::Sender<Option<Feed>>,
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
            (more.tell)(Event::Idle { taken: more.taken });
        }

        fn exit(self) {
            let _ = self.end.send(self.more);
        }
    }

    struct Fixture {
        activities: mpsc::UnboundedSender<Task>,
        nexus: mpsc::UnboundedSender<Task>,
        workers: mpsc::UnboundedReceiver<Worker>,
        shutdown: CancellationToken,
        served: tokio::task::JoinHandle<()>,
    }

    impl Fixture {
        fn new(max_sessions: impl Into<Option<usize>>, idle_timeout: Option<Duration>) -> Self {
            Self::serving(&[TaskKind::Activity], max_sessions, idle_timeout)
        }

        fn serving(
            kinds: &[TaskKind],
            max_sessions: impl Into<Option<usize>>,
            idle_timeout: Option<Duration>,
        ) -> Self {
            let max_sessions = max_sessions.into();
            let (activities, activities_rx) = mpsc::unbounded_channel();
            let (nexus, nexus_rx) = mpsc::unbounded_channel();
            let kinds = kinds.to_vec();
            let (started, workers) = mpsc::unbounded_channel();
            let shutdown = CancellationToken::new();
            let requested = shutdown.clone();
            let served = tokio::spawn(async move {
                let source = FakeSource {
                    activities: Mutex::new(activities_rx),
                    nexus: Mutex::new(nexus_rx),
                };
                let dispatcher = Dispatcher::start(source, true, true, 5);
                let settings = Settings {
                    scope: Uuid::nil(),
                    namespace: "default".to_string(),
                    kinds,
                    max_sessions,
                    max_polls: 5,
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
                    run(&dispatcher, settings, requested.cancelled(), run_worker),
                    close
                );
            });
            Self {
                activities,
                nexus,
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
            self.activities.send(task).unwrap();
        }

        /// The start of a Nexus operation if there is a link to its caller, a cancellation if not.
        fn send_nexus(&self, link: Option<&str>, token: &str) {
            let variant = match link {
                Some(url) => request::Variant::StartOperation(StartOperationRequest {
                    links: vec![Link {
                        url: url.to_string(),
                        r#type: "temporal.api.common.v1.Link.WorkflowEvent".to_string(),
                    }],
                    ..Default::default()
                }),
                None => request::Variant::CancelOperation(CancelOperationRequest::default()),
            };
            let response = PollNexusTaskQueueResponse {
                task_token: token.as_bytes().to_vec(),
                request: Some(Request {
                    variant: Some(variant),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let task = Task {
                inflight: InFlight::nexus(&response, LONG, Duration::ZERO),
                response: Response::Nexus(Box::new(response)),
            };
            self.nexus.send(task).unwrap();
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
        let mut f = Fixture::new(5, None);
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
    async fn a_nexus_operation_goes_to_the_session_of_its_caller() {
        let mut f = Fixture::serving(&[TaskKind::Activity, TaskKind::Nexus], 5, None);
        let link = |namespace: &str, id: &str| {
            format!(
                "temporal:///namespaces/{namespace}/workflows/{id}/run/history\
                 ?eventID=5&eventType=NexusOperationScheduled&referenceType=EventReference"
            )
        };
        f.send("w/1", "activity");
        let mut worker = f.worker().await;
        f.send_nexus(Some(&link("default", "w%2F1")), "operation");
        assert_eq!(worker.next().await.unwrap(), "operation");

        // The same ID in another namespace is another workflow, and a cancellation has no link.
        f.send_nexus(Some(&link("other", "w%2F1")), "other namespace");
        let other = f.worker().await;
        assert_eq!(other.token, "other namespace");
        assert!(other.more.is_some());
        for link in [Some("https://example.com"), None] {
            f.send_nexus(link, "no workflow");
            assert!(f.worker().await.more.is_none());
        }
    }

    #[tokio::test]
    async fn neither_kind_keeps_the_other_out() {
        let mut f = Fixture::serving(&[TaskKind::Activity, TaskKind::Nexus], 1, None);
        f.send("w1", "activity");
        let w1 = f.worker().await;
        f.send("w2", "waits");
        f.assert_no_worker().await;
        f.send_nexus(None, "nexus");
        let nexus = f.worker().await;
        assert_eq!(nexus.token, "nexus");
        assert!(nexus.room.is_none());
        // Both places are taken, so the idle session has to go.
        w1.finish_tasks();
        let w2 = f.worker().await;
        assert_eq!(w2.token, "waits");
        assert!(w2.room.is_some());
    }

    #[tokio::test]
    async fn at_the_limit_a_new_session_replaces_the_longest_idle() {
        let mut f = Fixture::new(2, None);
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
    async fn without_a_limit_no_session_is_replaced() {
        let mut f = Fixture::new(None, None);
        let mut workers = Vec::new();
        // More than there are polls at once, and all of them busy.
        for i in 0..20 {
            f.send(&format!("workflow {i}"), &format!("task {i}"));
            workers.push(f.worker().await);
        }
        assert!(workers.iter().all(|w| w.room.is_none()));
        f.send("workflow 0", "more");
        assert_eq!(workers[0].next().await.unwrap(), "more");
    }

    #[tokio::test]
    async fn an_idle_session_ends_and_the_next_task_gets_a_new_one() {
        let mut f = Fixture::new(5, Some(Duration::from_millis(100)));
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
        let mut f = Fixture::new(1, None);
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
        let mut f = Fixture::new(5, None);
        f.send("w1", "1");
        let mut worker = f.worker().await;
        f.shutdown.cancel();
        assert_eq!(worker.next().await, None);
        assert!(!f.served.is_finished());
        worker.exit();
        soon(f.served).await.unwrap();
    }
}
