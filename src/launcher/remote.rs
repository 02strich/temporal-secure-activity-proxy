//! What the launchers for other machines have in common: for each worker, a
//! background task of the proxy carries its streams and ends the sandbox it runs in. A sandbox can
//! be shared by workers of several proxies. The last one to leave ends it.

use super::{BoxFuture, Launched, Program, RunningWorker};
use anyhow::{Context, anyhow, bail, ensure};
use std::{
    collections::HashMap, fmt::Debug, io, os::unix::process::ExitStatusExt, process::ExitStatus,
    sync::Arc, time::Duration,
};
use tokio::{
    io::{AsyncReadExt, DuplexStream},
    sync::watch,
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use uuid::Uuid;

/// Time for each of the steps that start and end a sandbox.
pub const STEP_TIMEOUT: Duration = Duration::from_secs(60);
/// Time to kill a worker in a shared sandbox before the whole sandbox is ended.
const LEAVE_TIMEOUT: Duration = Duration::from_secs(10);
/// Wait before looking for a shared sandbox again that was just ending.
const RETRY_DELAY: Duration = Duration::from_millis(500);

const SHARED: &str = include_str!("shared.sh");
/// How the script says that no other worker is in the sandbox.
const LAST: i32 = 3;

/// The program's environment, for a service that takes only text.
pub fn env(program: &Program) -> anyhow::Result<HashMap<String, String>> {
    program
        .env
        .iter()
        .map(|(name, value)| match value.to_str() {
            Some(value) => Ok((name.clone(), value.to_string())),
            None => bail!("pass_env: the value of {name} is not valid UTF-8"),
        })
        .collect()
}

/// A service that runs sandboxes on other machines.
pub trait Service: Send + Sync + Sized + 'static {
    type Sandbox: Send + Sync + 'static;

    /// Creates a sandbox. `None` if there already is one with this name. Must not leave a sandbox
    /// behind when it fails.
    fn create(
        &self,
        name: Option<&str>,
        limit: Option<Duration>,
    ) -> impl Future<Output = anyhow::Result<Option<Self::Sandbox>>> + Send;

    /// Looks for a running sandbox that was created with this name.
    fn find(&self, name: &str)
    -> impl Future<Output = anyhow::Result<Found<Self::Sandbox>>> + Send;

    /// Starts a command in a sandbox.
    fn run(
        &self,
        sandbox: &Self::Sandbox,
        command: Vec<String>,
    ) -> impl Future<Output = anyhow::Result<Process>> + Send;

    /// Ends a sandbox and everything in it.
    fn end(&self, sandbox: &Self::Sandbox) -> impl Future<Output = ()> + Send;

    /// Names a sandbox in logs.
    fn id(sandbox: &Self::Sandbox) -> String;

    /// When a sandbox ends by itself, if it does.
    fn ends_at(sandbox: &Self::Sandbox) -> Option<Instant>;
}

pub enum Found<S> {
    Sandbox(S),
    /// It ends too soon to start another worker in it.
    EndsSoon,
    /// There is none, or it is just ending.
    Gone,
}

/// A command that runs in a sandbox.
pub struct Process {
    /// The proxy's ends of its streams.
    pub input: DuplexStream,
    pub output: DuplexStream,
    /// Carries the streams and returns the exit code, or how the connection was lost.
    pub serve: BoxFuture<'static, Result<i32, String>>,
}

/// Starts a worker in a sandbox of its own, which ends with it.
pub async fn start<S: Service>(
    service: Arc<S>,
    command: Vec<String>,
    limit: Option<Duration>,
) -> anyhow::Result<Launched> {
    let sandbox = service
        .create(None, limit)
        .await?
        .context("a sandbox without a name cannot exist already")?;
    let process = match service.run(&sandbox, command).await {
        Ok(process) => process,
        Err(e) => {
            service.end(&sandbox).await;
            return Err(e);
        }
    };
    let (id, ends_at) = (S::id(&sandbox), S::ends_at(&sandbox));
    let end = async move { service.end(&sandbox).await };
    Ok(spawn_task(id, ends_at, process, end))
}

/// Starts a worker in the sandbox that it shares with workers of other proxies. It is created if
/// there is none, and ends with the last of them. The sandbox has one of the two `names`, so that
/// there can be a new one while an old one is about to end.
pub async fn start_shared<S: Service>(
    service: Arc<S>,
    names: [String; 2],
    command: Vec<String>,
) -> anyhow::Result<Launched> {
    let give_up = Instant::now() + STEP_TIMEOUT;
    let mut current = 0;
    loop {
        let (name, other) = (&names[current], &names[1 - current]);
        let found = match service.create(Some(name), None).await? {
            Some(sandbox) => match service.find(other).await {
                // Others already use that one. This one may have been free only because the old
                // one just ended.
                Ok(Found::Sandbox(_)) => {
                    leave(&*service, &sandbox, &Uuid::new_v4().to_string(), true).await;
                    Found::EndsSoon
                }
                Ok(_) => return join(service, sandbox, true, command).await,
                Err(e) => {
                    service.end(&sandbox).await;
                    return Err(e);
                }
            },
            None => service.find(name).await?,
        };
        match found {
            Found::Sandbox(sandbox) => {
                match join(service.clone(), sandbox, false, command.clone()).await {
                    Ok(launched) => return Ok(launched),
                    Err(e) => debug!("Could not join the shared sandbox {name}: {e:#}"),
                }
            }
            Found::EndsSoon => current = 1 - current,
            Found::Gone => {}
        }
        ensure!(
            Instant::now() < give_up,
            "the shared sandbox {name} neither works nor goes away"
        );
        sleep(RETRY_DELAY).await;
    }
}

/// Starts a worker in a shared sandbox, unless that is about to end.
async fn join<S: Service>(
    service: Arc<S>,
    sandbox: S::Sandbox,
    created: bool,
    command: Vec<String>,
) -> anyhow::Result<Launched> {
    let worker = Uuid::new_v4().to_string();
    let run = script("run", &worker).into_iter().chain(command);
    let process = match service.run(&sandbox, run.collect()).await {
        Ok(process) => process,
        Err(e) => {
            leave(&*service, &sandbox, &worker, created).await;
            return Err(e);
        }
    };
    let (id, ends_at) = (S::id(&sandbox), S::ends_at(&sandbox));
    let end = async move { leave(&*service, &sandbox, &worker, created).await };
    let mut launched = spawn_task(id, ends_at, process, end);
    let answer = timeout(STEP_TIMEOUT, launched.output.read_u8()).await;
    if !matches!(answer, Ok(Ok(b'J'))) {
        launched.worker.kill().await?;
        bail!("the shared sandbox takes no more workers");
    }
    info!(id = launched.id, created, "Using a shared sandbox");
    Ok(launched)
}

/// Kills a worker in a shared sandbox, and ends that if there is no other. In doubt it is ended,
/// because nobody else might do it.
async fn leave<S: Service>(service: &S, sandbox: &S::Sandbox, worker: &str, created: bool) {
    let mut command = script("leave", worker);
    if created {
        command.push("created".to_string());
    }
    let left = async {
        let process = service.run(sandbox, command).await?;
        // Kept open, because closing the input could count as a failure.
        let _streams = (process.input, process.output);
        process.serve.await.map_err(|e| anyhow!(e))
    };
    match timeout(LEAVE_TIMEOUT, left).await {
        Ok(Ok(0)) => {
            return debug!(id = S::id(sandbox), "Others still use the shared sandbox");
        }
        Ok(Ok(LAST)) => {}
        Ok(Ok(code)) => warn!(code, "Could not leave a shared sandbox, ending it"),
        Ok(Err(e)) => debug!("Could not leave a shared sandbox, ending it: {e:#}"),
        Err(_) => warn!("A shared sandbox does not respond, ending it"),
    }
    service.end(sandbox).await;
}

fn script(action: &str, worker: &str) -> Vec<String> {
    ["sh", "-c", SHARED, "shared", action, worker]
        .map(String::from)
        .to_vec()
}

/// What to name the shared sandboxes of a session after. Different if the sandbox would be.
pub fn shared_names(session: Uuid, settings: &impl Debug) -> [Uuid; 2] {
    [0, 1].map(|n| Uuid::new_v5(&session, format!("{n} {settings:?}").as_bytes()))
}

/// Spawns the background task of a worker that was just started in the sandbox `id`. The task
/// carries its streams until that is done or the worker is to be killed, and then runs `end`, which
/// ends the worker for good. `ends_at` is when the sandbox ends by itself, if it does.
fn spawn_task(
    id: String,
    ends_at: Option<Instant>,
    process: Process,
    end: impl Future<Output = ()> + Send + 'static,
) -> Launched {
    let (ended_tx, ended) = watch::channel(None);
    let kill = CancellationToken::new();
    let worker = RemoteWorker {
        ended,
        kill: kill.clone(),
    };
    tokio::spawn(async move {
        let status = tokio::select! {
            served = process.serve => served.map(exit_status),
            _ = kill.cancelled() => Ok(exit_status(128 + 9)),
        };
        // Before the end is known, because the proxy may exit right after that.
        end.await;
        ended_tx.send_replace(Some(status));
    });
    Launched {
        id,
        input: Box::new(process.input),
        output: Box::new(process.output),
        worker: Box::new(worker),
        ends_at,
    }
}

struct RemoteWorker {
    ended: watch::Receiver<Option<Result<ExitStatus, String>>>,
    kill: CancellationToken,
}

impl RunningWorker for RemoteWorker {
    fn wait(&mut self) -> BoxFuture<'_, io::Result<ExitStatus>> {
        Box::pin(async {
            match self.ended.wait_for(Option::is_some).await.as_deref() {
                Ok(Some(Ok(status))) => Ok(*status),
                Ok(Some(Err(e))) => Err(io::Error::other(e.clone())),
                _ => Err(io::Error::other(
                    "the background task of the worker is gone",
                )),
            }
        })
    }

    fn kill(&mut self) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async {
            self.kill.cancel();
            self.wait().await.map(|_| ())
        })
    }
}

impl Drop for RemoteWorker {
    fn drop(&mut self) {
        self.kill.cancel();
    }
}

/// The status of a local process that exited with this code. A code of 128 and more is how a signal
/// is reported.
fn exit_status(code: i32) -> ExitStatus {
    ExitStatus::from_raw((code & 0xff) << 8)
}

/// Sharing a sandbox, with directories on this machine that stand for sandboxes.
#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::{
        process::Stdio,
        sync::{
            Mutex, MutexGuard,
            atomic::{AtomicBool, Ordering},
        },
    };
    use tempfile::TempDir;
    use tokio::{
        io::{AsyncWriteExt, copy, duplex},
        process::Command,
    };

    #[derive(Default)]
    struct Local(Mutex<State>);

    #[derive(Default)]
    struct State {
        sandboxes: HashMap<String, Arc<LocalSandbox>>,
        created: usize,
    }

    struct LocalSandbox {
        name: String,
        dir: TempDir,
        ended: CancellationToken,
        ends_soon: AtomicBool,
    }

    impl Local {
        fn state(&self) -> MutexGuard<'_, State> {
            self.0.lock().unwrap()
        }
    }

    impl Service for Local {
        type Sandbox = Arc<LocalSandbox>;

        async fn create(
            &self,
            name: Option<&str>,
            _limit: Option<Duration>,
        ) -> anyhow::Result<Option<Self::Sandbox>> {
            let name = name.unwrap().to_string();
            let mut state = self.state();
            if state.sandboxes.contains_key(&name) {
                return Ok(None);
            }
            let sandbox = Arc::new(LocalSandbox {
                name: name.clone(),
                dir: TempDir::new()?,
                ended: CancellationToken::new(),
                ends_soon: AtomicBool::new(false),
            });
            state.sandboxes.insert(name, sandbox.clone());
            state.created += 1;
            Ok(Some(sandbox))
        }

        async fn find(&self, name: &str) -> anyhow::Result<Found<Self::Sandbox>> {
            let sandbox = self.state().sandboxes.get(name).cloned();
            Ok(match sandbox {
                Some(sandbox) if sandbox.ends_soon.load(Ordering::Relaxed) => Found::EndsSoon,
                Some(sandbox) => Found::Sandbox(sandbox),
                None => Found::Gone,
            })
        }

        async fn run(
            &self,
            sandbox: &Self::Sandbox,
            command: Vec<String>,
        ) -> anyhow::Result<Process> {
            ensure!(!sandbox.ended.is_cancelled(), "it is gone");
            let dir = sandbox.dir.path().to_str().unwrap();
            let command = command
                .iter()
                .map(|arg| arg.replace("/tmp/.temporal-secure-activity-proxy", dir));
            let command: Vec<_> = command.collect();
            let mut child = Command::new(&command[0])
                .args(&command[1..])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?;
            let (input, mut worker_input) = duplex(1024);
            let (mut worker_output, output) = duplex(1024);
            let (mut stdin, mut stdout) = (child.stdin.take(), child.stdout.take().unwrap());
            let ended = sandbox.ended.clone();
            let serve = async move {
                tokio::spawn(async move {
                    let _ = copy(&mut worker_input, stdin.as_mut().unwrap()).await;
                });
                tokio::select! {
                    _ = copy(&mut stdout, &mut worker_output) => {}
                    _ = ended.cancelled() => return Err("it ended".to_string()),
                }
                let status = child.wait().await.map_err(|e| e.to_string())?;
                Ok(status.code().unwrap_or(1))
            };
            Ok(Process {
                input,
                output,
                serve: Box::pin(serve),
            })
        }

        async fn end(&self, sandbox: &Self::Sandbox) {
            sandbox.ended.cancel();
            let mut state = self.state();
            let current = state.sandboxes.get(&sandbox.name);
            if current.is_some_and(|current| Arc::ptr_eq(current, sandbox)) {
                state.sandboxes.remove(&sandbox.name);
            }
        }

        fn id(sandbox: &Self::Sandbox) -> String {
            sandbox.dir.path().display().to_string()
        }

        fn ends_at(_sandbox: &Self::Sandbox) -> Option<Instant> {
            None
        }
    }

    async fn worker(service: &Arc<Local>, script: &str) -> Launched {
        let command = ["sh", "-c", script].map(String::from).to_vec();
        timeout(
            Duration::from_secs(30),
            start_shared(service.clone(), ["a", "b"].map(String::from), command),
        )
        .await
        .expect("should not take this long")
        .unwrap()
    }

    async fn echo(worker: &mut Launched) {
        worker.input.write_all(b"x").await.unwrap();
        let answer = timeout(Duration::from_secs(5), worker.output.read_u8()).await;
        assert_eq!(answer.unwrap().unwrap(), b'x');
    }

    #[tokio::test]
    async fn a_shared_sandbox_ends_with_its_last_worker() {
        let service = Arc::new(Local::default());
        let mut first = worker(&service, "sleep 600 & cat").await;
        let mut second = worker(&service, "cat").await;
        assert_eq!(first.id, second.id);
        echo(&mut first).await;
        first.worker.kill().await.unwrap();
        let mut rest = Vec::new();
        // The background process would keep this open.
        first.output.read_to_end(&mut rest).await.unwrap();
        echo(&mut second).await;

        // One that exits itself, while there is another.
        let mut third = worker(&service, "exit 4").await;
        assert_eq!(third.worker.wait().await.unwrap().code(), Some(4));
        echo(&mut second).await;
        drop(second.input);
        assert!(second.worker.wait().await.unwrap().success());
        assert!(service.state().sandboxes.is_empty());
        assert_eq!(service.state().created, 1);
        assert_ne!(worker(&service, "cat").await.id, first.id);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn no_worker_joins_a_sandbox_that_ends() {
        let service = Arc::new(Local::default());
        let mut proxies = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let service = service.clone();
            proxies.spawn(async move {
                for _ in 0..15 {
                    let mut worker = worker(&service, "cat").await;
                    echo(&mut worker).await;
                    sleep(Duration::from_millis(20)).await;
                    echo(&mut worker).await;
                    worker.worker.kill().await.unwrap();
                }
            });
        }
        while let Some(proxy) = proxies.join_next().await {
            proxy.unwrap();
        }
        assert!(service.state().sandboxes.is_empty());
    }

    #[tokio::test]
    async fn workers_move_together_when_a_sandbox_ends_soon() {
        let service = Arc::new(Local::default());
        let mut old = worker(&service, "cat").await;
        service.state().sandboxes["a"]
            .ends_soon
            .store(true, Ordering::Relaxed);
        let mut first = worker(&service, "cat").await;
        assert_ne!(first.id, old.id);
        let second = worker(&service, "cat").await;
        assert_eq!(second.id, first.id);
        old.worker.kill().await.unwrap();
        // The first name is free now, but the others are in the second sandbox.
        let third = worker(&service, "cat").await;
        assert_eq!(third.id, first.id);
        echo(&mut first).await;
        assert_eq!(service.state().sandboxes.len(), 1);
    }

    #[tokio::test]
    async fn a_crashed_worker_does_not_keep_the_sandbox() {
        let service = Arc::new(Local::default());
        let mut worker = worker(&service, "cat").await;
        let workers = std::path::Path::new(&worker.id).join("workers");
        // Larger than any process id.
        std::fs::write(workers.join("crashed"), "99999999 99999999\n").unwrap();
        worker.worker.kill().await.unwrap();
        assert!(service.state().sandboxes.is_empty());
    }
}
