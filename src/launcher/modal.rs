//! Runs workers in a sandbox on Modal, a service that runs containers and virtual machines.
//!
//! The launcher keeps one sandbox and starts each worker as a command in it. With a worker for
//! each task there is a command only while there is a task, so Modal's own idle timeout ends the
//! sandbox some time after the last task, and the next task gets a new one. That also cleans up
//! after a proxy that is gone: every command has a time limit, and once they have all ended the
//! sandbox is idle.
//!
//! Workers of a pool keep the sandbox from being idle. They are replaced before its lifetime is
//! over, and the first of the new ones gets a new sandbox.
//!
//! TODO: the workers of one sandbox are not kept apart. They run as the same user and share files
//! and processes, so one task can read, change or stop another. See section 8 of the spec.

use super::{BoxFuture, Launched, Launcher, Program, RunningWorker};
use crate::config::ModalConfig;
use anyhow::{Context, anyhow, bail};
use modal::{
    App, AppLookupParams, Client, ContainerProcess, ExecParams, Image, OutputStream, Sandbox,
    SandboxCreateParams, SandboxRuntime, Stdin,
};
use std::{
    collections::HashMap,
    io,
    os::unix::process::ExitStatusExt,
    process::ExitStatus,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, duplex},
    sync::{Mutex as AsyncMutex, watch},
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

/// Runs the worker in a session, and so a process group, of its own. The first line of output is
/// the id of that group. When the worker is gone, whatever it left in the group is killed.
///
/// The worker gets its input through descriptor 3, because a shell gives a background command an
/// empty input otherwise.
const RUN_WORKER: &str = r#"
exec 3<&0
setsid sh -c 'echo $$; exec "$@"' sh "$@" <&3 3<&- &
exec <&- 3<&-
wait $!
code=$?
kill -s KILL -- "-$!" 2>/dev/null
exit $code
"#;
const KILL_WORKER: &str = r#"kill -s KILL -- "-$1""#;

/// A sandbox this close to its idle timeout is not used any more, because it could end before
/// Modal sees the new worker.
const IDLE_MARGIN: Duration = Duration::from_secs(5);
/// Time to start a command in a sandbox that has run some before. If that is not enough, the
/// sandbox is probably gone.
const REUSE_TIMEOUT: Duration = Duration::from_secs(10);
const FIRST_START_TIMEOUT: Duration = Duration::from_secs(60);
/// Time to create a sandbox, without waiting for it to be up.
const CREATE_TIMEOUT: Duration = Duration::from_secs(60);
const PROBE_LIMIT: Duration = Duration::from_secs(60);
/// A worker without a time limit is not started in a sandbox that would leave it less time than
/// this, and the time it takes to replace it.
const MIN_POOLED_TIME: Duration = Duration::from_secs(60);
/// Time to kill one worker before the whole sandbox is ended.
const KILL_TIMEOUT: Duration = Duration::from_secs(10);
/// Time to read what a killed worker still wrote. Modal may have kept too much to read it all.
const KILLED_OUTPUT_TIMEOUT: Duration = Duration::from_secs(1);
/// How long the output may stay open after the input failed. It ends too if the worker exited.
const INPUT_FAILED_TIMEOUT: Duration = Duration::from_secs(5);
/// Exit code of a worker that was killed.
const KILLED: i32 = 128 + 9;
/// Input is sent to Modal in messages of at most this size.
const CHUNK: usize = 1024 * 1024;

pub struct ModalLauncher {
    command: Vec<String>,
    shared: Arc<Shared>,
}

struct Shared {
    client: Client,
    app: App,
    image: Image,
    env: HashMap<String, String>,
    config: ModalConfig,
    /// Time it takes to replace a worker.
    replace_time: Duration,
    /// The sandbox for the next worker. Locked while one is created, so that tasks that arrive
    /// together share it.
    current: AsyncMutex<Option<Current>>,
}

impl ModalLauncher {
    /// Signs in to Modal and runs a command in a first sandbox, to find out now whether everything
    /// is in place. Tasks that arrive soon use the same sandbox.
    pub async fn connect(
        program: Program,
        config: ModalConfig,
        replace_time: Duration,
    ) -> anyhow::Result<Self> {
        let env = program
            .env
            .into_iter()
            .map(|(name, value)| match value.into_string() {
                Ok(value) => Ok((name, value)),
                Err(_) => bail!("pass_env: the value of {name} is not valid UTF-8"),
            })
            .collect::<anyhow::Result<_>>()?;
        let client = Client::from_env().context("Modal")?;
        let app = client
            .app_from_name(
                &config.app,
                AppLookupParams {
                    create_if_missing: true,
                    ..Default::default()
                },
            )
            .await
            .context("could not sign in to Modal")?;
        let image = if config.image.starts_with("im-") {
            Image::from_id(&config.image)
        } else {
            Image::from_registry(&config.image)
        };
        // Modal keeps the result, so only the first start with an image takes long.
        image
            .build(&client, &app)
            .await
            .with_context(|| format!("Modal cannot use the image {}", config.image))?;
        let shared = Shared {
            client,
            app,
            image,
            env,
            config,
            replace_time,
            current: AsyncMutex::default(),
        };
        let shared = Arc::new(shared);
        let probe = vec!["true".to_string()];
        let mut probe = shared.clone().start(probe, Some(PROBE_LIMIT)).await?;
        let status = probe.worker.wait().await?;
        if !status.success() {
            bail!("the Modal sandbox does not work ({status}), see the output above");
        }
        Ok(Self {
            command: program.command,
            shared,
        })
    }
}

impl Launcher for ModalLauncher {
    fn launch(&self, limit: Option<Duration>) -> BoxFuture<'_, anyhow::Result<Launched>> {
        // In a task of its own, so that dropping the future does not cut off a call to Modal and
        // lose track of what it started. A worker nobody takes is dropped and so killed. A sandbox
        // stays for the next task.
        let start = tokio::spawn(self.shared.clone().start(self.command.clone(), limit));
        Box::pin(async { start.await.context("starting a worker on Modal failed")? })
    }
}

impl Shared {
    async fn start(
        self: Arc<Self>,
        command: Vec<String>,
        limit: Option<Duration>,
    ) -> anyhow::Result<Launched> {
        let needed = limit.unwrap_or(self.replace_time + MIN_POOLED_TIME);
        let mut lease = self.lease(needed).await?;
        let reused = lease.usage().used;
        let process = match self.exec(&lease, &command, limit).await {
            Ok(process) => process,
            // Most likely the sandbox is gone. Trying again is safe, no worker has the task yet.
            Err(e) if reused => {
                info!(sandbox = lease.sandbox.id(), error = %format!("{e:#}"), "Replacing the Modal sandbox");
                self.abandon(&lease).await;
                lease = self.lease(needed).await?;
                match self.exec(&lease, &command, limit).await {
                    Ok(process) => process,
                    Err(e) => {
                        self.abandon(&lease).await;
                        return Err(e);
                    }
                }
            }
            Err(e) => {
                self.abandon(&lease).await;
                return Err(e);
            }
        };
        lease.usage().used = true;
        let ends_at = Some(lease.ends_at);
        let id = process.exec_id().to_string();
        debug!(
            id,
            sandbox = lease.sandbox.id(),
            "Started a worker on Modal"
        );

        let (input, worker_input) = duplex(CHUNK);
        let (worker_output, output) = duplex(CHUNK);
        let (ended_tx, ended) = watch::channel(None);
        let kill = CancellationToken::new();
        let worker = ModalWorker {
            ended,
            kill: kill.clone(),
        };
        tokio::spawn(async move {
            let end = self
                .supervise(process, &lease, worker_input, worker_output, kill)
                .await;
            // Before the end is known, so that the sandbox counts as idle from then on.
            drop(lease);
            drop(self);
            ended_tx.send_replace(Some(end));
        });
        Ok(Launched {
            id,
            input: Box::new(input),
            output: Box::new(output),
            worker: Box::new(worker),
            ends_at,
        })
    }

    /// A sandbox that lasts at least this long.
    async fn lease(&self, needed: Duration) -> anyhow::Result<Lease> {
        let config = &self.config;
        let mut current = self.current.lock().await;
        if let Some(current) = current.as_ref()
            && current.usable(needed, config)
        {
            return Ok(Lease::new(current, config));
        }
        let params = SandboxCreateParams {
            // Modal's own default command takes 30s to end after the idle timeout, this one none.
            command: ["sleep", "infinity"].map(String::from).to_vec(),
            // A VM, because the output of a command is a pipe there. In a gVisor sandbox it is a
            // file, which keeps everything and which the SDK cannot use.
            runtime: Some(SandboxRuntime::Vm),
            cpu: Some(config.cpu),
            cpu_limit: Some(config.cpu),
            memory_mib: Some(config.memory_mib),
            memory_limit_mib: Some(config.memory_mib),
            timeout: Some(config.lifetime),
            idle_timeout: Some(config.idle_timeout),
            block_network: !config.network,
            regions: config.region.iter().cloned().collect(),
            ..Default::default()
        };
        let started = Instant::now();
        let create = self.client.create_sandbox(&self.app, &self.image, params);
        let sandbox = timeout(CREATE_TIMEOUT, create)
            .await
            .context("Modal took too long to create a sandbox")?
            .context("could not create a Modal sandbox")?;
        info!(sandbox = sandbox.id(), "Created a Modal sandbox");
        let new = Current {
            sandbox,
            started,
            usage: Arc::default(),
        };
        let lease = Lease::new(&new, config);
        *current = Some(new);
        Ok(lease)
    }

    /// Gives up on a sandbox that failed. Workers already in it can go on, but it gets no others.
    /// Without any it is ended now, in case a command still runs that the proxy lost sight of.
    async fn abandon(&self, lease: &Lease) {
        self.forget(lease).await;
        if lease.usage().workers == 1
            && let Err(e) = lease.sandbox.terminate().await
        {
            debug!(sandbox = lease.sandbox.id(), error = %e, "Could not end the Modal sandbox");
        }
    }

    /// Makes sure that no other worker is started in this sandbox.
    async fn forget(&self, lease: &Lease) {
        self.current
            .lock()
            .await
            .take_if(|c| c.sandbox.id() == lease.sandbox.id());
    }

    async fn exec(
        &self,
        lease: &Lease,
        command: &[String],
        limit: Option<Duration>,
    ) -> anyhow::Result<ContainerProcess> {
        let command = ["sh", "-c", RUN_WORKER, "worker"]
            .map(String::from)
            .into_iter()
            .chain(command.iter().cloned());
        let limit = limit.unwrap_or_else(|| lease.ends_at.duration_since(Instant::now()));
        let params = ExecParams {
            env: self.env.clone(),
            timeout: Some(whole_seconds(limit)),
            ..Default::default()
        };
        let time = if lease.usage().used {
            REUSE_TIMEOUT
        } else {
            FIRST_START_TIMEOUT
        };
        match timeout(time, lease.sandbox.exec(command, params)).await {
            Ok(started) => started.context("could not start a command in the Modal sandbox"),
            Err(_) => Err(anyhow!("the Modal sandbox does not respond")),
        }
    }

    /// Carries the worker's streams until it is gone, and kills it when asked to.
    async fn supervise(
        &self,
        process: ContainerProcess,
        lease: &Lease,
        input: impl AsyncRead + Unpin,
        output: impl AsyncWrite + Unpin,
        kill: CancellationToken,
    ) -> Result<ExitStatus, String> {
        let (group_tx, group) = watch::channel(None);
        let killed = CancellationToken::new();
        let serve = serve(process, input, output, group_tx, &kill, &killed);
        tokio::pin!(serve);
        let served = tokio::select! {
            served = &mut serve => served,
            _ = kill.cancelled() => {
                let end = async { tokio::join!(kill_group(&lease.sandbox, group, &killed), &mut serve).1 };
                match timeout(KILL_TIMEOUT, end).await {
                    Ok(served) => served,
                    Err(_) => {
                        warn!(
                            sandbox = lease.sandbox.id(),
                            "Could not kill a worker, ending its Modal sandbox and every worker in it"
                        );
                        self.forget(lease).await;
                        lease.sandbox.terminate().await.map_err(|e| e.to_string())?;
                        return Ok(exit_status(KILLED));
                    }
                }
            }
        };
        match served {
            Ok(code) => Ok(exit_status(code)),
            Err(e) => {
                // Whatever is wrong with the sandbox, the next task should not find out as well.
                self.abandon(lease).await;
                Err(format!("lost the connection to the Modal sandbox: {e}"))
            }
        }
    }
}

/// The sandbox new workers go to.
struct Current {
    sandbox: Sandbox,
    started: Instant,
    usage: Arc<Mutex<Usage>>,
}

impl Current {
    fn usable(&self, needed: Duration, config: &ModalConfig) -> bool {
        usable(
            self.started.elapsed(),
            lock(&self.usage).idle_for(),
            needed,
            config,
        )
    }
}

/// Whether a sandbox still runs, as far as its timeouts tell, and lasts as long as the worker may
/// need. A worker that may need more than a whole lifetime gets a new one.
fn usable(age: Duration, idle: Duration, needed: Duration, config: &ModalConfig) -> bool {
    age + needed <= config.lifetime && idle + IDLE_MARGIN < config.idle_timeout
}

/// What has run and runs in a sandbox.
struct Usage {
    /// A command was started in it, so it is up.
    used: bool,
    workers: usize,
    /// When a worker last started or ended.
    changed: Instant,
}

impl Default for Usage {
    fn default() -> Self {
        Self {
            used: false,
            workers: 0,
            changed: Instant::now(),
        }
    }
}

impl Usage {
    fn idle_for(&self) -> Duration {
        if self.workers > 0 {
            Duration::ZERO
        } else {
            self.changed.elapsed()
        }
    }
}

/// Counts as a worker in the sandbox until it is dropped.
struct Lease {
    sandbox: Sandbox,
    usage: Arc<Mutex<Usage>>,
    /// When Modal ends the sandbox at the latest.
    ends_at: Instant,
}

impl Lease {
    fn new(current: &Current, config: &ModalConfig) -> Self {
        lock(&current.usage).workers += 1;
        Self {
            sandbox: current.sandbox.clone(),
            usage: current.usage.clone(),
            ends_at: current.started + config.lifetime,
        }
    }

    fn usage(&self) -> MutexGuard<'_, Usage> {
        lock(&self.usage)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut usage = self.usage();
        usage.workers -= 1;
        usage.changed = Instant::now();
    }
}

fn lock(usage: &Mutex<Usage>) -> MutexGuard<'_, Usage> {
    usage.lock().expect("usage lock poisoned")
}

struct ModalWorker {
    ended: watch::Receiver<Option<Result<ExitStatus, String>>>,
    kill: CancellationToken,
}

impl RunningWorker for ModalWorker {
    fn wait(&mut self) -> BoxFuture<'_, io::Result<ExitStatus>> {
        Box::pin(async {
            match self.ended.wait_for(Option::is_some).await.as_deref() {
                Ok(Some(Ok(status))) => Ok(*status),
                Ok(Some(Err(e))) => Err(io::Error::other(e.clone())),
                _ => Err(io::Error::other("nobody looks after the worker any more")),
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

impl Drop for ModalWorker {
    fn drop(&mut self) {
        self.kill.cancel();
    }
}

/// Carries a worker's streams until its output ends or it is killed, then returns its exit code.
async fn serve(
    mut process: ContainerProcess,
    input: impl AsyncRead + Unpin,
    output: impl AsyncWrite + Unpin,
    group: watch::Sender<Option<String>>,
    kill: &CancellationToken,
    killed: &CancellationToken,
) -> modal::Result<i32> {
    {
        let feed = async {
            match send_input(input, &mut process.stdin).await {
                // The worker may well go on without input.
                Ok(()) => std::future::pending().await,
                Err(e) => {
                    sleep(INPUT_FAILED_TIMEOUT).await;
                    e
                }
            }
        };
        let read = async {
            tokio::try_join!(
                receive_output(&mut process.stdout, output, group, kill),
                copy_errors(&mut process.stderr),
            )
        };
        tokio::select! {
            read = read => { read?; }
            _ = killed_for(killed, KILLED_OUTPUT_TIMEOUT) => return Ok(KILLED),
            e = feed => return Err(e),
        }
    }
    process.wait().await
}

async fn killed_for(killed: &CancellationToken, time: Duration) {
    killed.cancelled().await;
    sleep(time).await;
}

async fn send_input(mut input: impl AsyncRead + Unpin, stdin: &mut Stdin) -> modal::Result<()> {
    let mut chunk = vec![0; CHUNK];
    loop {
        match input.read(&mut chunk).await {
            Ok(0) | Err(_) => return stdin.close().await,
            Ok(n) => stdin.write(&chunk[..n]).await?,
        }
    }
}

/// Passes the worker's output on, except for the line in front of it that names its process group.
async fn receive_output(
    stdout: &mut OutputStream,
    mut output: impl AsyncWrite + Unpin,
    group: watch::Sender<Option<String>>,
    kill: &CancellationToken,
) -> modal::Result<()> {
    let mut line = Some(Vec::new());
    while let Some(mut chunk) = stdout.next_chunk().await? {
        if let Some(mut start) = line.take() {
            start.append(&mut chunk);
            let Some(end) = start.iter().position(|&b| b == b'\n') else {
                line = Some(start);
                continue;
            };
            chunk = start.split_off(end + 1);
            let id = String::from_utf8_lossy(&start[..end]).into_owned();
            group.send_replace(Some(id));
        }
        // Once nobody reads any more, the rest is still taken from Modal. All streams of a sandbox
        // share a connection, and what is left on it would hold up the others.
        tokio::select! {
            _ = output.write_all(&chunk) => {}
            _ = kill.cancelled() => {}
        }
    }
    Ok(())
}

async fn copy_errors(stderr: &mut OutputStream) -> modal::Result<()> {
    let mut own = tokio::io::stderr();
    while let Some(chunk) = stderr.next_chunk().await? {
        let _ = own.write_all(&chunk).await;
        let _ = own.flush().await;
    }
    Ok(())
}

/// Kills a worker's process group as soon as its id is known, and says so once it is done.
async fn kill_group(
    sandbox: &Sandbox,
    mut group: watch::Receiver<Option<String>>,
    killed: &CancellationToken,
) {
    let Ok(id) = group.wait_for(Option::is_some).await.map(|id| id.clone()) else {
        return; // The worker is gone.
    };
    let command = ["sh", "-c", KILL_WORKER, "kill"].map(String::from);
    let params = ExecParams {
        timeout: Some(KILL_TIMEOUT),
        ..Default::default()
    };
    let run = async {
        let kill = sandbox.exec(command.into_iter().chain(id), params).await?;
        kill.wait().await
    };
    match run.await {
        // It fails if the group is gone already.
        Ok(_) => killed.cancel(),
        Err(e) => {
            warn!(sandbox = sandbox.id(), error = %e, "Could not run a command to kill a worker")
        }
    }
}

/// Modal only takes whole seconds. Rounded up, so that the proxy's own deadline comes first.
fn whole_seconds(limit: Duration) -> Duration {
    Duration::from_secs(limit.as_secs() + 1)
}

/// The status of a local process that exited with this code. A code of 128 and more is how Modal
/// reports a signal.
fn exit_status(code: i32) -> ExitStatus {
    ExitStatus::from_raw((code & 0xff) << 8)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> ModalConfig {
        ModalConfig {
            image: "debian:trixie-slim".to_string(),
            app: "temporal-secure-activity-proxy-test".to_string(),
            region: None,
            cpu: 1.0,
            memory_mib: 1024,
            idle_timeout: Duration::from_secs(20),
            lifetime: Duration::from_secs(600),
            network: false,
        }
    }

    #[test]
    fn sandbox_is_used_again_only_while_it_lasts() {
        for (age, idle, limit, want) in [
            (100, 0, 500, true),
            (101, 0, 500, false),
            (100, 14, 10, true),
            (100, 15, 10, false),
        ] {
            let [age, idle, limit] = [age, idle, limit].map(Duration::from_secs);
            assert_eq!(
                usable(age, idle, limit, &config()),
                want,
                "{age:?} {idle:?} {limit:?}"
            );
        }
    }

    // The tests below need an account on Modal and are run with `cargo test -- --ignored`.

    /// A launcher whose workers run a script.
    async fn connect(script: &str) -> ModalLauncher {
        let program = Program {
            command: ["bash", "-c", script].map(String::from).to_vec(),
            env: vec![("PASSED".to_string(), "a value".into())],
        };
        ModalLauncher::connect(program, config(), Duration::from_secs(30))
            .await
            .unwrap()
    }

    async fn launch(launcher: &ModalLauncher) -> Launched {
        launcher.launch(Some(MINUTE)).await.unwrap()
    }

    async fn soon<T>(what: impl Future<Output = T>) -> T {
        timeout(Duration::from_secs(20), what)
            .await
            .expect("should not take this long")
    }

    async fn line(launched: &mut Launched) -> String {
        let mut line = Vec::new();
        loop {
            match soon(launched.output.read_u8()).await.unwrap() {
                b'\n' => return String::from_utf8(line).unwrap(),
                byte => line.push(byte),
            }
        }
    }

    const MINUTE: Duration = Duration::from_secs(60);

    #[tokio::test]
    #[ignore = "needs Modal"]
    async fn worker_talks_over_its_streams_and_exits_when_input_closes() {
        let launcher = connect("echo $PASSED; cat; exit 3").await;
        let mut launched = launch(&launcher).await;
        assert_eq!(line(&mut launched).await, "a value");
        let sent: Vec<u8> = (0..3_000_000u32).map(|i| (i % 251) as u8).collect();
        let mut received = Vec::new();
        let send = async {
            launched.input.write_all(&sent).await.unwrap();
            drop(launched.input);
        };
        soon(async { tokio::join!(send, launched.output.read_to_end(&mut received)) })
            .await
            .1
            .unwrap();
        assert!(received == sent, "{} bytes came back", received.len());
        assert_eq!(soon(launched.worker.wait()).await.unwrap().code(), Some(3));
        soon(launched.worker.kill()).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs Modal"]
    async fn killing_or_dropping_ends_one_worker_with_what_it_started() {
        // Each worker first says which sandbox it is in and how many processes sleep there. The
        // sandbox itself has one.
        let script = "echo $MODAL_SANDBOX_ID; cat /proc/[0-9]*/stat | grep -c '(sleep) [^Z]'
            sleep 600 & read; echo still here; wait";
        let launcher = connect(script).await;
        let mut other = launch(&launcher).await;
        let sandbox = line(&mut other).await;
        assert_eq!(line(&mut other).await, "1");
        for kill in [true, false] {
            let mut launched = launch(&launcher).await;
            assert_eq!(line(&mut launched).await, sandbox);
            assert_eq!(line(&mut launched).await, "2");
            if kill {
                soon(launched.worker.kill()).await.unwrap();
                assert!(!soon(launched.worker.wait()).await.unwrap().success());
            } else {
                drop(launched.worker);
            }
            let mut rest = Vec::new();
            soon(launched.output.read_to_end(&mut rest)).await.unwrap();
        }
        other.input.write_all(b"\n").await.unwrap();
        assert_eq!(line(&mut other).await, "still here");
        soon(other.worker.kill()).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs Modal"]
    async fn kills_a_worker_whose_output_nobody_reads() {
        let launcher = connect("echo $MODAL_SANDBOX_ID; exec cat /dev/zero").await;
        let mut launched = launch(&launcher).await;
        let sandbox = line(&mut launched).await;
        sleep(Duration::from_secs(2)).await;
        soon(launched.worker.kill()).await.unwrap();
        // Without having to end the sandbox.
        let mut next = launch(&launcher).await;
        assert_eq!(line(&mut next).await, sandbox);
        soon(next.worker.kill()).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs Modal"]
    async fn sandbox_ends_when_it_had_no_worker_for_a_while() {
        let launcher = connect("echo $MODAL_SANDBOX_ID; sleep 25").await;
        let mut launched = launch(&launcher).await;
        let id = line(&mut launched).await;
        let sandbox = launcher.shared.client.sandbox_from_id(id.as_str());
        // Longer than the idle timeout.
        let status = timeout(MINUTE, launched.worker.wait()).await.unwrap();
        assert!(status.unwrap().success());
        assert_eq!(sandbox.poll().await.unwrap(), None);
        sleep(config().idle_timeout + Duration::from_secs(8)).await;
        assert!(sandbox.poll().await.unwrap().is_some());
    }

    #[tokio::test]
    #[ignore = "needs Modal"]
    async fn replaces_a_sandbox_that_is_gone() {
        let launcher = connect("echo $MODAL_SANDBOX_ID; sleep 600").await;
        let mut lost = launch(&launcher).await;
        let first = line(&mut lost).await;
        let sandbox = launcher.shared.client.sandbox_from_id(first.as_str());
        sandbox.terminate().await.unwrap();
        let mut next = launch(&launcher).await;
        assert_ne!(line(&mut next).await, first);
        soon(next.worker.kill()).await.unwrap();
        let end = soon(lost.worker.wait()).await;
        assert!(!end.is_ok_and(|status| status.success()));
    }

    #[tokio::test]
    #[ignore = "needs Modal"]
    async fn workers_without_a_limit_share_a_sandbox_that_does_not_end_soon() {
        let launcher = connect("echo $MODAL_SANDBOX_ID; sleep 600").await;
        let mut first = launcher.launch(None).await.unwrap();
        let mut second = launcher.launch(None).await.unwrap();
        let sandbox = line(&mut first).await;
        assert_eq!(line(&mut second).await, sandbox);
        assert_eq!(first.ends_at, second.ends_at);
        assert!(first.ends_at.unwrap() > Instant::now() + config().lifetime / 2);
        // As if most of the lifetime was over.
        launcher
            .shared
            .current
            .lock()
            .await
            .as_mut()
            .unwrap()
            .started -= config().lifetime * 9 / 10;
        let mut third = launcher.launch(None).await.unwrap();
        assert_ne!(line(&mut third).await, sandbox);
        for mut worker in [first.worker, second.worker, third.worker] {
            soon(worker.kill()).await.unwrap();
        }
    }
}
