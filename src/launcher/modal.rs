//! Runs workers on Modal, a service that runs containers and virtual machines. Every worker gets a
//! virtual machine of its own, which Modal calls a sandbox. It is ended with the worker, and by
//! Modal itself after a time limit, which covers a proxy that is gone.

use super::{BoxFuture, Launched, Launcher, Program, RunningWorker};
use crate::config::ModalConfig;
use anyhow::{Context, bail};
use modal::{
    App, AppLookupParams, Client, ContainerProcess, ExecParams, Image, OutputStream, Sandbox,
    SandboxCreateParams, SandboxRuntime, Stdin,
};
use std::{
    collections::HashMap, io, os::unix::process::ExitStatusExt, process::ExitStatus, sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, duplex},
    sync::watch,
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

/// Runs the worker in a session, and so a process group, of its own. When the worker is gone,
/// whatever it left in the group is killed, because that could keep its output open.
///
/// The worker gets its input through descriptor 3, because a shell gives a background command an
/// empty input otherwise.
const RUN_WORKER: &str = r#"
exec 3<&0
setsid "$@" <&3 3<&- &
exec <&- 3<&-
wait $!
code=$?
kill -s KILL -- "-$!" 2>/dev/null
exit $code
"#;

/// Time for each of the steps that start and end a sandbox.
const STEP_TIMEOUT: Duration = Duration::from_secs(60);
const PROBE_LIMIT: Duration = Duration::from_secs(120);
/// Modal ends a sandbox this much later than the proxy should have.
const LIMIT_MARGIN: Duration = Duration::from_secs(10);
/// How long the output may stay open after the input failed. It ends too if the worker exited.
const INPUT_FAILED_TIMEOUT: Duration = Duration::from_secs(5);
/// Input is sent to Modal in messages of at most this size.
const CHUNK: usize = 1024 * 1024;

pub struct ModalLauncher {
    command: Vec<String>,
    account: Arc<Account>,
}

/// What it takes to create a sandbox.
struct Account {
    client: Client,
    app: App,
    image: Image,
    env: HashMap<String, String>,
    config: ModalConfig,
}

impl ModalLauncher {
    /// Signs in to Modal and runs a command in a sandbox, to find out now whether everything is in
    /// place.
    pub async fn connect(program: Program, config: ModalConfig) -> anyhow::Result<Self> {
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
        let account = Arc::new(Account {
            client,
            app,
            image,
            env,
            config,
        });
        let probe = vec!["true".to_string()];
        let mut probe = account.clone().start(probe, Some(PROBE_LIMIT)).await?;
        let status = probe.worker.wait().await?;
        if !status.success() {
            bail!("the Modal sandbox does not work ({status}), see the output above");
        }
        Ok(Self {
            command: program.command,
            account,
        })
    }
}

impl Launcher for ModalLauncher {
    fn launch(&self, limit: Option<Duration>) -> BoxFuture<'_, anyhow::Result<Launched>> {
        // In a task of its own, so that dropping the future does not cut off a call to Modal and
        // lose track of what it started. A worker nobody takes is dropped and so ended.
        let start = tokio::spawn(self.account.clone().start(self.command.clone(), limit));
        Box::pin(async { start.await.context("starting a worker on Modal failed")? })
    }
}

impl Account {
    async fn start(
        self: Arc<Self>,
        command: Vec<String>,
        limit: Option<Duration>,
    ) -> anyhow::Result<Launched> {
        let lifetime = match limit {
            // In whole seconds, as Modal wants it.
            Some(limit) => {
                Duration::from_secs((limit + LIMIT_MARGIN).as_secs()).min(ModalConfig::MAX_LIFETIME)
            }
            None => self.config.lifetime(),
        };
        let ends_at = Instant::now() + lifetime;
        let sandbox = self.create_sandbox(lifetime).await?;
        let process = match self.exec(&sandbox, command).await {
            Ok(process) => process,
            Err(e) => {
                end(&sandbox).await;
                return Err(e);
            }
        };
        let id = sandbox.id().to_string();
        let (input, worker_input) = duplex(CHUNK);
        let (worker_output, output) = duplex(CHUNK);
        let (ended_tx, ended) = watch::channel(None);
        let kill = CancellationToken::new();
        let worker = ModalWorker {
            ended,
            kill: kill.clone(),
        };
        tokio::spawn(async move {
            let status = tokio::select! {
                served = serve(process, worker_input, worker_output) => match served {
                    Ok(code) => Ok(exit_status(code)),
                    Err(e) => Err(format!("lost the connection to the Modal sandbox: {e}")),
                },
                _ = kill.cancelled() => Ok(exit_status(128 + 9)),
            };
            // Before the end is known, because the proxy may exit right after that.
            end(&sandbox).await;
            ended_tx.send_replace(Some(status));
        });
        Ok(Launched {
            id,
            input: Box::new(input),
            output: Box::new(output),
            worker: Box::new(worker),
            ends_at: Some(ends_at),
        })
    }

    async fn create_sandbox(&self, lifetime: Duration) -> anyhow::Result<Sandbox> {
        let config = &self.config;
        let params = SandboxCreateParams {
            // Modal's own default command takes 30s to end, this one none.
            command: ["sleep", "infinity"].map(String::from).to_vec(),
            // A VM, because the output of a command is a pipe there. In a gVisor sandbox it is a
            // file, which keeps everything and which the SDK cannot use.
            runtime: Some(SandboxRuntime::Vm),
            cpu: Some(config.cpu),
            cpu_limit: Some(config.cpu),
            memory_mib: Some(config.memory_mib),
            memory_limit_mib: Some(config.memory_mib),
            timeout: Some(lifetime),
            block_network: !config.network,
            regions: config.region.iter().cloned().collect(),
            ..Default::default()
        };
        let create = self.client.create_sandbox(&self.app, &self.image, params);
        timeout(STEP_TIMEOUT, create)
            .await
            .context("Modal took too long to create a sandbox")?
            .context("could not create a Modal sandbox")
    }

    /// Starts the worker, once the sandbox is up.
    async fn exec(
        &self,
        sandbox: &Sandbox,
        command: Vec<String>,
    ) -> anyhow::Result<ContainerProcess> {
        let command = ["sh", "-c", RUN_WORKER, "worker"]
            .map(String::from)
            .into_iter()
            .chain(command);
        let params = ExecParams {
            env: self.env.clone(),
            ..Default::default()
        };
        timeout(STEP_TIMEOUT, sandbox.exec(command, params))
            .await
            .context("the Modal sandbox does not respond")?
            .context("could not start the worker in the Modal sandbox")
    }
}

/// Ends a sandbox and everything in it.
async fn end(sandbox: &Sandbox) {
    let error = match timeout(STEP_TIMEOUT, sandbox.terminate()).await {
        Ok(Ok(())) => return debug!(sandbox = sandbox.id(), "Ended the Modal sandbox"),
        Ok(Err(e)) => e.to_string(),
        Err(_) => "Modal does not respond".to_string(),
    };
    warn!(
        sandbox = sandbox.id(),
        error, "Could not end a Modal sandbox, it runs until its time limit"
    );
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

/// Carries a worker's streams until its output ends, then returns its exit code.
async fn serve(
    mut process: ContainerProcess,
    input: impl AsyncRead + Unpin,
    output: impl AsyncWrite + Unpin,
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
                copy(&mut process.stdout, output),
                copy(&mut process.stderr, tokio::io::stderr()),
            )
        };
        tokio::select! {
            read = read => { read?; }
            e = feed => return Err(e),
        }
    }
    process.wait().await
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

async fn copy(from: &mut OutputStream, mut to: impl AsyncWrite + Unpin) -> modal::Result<()> {
    while let Some(chunk) = from.next_chunk().await? {
        // Fails if nobody reads any more. The rest is still taken, to see the output end.
        let _ = to.write_all(&chunk).await;
        let _ = to.flush().await;
    }
    Ok(())
}

/// The status of a local process that exited with this code. A code of 128 and more is how Modal
/// reports a signal.
fn exit_status(code: i32) -> ExitStatus {
    ExitStatus::from_raw((code & 0xff) << 8)
}

/// These need an account on Modal and are run with `cargo test -- --ignored`.
#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: Duration = Duration::from_secs(60);

    /// A launcher whose workers run a script.
    async fn connect(script: &str) -> ModalLauncher {
        let program = Program {
            command: ["bash", "-c", script].map(String::from).to_vec(),
            env: vec![("PASSED".to_string(), "a value".into())],
        };
        let config = ModalConfig {
            image: "debian:trixie-slim".to_string(),
            app: "temporal-secure-activity-proxy-test".to_string(),
            region: None,
            cpu: 1.0,
            memory_mib: 1024,
            lifetime: Some(10 * MINUTE),
            network: false,
        };
        ModalLauncher::connect(program, config).await.unwrap()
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

    async fn has_ended(launcher: &ModalLauncher, id: &str) -> bool {
        let sandbox = launcher.account.client.sandbox_from_id(id);
        for _ in 0..10 {
            if sandbox.poll().await.unwrap().is_some() {
                return true;
            }
            sleep(Duration::from_secs(1)).await;
        }
        false
    }

    #[tokio::test]
    #[ignore = "needs Modal"]
    async fn worker_talks_over_its_streams_and_exits_when_input_closes() {
        let launcher = connect("echo $PASSED; cat; exit 3").await;
        let mut launched = launcher.launch(Some(MINUTE)).await.unwrap();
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
        assert!(has_ended(&launcher, &launched.id).await);
    }

    #[tokio::test]
    #[ignore = "needs Modal"]
    async fn what_a_worker_started_ends_with_it() {
        // The background process holds the output open.
        let launcher = connect("sleep 600 & echo started").await;
        let mut launched = launcher.launch(Some(MINUTE)).await.unwrap();
        assert_eq!(line(&mut launched).await, "started");
        assert!(soon(launched.worker.wait()).await.unwrap().success());
        assert!(has_ended(&launcher, &launched.id).await);
    }

    #[tokio::test]
    #[ignore = "needs Modal"]
    async fn workers_are_apart_and_end_when_killed_or_dropped() {
        // Fills its output, which nobody reads, once it has said what it found.
        let launcher =
            connect("ls /tmp | wc -l; echo x > /tmp/file; read; exec cat /dev/zero").await;
        let mut other = launcher.launch(None).await.unwrap();
        assert_eq!(line(&mut other).await, "0");
        for kill in [true, false] {
            let mut launched = launcher.launch(None).await.unwrap();
            assert_eq!(line(&mut launched).await, "0");
            launched.input.write_all(b"\n").await.unwrap();
            sleep(Duration::from_secs(2)).await;
            if kill {
                soon(launched.worker.kill()).await.unwrap();
                assert!(!soon(launched.worker.wait()).await.unwrap().success());
            } else {
                drop(launched.worker);
            }
            assert!(has_ended(&launcher, &launched.id).await);
        }
        assert!(
            timeout(Duration::from_secs(1), other.worker.wait())
                .await
                .is_err()
        );
        soon(other.worker.kill()).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs Modal"]
    async fn modal_ends_a_worker_at_its_limit() {
        let launcher = connect("sleep 600").await;
        let started = Instant::now();
        let limit = Duration::from_secs(5);
        let mut launched = launcher.launch(Some(limit)).await.unwrap();
        let end = timeout(MINUTE, launched.worker.wait()).await.unwrap();
        assert!(!end.is_ok_and(|status| status.success()));
        assert!(started.elapsed() >= limit + LIMIT_MARGIN - Duration::from_secs(1));
    }
}
