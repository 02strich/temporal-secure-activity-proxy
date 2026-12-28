//! How a worker is run. The rest of the proxy only sees a worker's input, its output, and a handle
//! to wait for it or kill it. Each way to run workers is a [Launcher] in a module of its own, and
//! the config file says which one to use.

mod bubblewrap;
mod child;
mod modal;
mod openshell;
mod process;
mod remote;
mod sandbox_exec;

use self::modal::ModalLauncher;
use crate::config::{Config, LocalSandbox, SandboxConfig};
use anyhow::{Context, ensure};
use bubblewrap::BubblewrapLauncher;
use openshell::OpenShellLauncher;
use process::ProcessLauncher;
use sandbox_exec::SandboxExecLauncher;
use std::{
    ffi::OsString, future::Future, io, pin::Pin, process::ExitStatus, sync::Arc, time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    time::Instant,
};
use uuid::Uuid;

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Starts workers. One launcher serves every worker of the proxy, several at a time.
pub trait Launcher: Send + Sync {
    /// Starts one worker. The caller limits how long this may take by dropping the future, which
    /// must not leave anything of the worker behind.
    ///
    /// `limit` is the longest the worker may run, if there is a limit. Normally the caller kills it
    /// in time. But if the proxy crashes, a worker on another machine may go on. A launcher for such
    /// workers must then have that machine end them after `limit`. Others can ignore it.
    ///
    /// `session` is the same for workers that should share a sandbox, although they were started by
    /// different proxies. Where that is not possible it is ignored.
    fn launch(
        &self,
        limit: Option<Duration>,
        session: Option<Uuid>,
    ) -> BoxFuture<'_, anyhow::Result<Launched>>;
}

/// A worker that was just started.
pub struct Launched {
    /// Names the worker in logs.
    pub id: String,
    /// Carries the stdio protocol to the worker. Dropping it is how the worker learns that the
    /// proxy is gone.
    pub input: Box<dyn AsyncWrite + Send + Unpin>,
    /// Carries the stdio protocol from the worker. Must carry nothing else, such as output of the
    /// sandbox itself.
    pub output: Box<dyn AsyncRead + Send + Unpin>,
    pub worker: Box<dyn RunningWorker>,
    /// When the worker ends whatever it is doing, because the place it runs in does. The caller
    /// replaces a worker without a `limit` in time.
    pub ends_at: Option<Instant>,
}

/// A worker that may still be running. Dropping it kills the worker.
pub trait RunningWorker: Send {
    /// Waits until the worker is gone. Can be dropped and called again, also after it returned.
    fn wait(&mut self) -> BoxFuture<'_, io::Result<ExitStatus>>;

    /// Stops the worker without its cooperation and returns once it is gone. Does nothing if it
    /// already is.
    fn kill(&mut self) -> BoxFuture<'_, io::Result<()>>;
}

/// The program a launcher runs.
#[derive(Clone)]
struct Program {
    /// Path or name, and arguments. Not empty.
    command: Vec<String>,
    /// The whole environment. A sandbox replaces the home and temporary directory in it.
    env: Vec<(String, OsString)>,
}

/// The launcher the config asks for. Fails if that is a sandbox and it does not work here.
pub async fn from_config(config: &Config) -> anyhow::Result<Arc<dyn Launcher>> {
    let worker = Program {
        command: config.command.clone(),
        env: config
            .pass_env()
            .iter()
            .filter_map(|name| Some((name.clone(), std::env::var_os(name)?)))
            .collect(),
    };
    Ok(match &config.sandbox {
        None => Arc::new(ProcessLauncher(worker)),
        Some(SandboxConfig::SandboxExec(sandbox)) => {
            Arc::new(local(worker, sandbox, SandboxExecLauncher::new).await?)
        }
        Some(SandboxConfig::Bubblewrap(sandbox)) => {
            let new = |program, sandbox| Ok(BubblewrapLauncher::new(program, sandbox));
            Arc::new(local(worker, sandbox, new).await?)
        }
        // These try themselves out when they connect.
        Some(SandboxConfig::Modal(modal)) => {
            Arc::new(ModalLauncher::connect(worker, modal.clone(), config.min_time_left()).await?)
        }
        Some(SandboxConfig::Openshell(openshell)) => {
            Arc::new(OpenShellLauncher::connect(worker, openshell.clone()).await?)
        }
    })
}

/// A launcher for a sandbox on this machine, after trying the sandbox out. For example, some Linux
/// systems do not let users create namespaces.
async fn local<L: Launcher>(
    worker: Program,
    sandbox: &LocalSandbox,
    new: impl Fn(Program, LocalSandbox) -> anyhow::Result<L>,
) -> anyhow::Result<L> {
    // Found now rather than by each worker, which would only see that something is missing.
    for path in sandbox.read.iter().chain(&sandbox.write) {
        path.metadata()
            .with_context(|| format!("sandbox: cannot use {}", path.display()))?;
    }
    let probe = Program {
        command: vec!["/usr/bin/true".to_string()],
        env: worker.env.clone(),
    };
    let mut launched = new(probe, sandbox.clone())?.launch(None, None).await?;
    let status = launched.worker.wait().await?;
    ensure!(
        status.success(),
        "the sandbox does not work on this system ({status}), see the output above"
    );
    new(worker, sandbox.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        time::timeout,
    };

    async fn launch(command: &[&str]) -> anyhow::Result<Launched> {
        let command = command.iter().map(|s| s.to_string()).collect();
        let env = vec![("PASSED".to_string(), "a value".into())];
        ProcessLauncher(Program { command, env })
            .launch(None, None)
            .await
    }

    async fn soon<T>(what: impl Future<Output = T>) -> T {
        timeout(Duration::from_secs(5), what)
            .await
            .expect("should not take this long")
    }

    #[tokio::test]
    async fn worker_talks_over_its_streams_and_exits_when_input_closes() {
        let mut launched = launch(&["/bin/cat"]).await.unwrap();
        launched.input.write_all(b"frame").await.unwrap();
        let mut buf = [0; 5];
        soon(launched.output.read_exact(&mut buf)).await.unwrap();
        assert_eq!(&buf, b"frame");
        drop(launched.input);
        assert!(soon(launched.worker.wait()).await.unwrap().success());
        soon(launched.worker.kill()).await.unwrap();
    }

    #[tokio::test]
    async fn killing_or_dropping_ends_a_worker_that_does_not_cooperate() {
        for kill in [true, false] {
            // Keeps its input open, so only being killed ends its output.
            let mut launched = launch(&["/bin/sleep", "600"]).await.unwrap();
            if kill {
                soon(launched.worker.kill()).await.unwrap();
                assert!(!soon(launched.worker.wait()).await.unwrap().success());
            } else {
                drop(launched.worker);
            }
            let mut rest = Vec::new();
            soon(launched.output.read_to_end(&mut rest)).await.unwrap();
        }
    }

    #[tokio::test]
    async fn what_a_worker_started_ends_with_it() {
        for exits_itself in [true, false] {
            // The background process holds the output open, so that ends only when it is gone.
            let wait = if exits_itself { "" } else { "; wait" };
            let script = format!("/bin/sleep 600 & echo started{wait}");
            let mut launched = launch(&["/bin/sh", "-c", &script]).await.unwrap();
            let mut started = [0; 8];
            soon(launched.output.read_exact(&mut started))
                .await
                .unwrap();
            if exits_itself {
                soon(launched.worker.wait()).await.unwrap();
            } else {
                soon(launched.worker.kill()).await.unwrap();
            }
            let mut rest = Vec::new();
            soon(launched.output.read_to_end(&mut rest)).await.unwrap();
        }
    }

    /// Runs a script in the sandbox that this system has and returns its output.
    async fn sandboxed(
        read: Vec<PathBuf>,
        write: Vec<PathBuf>,
        network: bool,
        script: &str,
    ) -> String {
        let program = Program {
            command: ["/bin/bash", "-c", script].map(String::from).to_vec(),
            env: vec![],
        };
        let sandbox = LocalSandbox {
            read,
            write,
            network,
        };
        let launcher: Box<dyn Launcher> = if cfg!(target_os = "macos") {
            Box::new(SandboxExecLauncher::new(program, sandbox).unwrap())
        } else {
            Box::new(BubblewrapLauncher::new(program, sandbox))
        };
        let mut launched = launcher.launch(None, None).await.unwrap();
        let mut output = String::new();
        soon(launched.output.read_to_string(&mut output))
            .await
            .unwrap();
        soon(launched.worker.wait()).await.unwrap();
        output
    }

    #[tokio::test]
    async fn sandbox_opens_only_the_allowed_paths() {
        let dir = tempfile::tempdir().unwrap();
        let path = |name: &str| dir.path().join(name);
        for name in ["read", "write", "secret"] {
            std::fs::create_dir(path(name)).unwrap();
            std::fs::write(path(name).join("file"), name).unwrap();
        }
        let script = format!(
            "cd {}; for d in read write secret; do
               cat $d/file 2>/dev/null && echo \" $d readable\"
               (echo x > $d/new) 2>/dev/null && echo \"$d writable\"
             done
             ls . 2>/dev/null; ls secret 2>/dev/null
             cd; echo x > $TMPDIR/new && cat ~/new; pwd",
            dir.path().display()
        );
        let output = sandboxed(vec![path("read")], vec![path("write")], false, &script).await;
        let mut lines: Vec<_> = output.lines().collect();
        let scratch = lines.pop().unwrap();
        // A Linux worker can list the directory, but sees only what it may use.
        lines.retain(|l| !["read", "write"].contains(l));
        assert_eq!(
            lines,
            [
                "read read readable",
                "write write readable",
                "write writable",
                "x"
            ]
        );
        assert!(!std::path::Path::new(scratch).join("new").exists());
    }

    #[tokio::test]
    async fn sandbox_opens_the_network_only_if_allowed() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        for network in [false, true] {
            let script = format!(
                "(exec 3<>/dev/tcp/127.0.0.1/{port}) 2>/dev/null && echo connected || echo refused"
            );
            let want = if network { "connected" } else { "refused" };
            assert_eq!(
                sandboxed(vec![], vec![], network, &script).await.trim(),
                want
            );
        }
    }

    #[tokio::test]
    async fn sandboxed_worker_cannot_signal_the_proxy() {
        let script = format!(
            "kill -0 {} 2>/dev/null && echo yes || echo no",
            std::process::id()
        );
        assert_eq!(sandboxed(vec![], vec![], false, &script).await.trim(), "no");
    }

    #[tokio::test]
    async fn worker_gets_only_the_given_environment() {
        assert!(std::env::var_os("PATH").is_some(), "nothing to leak");
        let mut launched = launch(&["/usr/bin/env"]).await.unwrap();
        let mut env = String::new();
        soon(launched.output.read_to_string(&mut env))
            .await
            .unwrap();
        // macOS adds a variable of its own to every process.
        let names: Vec<_> = env
            .lines()
            .filter(|l| !l.starts_with("__CF_USER_TEXT_ENCODING="))
            .collect();
        assert_eq!(names, ["PASSED=a value"]);
    }

    #[tokio::test]
    async fn a_missing_program_is_named() {
        let Err(e) = launch(&["/no/such/worker"]).await else {
            panic!("should not start");
        };
        assert!(format!("{e:#}").contains("/no/such/worker"));
    }
}
