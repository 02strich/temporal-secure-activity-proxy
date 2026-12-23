//! What the launchers have in common: the worker, or the sandbox tool around it, is a child process
//! that leads a process group.

use super::{BoxFuture, Launched, RunningWorker};
use anyhow::Context;
use rustix::process::{Pid, Signal, kill_process_group};
use std::{
    ffi::OsString,
    io,
    process::{ExitStatus, Stdio},
};
use tempfile::TempDir;
use tokio::process::{Child, Command};

/// Starts a worker with only the given environment. `private_dir` is deleted when it is gone.
pub fn spawn(
    mut command: Command,
    env: &[(String, OsString)],
    private_dir: Option<TempDir>,
) -> anyhow::Result<Launched> {
    let program = command.as_std().get_program().to_owned();
    let mut child = command
        // The proxy's own environment can hold secrets, Temporal credentials above all.
        .env_clear()
        .envs(env.iter().map(|(name, value)| (name, value)))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        // Its own process group, so a Ctrl-C at the terminal reaches only the proxy, which then
        // drains the worker instead of losing its tasks.
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("could not start {program:?}"))?;
    Ok(Launched {
        id: child.id().unwrap_or_default().to_string(),
        input: Box::new(child.stdin.take().expect("piped stdin")),
        output: Box::new(child.stdout.take().expect("piped stdout")),
        worker: Box::new(ChildWorker {
            group: child.id().and_then(|id| Pid::from_raw(id as i32)),
            child,
            _private_dir: private_dir,
        }),
        ends_at: None,
    })
}

/// Points the home and temporary directory to the worker's private directory.
pub fn set_home(env: &mut Vec<(String, OsString)>, private_dir: OsString) {
    env.retain(|(name, _)| name != "HOME" && name != "TMPDIR");
    env.push(("HOME".to_string(), private_dir.clone()));
    env.push(("TMPDIR".to_string(), private_dir));
}

struct ChildWorker {
    child: Child,
    /// The process group the worker leads, until it has been killed.
    group: Option<Pid>,
    /// Deleted last, when nothing uses it any more.
    _private_dir: Option<TempDir>,
}

impl ChildWorker {
    /// Kills the worker and everything it started that is still in its process group.
    fn kill_group(&mut self) {
        // Once only: when the group is empty, its id can go to somebody else's processes.
        if let Some(group) = self.group.take() {
            // Fails if nothing is left to kill.
            let _ = kill_process_group(group, Signal::KILL);
        }
    }
}

impl RunningWorker for ChildWorker {
    fn wait(&mut self) -> BoxFuture<'_, io::Result<ExitStatus>> {
        Box::pin(async {
            let status = self.child.wait().await?;
            self.kill_group();
            Ok(status)
        })
    }

    fn kill(&mut self) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async {
            self.kill_group();
            self.child.kill().await
        })
    }
}

impl Drop for ChildWorker {
    fn drop(&mut self) {
        self.kill_group();
    }
}
