//! What the launchers for other machines have in common: for each worker, a
//! background task of the proxy carries its streams and ends the sandbox it runs in.

use super::{BoxFuture, Launched, Program, RunningWorker};
use anyhow::bail;
use std::{
    collections::HashMap, io, os::unix::process::ExitStatusExt, process::ExitStatus, time::Duration,
};
use tokio::{io::DuplexStream, sync::watch, time::Instant};
use tokio_util::sync::CancellationToken;

/// Time for each of the steps that start and end a sandbox.
pub const STEP_TIMEOUT: Duration = Duration::from_secs(60);
/// How long the command that tries out the sandbox at startup may run.
pub const PROBE_LIMIT: Duration = Duration::from_secs(120);
/// A sandbox ends by itself this much later than the proxy should have ended it.
const LIMIT_MARGIN: Duration = Duration::from_secs(10);

/// How long the sandbox of a worker with this `limit` lasts, in whole seconds.
pub fn lifetime(limit: Option<Duration>, without_limit: Duration) -> Duration {
    limit.map_or(without_limit, |limit| {
        Duration::from_secs((limit + LIMIT_MARGIN).as_secs())
    })
}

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

/// Spawns the background task of a worker that was just started in the sandbox `id`. The task runs
/// `serve` until that is done or the worker is to be killed, and then `end`.
///
/// `serve` carries the worker's streams and returns its exit code, or how the connection to it was
/// lost. `end` ends the sandbox and everything in it. `input` and `output` are the proxy's ends of
/// the streams.
pub fn spawn_task(
    id: String,
    ends_at: Instant,
    (input, output): (DuplexStream, DuplexStream),
    serve: impl Future<Output = Result<i32, String>> + Send + 'static,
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
            served = serve => served.map(exit_status),
            _ = kill.cancelled() => Ok(exit_status(128 + 9)),
        };
        // Before the end is known, because the proxy may exit right after that.
        end.await;
        ended_tx.send_replace(Some(status));
    });
    Launched {
        id,
        input: Box::new(input),
        output: Box::new(output),
        worker: Box::new(worker),
        ends_at: Some(ends_at),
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
