//! Runs workers without a sandbox.

use super::{BoxFuture, Launched, Launcher, Program, child};
use std::time::Duration;
use tokio::process::Command;
use uuid::Uuid;

/// Runs workers as plain child processes, which can do whatever the proxy's user can.
pub struct ProcessLauncher(pub Program);

impl Launcher for ProcessLauncher {
    fn launch(
        &self,
        _limit: Option<Duration>,
        _session: Option<Uuid>,
    ) -> BoxFuture<'_, anyhow::Result<Launched>> {
        Box::pin(async {
            let Program { command, env } = &self.0;
            let mut process = Command::new(&command[0]);
            process.args(&command[1..]);
            child::spawn(process, env, None)
        })
    }
}
