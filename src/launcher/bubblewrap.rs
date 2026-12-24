//! Runs workers in a Linux sandbox made by bubblewrap (`bwrap`), which starts the worker with its
//! own view of the file system, the processes and the network. Only what is put there exists.

use super::{BoxFuture, Launched, Launcher, Program, child};
use crate::config::LocalSandbox;
use std::{ffi::OsString, path::Path, time::Duration};
use tokio::process::Command;
use uuid::Uuid;

/// The worker's private directory. It exists only inside the sandbox and goes away with it.
const PRIVATE_DIR: &str = "/tmp";

/// Programs and libraries of the operating system, readable for every worker. Distributions differ
/// in which of these they have.
const SYSTEM: &[&str] = &[
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib32",
    "/lib64",
    "/etc/alternatives",
    "/etc/ca-certificates",
    "/etc/ld.so.cache",
    "/etc/localtime",
    "/etc/nsswitch.conf",
    "/etc/pki/ca-trust/extracted",
    "/etc/pki/tls/certs",
    "/etc/ssl/certs",
];
/// Needed to look up host names.
const NETWORK: &[&str] = &["/etc/hosts", "/etc/resolv.conf"];

pub struct BubblewrapLauncher {
    program: Program,
    sandbox: LocalSandbox,
}

impl BubblewrapLauncher {
    pub fn new(mut program: Program, sandbox: LocalSandbox) -> Self {
        child::set_home(&mut program.env, PRIVATE_DIR.into());
        Self { program, sandbox }
    }

    /// The arguments of `bwrap` that set up the sandbox.
    fn options(&self) -> Vec<OsString> {
        let mut args: Vec<OsString> = [
            "--unshare-all",
            // Also covers a proxy that is killed itself.
            "--die-with-parent",
            // Without a session of its own the worker could type into the proxy's terminal.
            "--new-session",
            // Matters when the proxy runs as root.
            "--cap-drop",
            "ALL",
            "--proc",
            "/proc",
            "--dev",
            "/dev",
            "--tmpfs",
            PRIVATE_DIR,
            "--chdir",
            PRIVATE_DIR,
        ]
        .map(OsString::from)
        .into();
        let mut bind = |option: &str, path: &Path| {
            args.extend([option.into(), path.into(), path.into()]);
        };
        for path in SYSTEM {
            bind("--ro-bind-try", Path::new(path));
        }
        if self.sandbox.network {
            for path in NETWORK {
                bind("--ro-bind-try", Path::new(path));
            }
        }
        for path in &self.sandbox.read {
            bind("--ro-bind", path);
        }
        // After the readable paths, so that a writable directory inside one of them is writable.
        for path in &self.sandbox.write {
            bind("--bind", path);
        }
        if self.sandbox.network {
            args.push("--share-net".into());
        }
        args
    }
}

impl Launcher for BubblewrapLauncher {
    fn launch(
        &self,
        _limit: Option<Duration>,
        _session: Option<Uuid>,
    ) -> BoxFuture<'_, anyhow::Result<Launched>> {
        Box::pin(async {
            let mut command = Command::new("bwrap");
            command
                .args(self.options())
                .arg("--")
                .args(&self.program.command);
            // Must stay on this thread, which lives as long as the proxy: `--die-with-parent` goes
            // by the thread that started `bwrap`, so a short-lived one would end the worker.
            child::spawn(command, &self.program.env, None)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn options(network: bool) -> String {
        let program = Program {
            command: vec!["python3".to_string()],
            env: vec![],
        };
        let sandbox = LocalSandbox {
            read: vec!["/opt/worker".into()],
            write: vec!["/opt/worker/cache".into()],
            network,
        };
        let options = BubblewrapLauncher::new(program, sandbox).options();
        let options: Vec<_> = options.iter().map(|o| o.to_str().unwrap()).collect();
        options.join(" ")
    }

    // Runs on every system. What bubblewrap makes of the options takes Linux to check.
    #[test]
    fn shares_only_what_is_allowed() {
        let closed = options(false);
        assert!(closed.ends_with(
            "--ro-bind /opt/worker /opt/worker --bind /opt/worker/cache /opt/worker/cache"
        ));
        assert!(!closed.contains("resolv.conf"));
        let open = options(true);
        assert!(open.ends_with("--share-net"));
        assert!(open.contains("resolv.conf"));
    }
}
