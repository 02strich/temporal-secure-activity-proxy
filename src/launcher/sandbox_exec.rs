//! Runs workers in the sandbox of macOS. `sandbox-exec` takes a profile that says what is allowed,
//! applies it to itself and becomes the worker. Everything is denied unless the profile allows it.

use super::{BoxFuture, Launched, Launcher, Program, child};
use crate::config::LocalSandbox;
use anyhow::{Context, bail};
use std::{
    collections::BTreeSet,
    ffi::OsString,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::process::Command;
use uuid::Uuid;

/// Programs and libraries of the operating system, readable for every worker.
const SYSTEM: &[&str] = &[
    "/usr",
    "/bin",
    "/sbin",
    "/System",
    "/Library/Apple",
    "/private/etc/localtime",
    "/private/etc/ssl",
    "/private/var/db/dyld",
    "/private/var/db/timezone",
    "/dev/null",
    "/dev/zero",
    "/dev/random",
    "/dev/urandom",
];
/// Needed to look up host names.
const NETWORK: &[&str] = &["/private/etc/hosts", "/private/etc/resolv.conf"];

pub struct SandboxExecLauncher {
    program: Program,
    sandbox: LocalSandbox,
}

impl SandboxExecLauncher {
    pub fn new(program: Program, sandbox: LocalSandbox) -> anyhow::Result<Self> {
        // macOS shows the environment a process was started with to all processes of its user, and
        // has no sandbox rule against that.
        if let Some(name) = std::env::vars_os()
            .filter_map(|(name, _)| name.into_string().ok())
            .find(|name| holds_credentials(name))
        {
            bail!(
                "sandbox: with sandbox-exec the worker could read {name} from the proxy's environment, set it in temporal.toml instead"
            );
        }
        Ok(Self { program, sandbox })
    }

    /// The arguments of `sandbox-exec` that allow what a worker with this private directory may do.
    fn profile(&self, private_dir: &Path) -> anyhow::Result<Vec<OsString>> {
        let mut params = Params::default();
        let mut readable: Vec<PathBuf> = SYSTEM.iter().map(PathBuf::from).collect();
        if self.sandbox.network {
            readable.extend(NETWORK.iter().map(PathBuf::from));
        }
        let mut writable = vec![private_dir.to_path_buf()];
        for (from, to) in [
            (&self.sandbox.read, &mut readable),
            (&self.sandbox.write, &mut writable),
        ] {
            for path in from {
                // The path as given may be a link, which has to be readable itself.
                to.push(path.clone());
                to.push(path.canonicalize()?);
            }
        }
        let parents: BTreeSet<_> = readable
            .iter()
            .chain(&writable)
            .flat_map(|p| p.ancestors().skip(1))
            // Links in the root directory that lead to system paths.
            .chain(["/etc", "/tmp", "/var"].map(Path::new))
            .map(Path::to_path_buf)
            .collect();

        let readable = params.filters("subpath", &readable);
        let writable = params.filters("subpath", &writable);
        let parents = params.filters("literal", &parents);
        let mut profile = format!(
            r#"(version 1)
(deny default)
(allow process-fork)
(allow signal process-info* (target same-sandbox))
(allow process-exec* file-read* file-map-executable {readable} {writable})
(allow file-write* {writable} (literal "/dev/null"))
; Looking up a path needs its parents, but not what else is in them.
(allow file-read-metadata {parents})
; The dynamic linker reads the root directory.
(allow file-read* (literal "/"))
; Not kern.proc, which lists other processes.
(allow sysctl-read
  (sysctl-name-prefix "hw.") (sysctl-name-prefix "machdep.cpu.") (sysctl-name-prefix "vm.")
  (sysctl-name-prefix "kern.os") (sysctl-name-prefix "kern.maxfiles")
  (sysctl-name "kern.argmax") (sysctl-name "kern.bootargs") (sysctl-name "kern.hostname")
  (sysctl-name "kern.ngroups") (sysctl-name "kern.secure_kernel")
  (sysctl-name "kern.usrstack64") (sysctl-name "kern.version")
  (sysctl-name "sysctl.proc_cputype"))
; User and group names.
(allow mach-lookup (global-name "com.apple.system.opendirectoryd.libinfo"))
"#
        );
        if self.sandbox.network {
            // Not every socket: Unix sockets lead to local services such as Docker or an SSH agent.
            profile.push_str(
                r#"(allow system-socket)
(allow network-outbound (remote ip) (literal "/private/var/run/mDNSResponder"))
(allow network-bind network-inbound (local ip))
(allow sysctl-read (sysctl-name-prefix "net."))
(allow mach-lookup (global-name "com.apple.SystemConfiguration.configd")
  (global-name "com.apple.trustd.agent"))
"#,
            );
        }
        let mut args: Vec<_> = params.into_args().collect();
        args.extend(["-p".into(), profile.into()]);
        Ok(args)
    }
}

impl Launcher for SandboxExecLauncher {
    fn launch(
        &self,
        _limit: Option<Duration>,
        _session: Option<Uuid>,
    ) -> BoxFuture<'_, anyhow::Result<Launched>> {
        Box::pin(async {
            let dir = tempfile::Builder::new()
                .prefix("temporal-worker-")
                .tempdir()
                .context("creating the worker's private directory")?;
            // The sandbox compares resolved paths, and the temporary directory is behind a link.
            let private_dir = dir.path().canonicalize()?;
            let mut command = Command::new("/usr/bin/sandbox-exec");
            command
                .args(self.profile(&private_dir)?)
                .arg("--")
                .args(&self.program.command)
                .current_dir(&private_dir);
            let mut env = self.program.env.clone();
            child::set_home(&mut env, private_dir.into());
            child::spawn(command, &env, Some(dir))
        })
    }
}

/// Whether an environment variable of the Temporal client configuration can hold a secret.
fn holds_credentials(name: &str) -> bool {
    ["TEMPORAL_API_KEY", "TEMPORAL_TLS_CLIENT_KEY_DATA"].contains(&name)
        || name.starts_with("TEMPORAL_GRPC_META_")
}

/// Paths for a `sandbox-exec` profile. They are passed next to the profile and not in it, so no
/// character in a path can change what the profile says.
#[derive(Default)]
struct Params(Vec<PathBuf>);

impl Params {
    fn filters<'a>(
        &mut self,
        filter: &str,
        paths: impl IntoIterator<Item = &'a PathBuf>,
    ) -> String {
        let filters: Vec<_> = paths
            .into_iter()
            .map(|path| {
                self.0.push(path.clone());
                format!("({filter} (param \"P{}\"))", self.0.len() - 1)
            })
            .collect();
        filters.join(" ")
    }

    fn into_args(self) -> impl Iterator<Item = OsString> {
        self.0.into_iter().enumerate().flat_map(|(i, path)| {
            let mut param = OsString::from(format!("P{i}="));
            param.push(path);
            ["-D".into(), param]
        })
    }
}
