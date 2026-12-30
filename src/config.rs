//! The proxy's own config file: what to serve and which worker to run. How to reach the server is
//! not in here; that comes from the SDK's environment configuration.

use crate::tasks::parse_nexus_duration;
use anyhow::{Context, bail, ensure};
use serde::{Deserialize, Deserializer, de::Error};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

/// Workers with several tasks are replaced before the end of a sandbox, which should not be all the
/// time.
const MIN_SERVING_TIME: Duration = Duration::from_secs(120);

/// How long a worker process lives.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Lifecycle {
    /// A fixed number of processes that each serve many tasks and are restarted when they exit.
    #[default]
    Pool,
    /// One process for each task, started when the task arrives.
    PerTask,
    /// One process for all tasks of a workflow ID, started for the first of them and kept for the
    /// next.
    PerSession,
}

/// What confines the workers. The proxy never picks one itself, not even by operating system.
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case", deny_unknown_fields)]
pub enum SandboxConfig {
    /// Nothing. Has braces because serde ignores unknown settings of a variant without them.
    None {},
    /// The sandbox of macOS.
    SandboxExec(LocalSandbox),
    /// `bwrap` on Linux.
    Bubblewrap(LocalSandbox),
    /// A virtual machine on modal.com.
    Modal(ModalConfig),
    /// Wherever an OpenShell gateway runs its sandboxes.
    Openshell(OpenShellConfig),
}

/// What a worker on this machine may use besides the programs and libraries of the operating
/// system.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalSandbox {
    /// Files and directories the worker can read.
    #[serde(default)]
    pub read: Vec<PathBuf>,
    /// Files and directories the worker can read and change.
    #[serde(default)]
    pub write: Vec<PathBuf>,
    #[serde(default)]
    pub network: bool,
}

impl LocalSandbox {
    fn check(&self, config: &Config) -> anyhow::Result<()> {
        for path in self.read.iter().chain(&self.write) {
            ensure!(
                path.is_absolute(),
                "sandbox: {path:?} must be an absolute path"
            );
            ensure!(
                path.parent().is_some(),
                "sandbox: allowing {path:?} would allow everything"
            );
        }
        // The worker's working directory is not the proxy's.
        let program = Path::new(&config.command[0]);
        ensure!(
            program.is_absolute() || program.components().count() == 1,
            "command: {program:?} must be an absolute path or a name to find in PATH when there is a sandbox"
        );
        Ok(())
    }
}

/// The sandboxes on Modal, one for each worker.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModalConfig {
    /// A public image in a registry, or the id of an image on Modal (`im-...`).
    pub image: String,
    /// The Modal app the sandboxes belong to. Created if it does not exist.
    pub app: String,
    /// Where to run. Without it Modal picks a region.
    pub region: Option<String>,
    /// Physical cores for each worker.
    #[serde(default = "one_core")]
    pub cpu: f64,
    /// Memory for each worker.
    #[serde(default = "one_gib")]
    pub memory_mib: u32,
    /// How long the sandbox of a worker with several tasks lasts. The worker is replaced before
    /// that. Not for [Lifecycle::PerTask].
    #[serde(default, deserialize_with = "some_duration")]
    pub lifetime: Option<Duration>,
    #[serde(default)]
    pub network: bool,
}

impl ModalConfig {
    /// Modal lets no sandbox last longer.
    pub const MAX_LIFETIME: Duration = Duration::from_secs(24 * 60 * 60);

    pub fn lifetime(&self) -> Duration {
        self.lifetime.unwrap_or(Duration::from_secs(60 * 60))
    }

    fn check(&self, config: &Config) -> anyhow::Result<()> {
        ensure!(
            config.lifecycle != Lifecycle::PerTask || self.lifetime.is_none(),
            "sandbox: lifetime does not apply to lifecycle = \"per-task\""
        );
        ensure!(
            config.lifecycle == Lifecycle::PerTask
                || self.lifetime() >= config.replace_time() + MIN_SERVING_TIME,
            "sandbox: lifetime must be at least {MIN_SERVING_TIME:?} longer than startup_timeout and shutdown_grace together"
        );
        ensure!(
            self.lifetime() <= Self::MAX_LIFETIME && self.lifetime().subsec_nanos() == 0,
            "sandbox: lifetime must be in whole seconds and at most 24h"
        );
        check_not_empty(&[("image", &self.image), ("app", &self.app)])?;
        check_resources(self.cpu, self.memory_mib)?;
        if let Some(name) = config.pass_env().iter().find(|n| n.starts_with("MODAL_")) {
            bail!(
                "pass_env: {name} is not allowed, because MODAL_ variables give access to the Modal account"
            );
        }
        Ok(())
    }
}

/// The sandboxes of an OpenShell gateway, one for each worker.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenShellConfig {
    /// URL of the gateway.
    pub gateway: String,
    /// Directory with the certificates for the gateway, as the `openshell` command keeps them:
    /// `ca.crt`, which the gateway's certificate must come from, and optionally `tls.crt` and
    /// `tls.key`, which the proxy signs in with.
    pub tls_dir: Option<PathBuf>,
    /// The workspace on the gateway that the sandboxes belong to.
    #[serde(default = "default_workspace")]
    pub workspace: String,
    /// An image that the gateway can get.
    pub image: String,
    /// Cores for each worker.
    #[serde(default = "one_core")]
    pub cpu: f64,
    /// Memory for each worker.
    #[serde(default = "one_gib")]
    pub memory_mib: u32,
    /// The only destinations the workers can connect to.
    #[serde(default)]
    pub network: Vec<Destination>,
}

impl OpenShellConfig {
    fn check(&self, config: &Config) -> anyhow::Result<()> {
        check_not_empty(&[("image", &self.image), ("workspace", &self.workspace)])?;
        check_resources(self.cpu, self.memory_mib)?;
        ensure!(
            self.gateway.starts_with("https://")
                || self.gateway.starts_with("http://") && self.tls_dir.is_none(),
            "sandbox: gateway must be a URL that starts with https://, or with http:// if there is no tls_dir"
        );
        if let Some(name) = config
            .pass_env()
            .iter()
            .find(|n| n.starts_with("OPENSHELL_"))
        {
            bail!(
                "pass_env: {name} is not allowed, because OPENSHELL_ variables give access to the gateway"
            );
        }
        Ok(())
    }
}

/// A host and port, written `host:port`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Destination {
    /// A name, which can have wildcards, or an IP address.
    pub host: String,
    pub port: u16,
}

impl<'de> Deserialize<'de> for Destination {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        s.rsplit_once(':')
            .filter(|(host, _)| !host.is_empty() && !host.contains(['/', ' ']))
            .and_then(|(host, port)| {
                Some(Self {
                    host: host.to_string(),
                    port: port.parse().ok().filter(|port| *port != 0)?,
                })
            })
            .ok_or_else(|| {
                D::Error::custom(format!(
                    "invalid destination {s:?}, use e.g. \"api.example.com:443\""
                ))
            })
    }
}

fn check_not_empty(settings: &[(&str, &String)]) -> anyhow::Result<()> {
    for (name, value) in settings {
        ensure!(
            !value.trim().is_empty(),
            "sandbox: {name} must not be empty"
        );
    }
    Ok(())
}

fn check_resources(cpu: f64, memory_mib: u32) -> anyhow::Result<()> {
    ensure!(
        cpu.is_finite() && cpu > 0.0 && memory_mib > 0,
        "sandbox: cpu and memory_mib must be more than 0"
    );
    Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub task_queue: String,
    /// The worker program and its arguments. Not run through a shell.
    pub command: Vec<String>,
    /// Names of the proxy's environment variables that the worker gets. It gets no others.
    /// See [Config::pass_env()] for the default.
    pass_env: Option<Vec<String>>,
    /// Required, so that nobody runs workers unconfined by accident.
    pub sandbox: SandboxConfig,

    #[serde(default)]
    pub lifecycle: Lifecycle,
    /// Number of worker processes. Only for [Lifecycle::Pool].
    pub pool_size: Option<usize>,
    /// Most tasks, and so processes, at once for each of activities and Nexus. Only for
    /// [Lifecycle::PerTask].
    pub max_concurrent_tasks: Option<usize>,
    /// Most processes at once for each of activities and Nexus. Without it there is no limit. Only
    /// for [Lifecycle::PerSession].
    pub max_sessions: Option<usize>,
    /// How long the process of a workflow ID waits for another task. Without it there is no limit.
    /// Only for [Lifecycle::PerSession].
    #[serde(default, deserialize_with = "some_duration")]
    pub session_idle_timeout: Option<Duration>,

    /// Set together with the version to take only the tasks the server routes to that version.
    pub deployment_name: Option<String>,
    /// The build ID of the worker deployment version.
    pub deployment_version: Option<String>,

    #[serde(default = "enabled")]
    pub activities: bool,
    #[serde(default = "enabled")]
    pub nexus: bool,
    /// Most server polls open at once, for each of activities and Nexus.
    #[serde(default = "default_max_concurrent_polls")]
    pub max_concurrent_polls: usize,
    /// Time a task may run past its timeout before the proxy kills its worker.
    #[serde(default = "five_seconds", deserialize_with = "duration")]
    pub timeout_grace: Duration,
    /// Time the worker has to send Ready after it starts.
    #[serde(default = "thirty_seconds", deserialize_with = "duration")]
    pub startup_timeout: Duration,
    /// Time a worker has to exit: after SIGINT or SIGTERM, and when it gets no more tasks.
    #[serde(default = "thirty_seconds", deserialize_with = "duration")]
    pub shutdown_grace: Duration,
}

impl Config {
    pub fn pass_env(&self) -> Vec<String> {
        match (&self.pass_env, &self.sandbox) {
            (Some(names), _) => names.clone(),
            // This machine's paths mean nothing on another.
            (None, SandboxConfig::Modal(_) | SandboxConfig::Openshell(_)) => vec![],
            // What common programs need to be found and to run, and nothing likely to be a secret.
            (None, _) => ["PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "TZ"]
                .map(String::from)
                .to_vec(),
        }
    }

    /// Time for a new worker to start and the one it replaces to exit.
    pub fn replace_time(&self) -> Duration {
        self.startup_timeout + self.shutdown_grace
    }

    /// Time a sandbox must still last to start another worker in it.
    pub fn min_time_left(&self) -> Duration {
        self.replace_time() + MIN_SERVING_TIME / 2
    }

    pub fn pool_size(&self) -> usize {
        self.pool_size.unwrap_or(1)
    }

    pub fn max_concurrent_tasks(&self) -> usize {
        self.max_concurrent_tasks.unwrap_or(10)
    }

    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        Self::parse(&text).with_context(|| format!("in config file {}", path.display()))
    }

    fn parse(text: &str) -> anyhow::Result<Self> {
        let config: Self = toml::from_str(text)?;
        for (name, value) in [
            ("task_queue", Some(&config.task_queue)),
            ("deployment_name", config.deployment_name.as_ref()),
            ("deployment_version", config.deployment_version.as_ref()),
        ] {
            ensure!(
                value.is_none_or(|v| !v.trim().is_empty()),
                "{name} must not be empty"
            );
        }
        ensure!(
            config.deployment_name.is_some() == config.deployment_version.is_some(),
            "deployment_name and deployment_version go together"
        );
        ensure!(
            config.command.first().is_some_and(|c| !c.is_empty()),
            "command must name the worker program"
        );
        for name in &config.pass_env() {
            // Also catches patterns such as `LC_*`, which would otherwise just match nothing.
            ensure!(
                is_env_name(name),
                "pass_env: {name:?} is not the name of an environment variable"
            );
            ensure!(
                !name.starts_with("TEMPORAL_"),
                "pass_env: {name} is not allowed, because TEMPORAL_ variables give access to the server"
            );
        }
        match &config.sandbox {
            SandboxConfig::None {} => {}
            SandboxConfig::SandboxExec(local) | SandboxConfig::Bubblewrap(local) => {
                local.check(&config)?
            }
            SandboxConfig::Modal(modal) => modal.check(&config)?,
            SandboxConfig::Openshell(openshell) => openshell.check(&config)?,
        }
        ensure!(
            config.activities || config.nexus,
            "activities and nexus are both false, which leaves the worker nothing to do"
        );
        for (name, value) in [
            ("max_concurrent_polls", config.max_concurrent_polls),
            ("pool_size", config.pool_size()),
            ("max_concurrent_tasks", config.max_concurrent_tasks()),
            ("max_sessions", config.max_sessions.unwrap_or(1)),
        ] {
            ensure!(value > 0, "{name} must be at least 1");
        }
        ensure!(
            config.lifecycle == Lifecycle::Pool || config.pool_size.is_none(),
            "pool_size only applies to lifecycle = \"pool\""
        );
        ensure!(
            config.lifecycle == Lifecycle::PerTask || config.max_concurrent_tasks.is_none(),
            "max_concurrent_tasks only applies to lifecycle = \"per-task\""
        );
        ensure!(
            config.lifecycle == Lifecycle::PerSession
                || (config.max_sessions.is_none() && config.session_idle_timeout.is_none()),
            "max_sessions and session_idle_timeout only apply to lifecycle = \"per-session\""
        );
        Ok(config)
    }
}

fn enabled() -> bool {
    true
}

fn is_env_name(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn default_max_concurrent_polls() -> usize {
    5
}

fn one_core() -> f64 {
    1.0
}

fn one_gib() -> u32 {
    1024
}

fn default_workspace() -> String {
    "default".to_string()
}

fn five_seconds() -> Duration {
    Duration::from_secs(5)
}

fn thirty_seconds() -> Duration {
    Duration::from_secs(30)
}

fn duration<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    let s = String::deserialize(d)?;
    parse_nexus_duration(&s)
        .ok_or_else(|| D::Error::custom(format!("invalid duration {s:?}, use e.g. 500ms, 5s, 2m")))
}

fn some_duration<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
    duration(d).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    const REQUIRED: &str = r#"
        task_queue = "untrusted"
        command = ["python", "worker.py"]
    "#;

    const UNCONFINED: &str = "sandbox.type = \"none\"";

    const SANDBOX: &str = "[sandbox]\ntype = \"bubblewrap\"";

    #[test]
    fn optional_settings_override_defaults() {
        let config = Config::parse(&format!(
            "{REQUIRED}\n{UNCONFINED}\nnexus = false\ntimeout_grace = \"1.5s\""
        ))
        .unwrap();
        assert!(config.activities && !config.nexus);
        assert_eq!(config.timeout_grace, Duration::from_millis(1500));
    }

    #[test]
    fn deployment_name_and_version_go_together() {
        const NAME: &str = "deployment_name = \"d\"";
        const VERSION: &str = "deployment_version = \"v1\"";
        for (extra, ok) in [
            (String::new(), true),
            (format!("{NAME}\n{VERSION}"), true),
            (NAME.to_string(), false),
            (VERSION.to_string(), false),
        ] {
            let config = Config::parse(&format!("{REQUIRED}\n{UNCONFINED}\n{extra}"));
            assert_eq!(config.is_ok(), ok, "{extra:?}");
        }
    }

    #[test]
    fn refuses_settings_of_another_lifecycle() {
        for (extra, want) in [
            ("", Some(Lifecycle::Pool)),
            ("lifecycle = \"pool\"\npool_size = 3", Some(Lifecycle::Pool)),
            (
                "lifecycle = \"per-task\"\nmax_concurrent_tasks = 3",
                Some(Lifecycle::PerTask),
            ),
            (
                "lifecycle = \"per-session\"\nmax_sessions = 3\nsession_idle_timeout = \"1m\"",
                Some(Lifecycle::PerSession),
            ),
            ("lifecycle = \"per-task\"\npool_size = 3", None),
            (
                "lifecycle = \"per-session\"\nmax_concurrent_tasks = 3",
                None,
            ),
            ("lifecycle = \"per-session\"", Some(Lifecycle::PerSession)),
            ("lifecycle = \"per-session\"\nmax_sessions = 0", None),
            ("max_sessions = 3", None),
            (
                "lifecycle = \"per-task\"\nsession_idle_timeout = \"1m\"",
                None,
            ),
            ("max_concurrent_tasks = 3", None),
            ("pool_size = 0", None),
        ] {
            let config = Config::parse(&format!("{REQUIRED}\n{UNCONFINED}\n{extra}"));
            assert_eq!(config.ok().map(|c| c.lifecycle), want, "{extra:?}");
        }
    }

    #[test]
    fn modal_sandbox_has_settings_of_its_own() {
        let parse = |sandbox: &str, rest: &str| {
            Config::parse(&format!(
                "{REQUIRED}\n{rest}\n[sandbox]\ntype = \"modal\"\n{sandbox}"
            ))
        };
        const REQUIRED_MODAL: &str = "app = \"workers\"\nimage = \"python:3.13\"";
        const PER_TASK: &str = "lifecycle = \"per-task\"";
        let config = parse(&format!("{REQUIRED_MODAL}\ncpu = 2"), PER_TASK).unwrap();
        assert!(config.pass_env().is_empty());
        let SandboxConfig::Modal(modal) = config.sandbox else {
            panic!("not Modal");
        };
        assert_eq!((modal.cpu, modal.network), (2.0, false));
        parse(REQUIRED_MODAL, "pool_size = 2").unwrap();
        parse(
            &format!("{REQUIRED_MODAL}\nlifetime = \"2h\""),
            "lifecycle = \"per-session\"",
        )
        .unwrap();
        for (sandbox, rest, want) in [
            ("app = \"workers\"", PER_TASK, "image"),
            ("image = \"python:3.13\"", PER_TASK, "app"),
            (
                &format!("{REQUIRED_MODAL}\nlifetime = \"140s\""),
                "lifecycle = \"pool\"",
                "shutdown_grace",
            ),
            (&format!("{REQUIRED_MODAL}\nread = []"), PER_TASK, "read"),
            (&format!("{REQUIRED_MODAL}\nlifetime = \"25h\""), "", "24h"),
            (
                &format!("{REQUIRED_MODAL}\nlifetime = \"1h\""),
                PER_TASK,
                "per-task",
            ),
            (&format!("{REQUIRED_MODAL}\ncpu = 0"), PER_TASK, "cpu"),
            (
                REQUIRED_MODAL,
                &format!("{PER_TASK}\npass_env = [\"MODAL_TOKEN_SECRET\"]"),
                "MODAL_TOKEN_SECRET",
            ),
        ] {
            let err = format!("{:#}", parse(sandbox, rest).unwrap_err());
            assert!(err.contains(want), "{err:?} does not mention {want:?}");
        }
    }

    #[test]
    fn openshell_sandbox_has_settings_of_its_own() {
        let parse = |sandbox: &str, rest: &str| {
            Config::parse(&format!(
                "{REQUIRED}\n{rest}\n[sandbox]\ntype = \"openshell\"\n{sandbox}"
            ))
        };
        const GATEWAY: &str = "gateway = \"https://localhost:17670\"";
        const IMAGE: &str = "image = \"acme/worker:1\"";
        const PER_TASK: &str = "lifecycle = \"per-task\"";
        let network = "network = [\"api.example.com:443\", \"[2001:db8::1]:80\"]";
        let config = parse(&format!("{GATEWAY}\n{IMAGE}\n{network}"), "").unwrap();
        assert!(config.pass_env().is_empty());
        let SandboxConfig::Openshell(openshell) = config.sandbox else {
            panic!("not OpenShell");
        };
        assert_eq!(openshell.workspace, "default");
        let destinations: Vec<_> = openshell
            .network
            .iter()
            .map(|d| (d.host.as_str(), d.port))
            .collect();
        assert_eq!(
            destinations,
            [("api.example.com", 443), ("[2001:db8::1]", 80)]
        );
        parse(&format!("{GATEWAY}\n{IMAGE}"), PER_TASK).unwrap();
        for (sandbox, rest, want) in [
            (IMAGE, "", "gateway"),
            (GATEWAY, "", "image"),
            (
                &format!("gateway = \"localhost:17670\"\n{IMAGE}"),
                "",
                "https://",
            ),
            (
                &format!("gateway = \"http://localhost:1\"\ntls_dir = \"/tls\"\n{IMAGE}"),
                "",
                "tls_dir",
            ),
            (
                &format!("{GATEWAY}\n{IMAGE}\nnetwork = true"),
                "",
                "sequence",
            ),
            (
                &format!("{GATEWAY}\n{IMAGE}\nnetwork = [\"api.example.com\"]"),
                "",
                "api.example.com",
            ),
            (
                &format!("{GATEWAY}\n{IMAGE}\nlifetime = \"1h\""),
                "",
                "lifetime",
            ),
            (
                &format!("{GATEWAY}\n{IMAGE}"),
                "pass_env = [\"OPENSHELL_TOKEN\"]",
                "OPENSHELL_TOKEN",
            ),
        ] {
            let err = format!("{:#}", parse(sandbox, rest).unwrap_err());
            assert!(err.contains(want), "{err:?} does not mention {want:?}");
        }
    }

    #[test]
    fn refuses_incomplete_or_unknown_settings() {
        for (text, want) in [
            (
                format!(
                    "{}\n{UNCONFINED}",
                    REQUIRED.replace("\"untrusted\"", "\"\"")
                ),
                "task_queue",
            ),
            (
                REQUIRED.replace("task_queue = \"untrusted\"", ""),
                "task_queue",
            ),
            (
                format!(
                    "{}\n{UNCONFINED}",
                    REQUIRED.replace("\"python\", \"worker.py\"", "")
                ),
                "command",
            ),
            (format!("{REQUIRED}\naddress = \"x:7233\""), "address"),
            (format!("{REQUIRED}\ntimeout_grace = \"soon\""), "soon"),
            (
                format!("{REQUIRED}\n{UNCONFINED}\npass_env = [\"LC_*\"]"),
                "LC_*",
            ),
            (
                format!("{REQUIRED}\n{UNCONFINED}\npass_env = [\"TEMPORAL_API_KEY\"]"),
                "TEMPORAL_API_KEY",
            ),
            (
                format!("{REQUIRED}\n{SANDBOX}\nread = [\"lib\"]"),
                "absolute",
            ),
            (
                format!("{REQUIRED}\n{SANDBOX}\nwrite = [\"/\"]"),
                "everything",
            ),
            (format!("{REQUIRED}\n{SANDBOX}\nnetwrok = true"), "netwrok"),
            (
                format!("{}\n{SANDBOX}", REQUIRED.replace("python", "bin/python")),
                "bin/python",
            ),
            (REQUIRED.to_string(), "missing field `sandbox`"),
            (
                format!("{REQUIRED}\n[sandbox]\ntype = \"none\"\nnetwork = true"),
                "unknown field `network`",
            ),
            (format!("{REQUIRED}\n[sandbox]\nnetwork = true"), "type"),
            (
                format!("{REQUIRED}\n[sandbox]\ntype = \"auto\""),
                "bubblewrap",
            ),
            (
                format!("{REQUIRED}\n{UNCONFINED}\nactivities = false\nnexus = false"),
                "nothing to do",
            ),
        ] {
            let err = format!("{:#}", Config::parse(&text).unwrap_err());
            assert!(err.contains(want), "{err:?} does not mention {want:?}");
        }
    }
}
