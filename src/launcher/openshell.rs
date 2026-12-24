//! Runs workers in sandboxes of OpenShell, whose gateway starts them with Docker, Podman, Kubernetes
//! or as virtual machines. Every worker gets a sandbox of its own, which is deleted with the worker.
//! Only workers of a session share one, if they belong to different proxies.
//! OpenShell has no time limit for sandboxes. If the proxy crashes it ends the workers, but their
//! sandboxes stay.

use super::{
    BoxFuture, Launched, Launcher, Program,
    remote::{self, Found, Process, STEP_TIMEOUT, Service},
};
use crate::config::{Destination, OpenShellConfig};
use anyhow::{Context, anyhow, bail, ensure};
use openshell_sdk::{
    AuthConfig, ClientConfig, ClientIdentity, DeleteOptions, OpenShellClient, SdkError,
    raw::proto::{
        CreateSandboxRequest, ExecSandboxEvent, ExecSandboxInput, ExecSandboxRequest,
        FilesystemPolicy, GetSandboxRequest, LandlockPolicy, NetworkBinary, NetworkEndpoint,
        NetworkPolicyRule, NetworkTlsMode, Sandbox, SandboxPhase, SandboxPolicy, SandboxSpec,
        SandboxTemplate, WatchSandboxRequest, WorkspaceSelector, exec_sandbox_event,
        exec_sandbox_input, sandbox_stream_event, workspace_selector,
    },
};
use std::{collections::HashMap, path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, duplex},
    time::{Instant, sleep, timeout},
};
use tokio_stream::StreamExt;
use tokio_util::io::ReaderStream;
use tonic::{Code, Status, Streaming};
use tracing::{debug, warn};
use uuid::Uuid;

/// Set for the proxy to sign in with a token.
const TOKEN_VAR: &str = "OPENSHELL_TOKEN";
/// Every sandbox of a proxy has this label, to find those that a crash left behind.
const LABEL: (&str, &str) = ("managed-by", "temporal-secure-activity-proxy");
/// Runs the worker. When it is gone, everything started since is killed, because that could keep its
/// output open. One by one: OpenShell does not let a process signal a group.
///
/// The worker gets its input through descriptor 3, because a shell gives a background command an
/// empty input otherwise.
const RUN_WORKER: &str = r#"
exec 3<&0
"$@" <&3 3<&- &
exec <&- 3<&-
wait $!
code=$?
for process in /proc/[0-9]*; do
  id=${process#/proc/}
  [ "$id" -gt "$$" ] && kill -s KILL "$id" 2>/dev/null
done
exit $code
"#;

/// Input is sent to the gateway in messages of at most this size.
const CHUNK: usize = 256 * 1024;
/// How often to look whether the sandbox of a worker is still there.
const CHECK_INTERVAL: Duration = Duration::from_secs(2);

pub struct OpenShellLauncher {
    command: Vec<String>,
    gateway: Arc<Gateway>,
}

/// What it takes to create a sandbox.
#[derive(Clone)]
struct Gateway {
    client: OpenShellClient,
    env: HashMap<String, String>,
    config: OpenShellConfig,
}

impl OpenShellLauncher {
    /// Connects to the gateway and runs a command in a sandbox, to find out now whether everything
    /// is in place.
    pub async fn connect(program: Program, config: OpenShellConfig) -> anyhow::Result<Self> {
        let client = OpenShellClient::connect(client_config(&config)?)
            .await
            .with_context(|| {
                format!("no connection to the OpenShell gateway {}", config.gateway)
            })?;
        let gateway = Arc::new(Gateway {
            client,
            env: remote::env(&program)?,
            config,
        });
        let probe = run_worker(vec!["true".to_string()]);
        let mut probe = remote::start(gateway.clone(), probe, None).await?;
        let status = timeout(STEP_TIMEOUT, probe.worker.wait())
            .await
            .context("the OpenShell sandbox does not respond")??;
        ensure!(
            status.success(),
            "the OpenShell sandbox does not work ({status}), see the output above"
        );
        Ok(Self {
            command: program.command,
            gateway,
        })
    }
}

/// How to reach the gateway and sign in to it.
fn client_config(config: &OpenShellConfig) -> anyhow::Result<ClientConfig> {
    let mut client = ClientConfig::new(&config.gateway);
    if let Some(dir) = &config.tls_dir {
        client.ca_cert = Some(read(&dir.join("ca.crt"))?);
        let certificate = dir.join("tls.crt");
        if certificate.exists() {
            let key = read(&dir.join("tls.key"))?;
            client.client_identity = Some(ClientIdentity::new(read(&certificate)?, key));
        }
    }
    if let Ok(token) = std::env::var(TOKEN_VAR) {
        ensure!(
            config.gateway.starts_with("https://"),
            "{TOKEN_VAR} is set, but would go unencrypted to {}",
            config.gateway
        );
        client.auth = Some(AuthConfig::oidc(token));
    }
    Ok(client)
}

fn read(path: &Path) -> anyhow::Result<Vec<u8>> {
    std::fs::read(path).with_context(|| format!("sandbox: cannot read {}", path.display()))
}

impl Launcher for OpenShellLauncher {
    fn launch(
        &self,
        _limit: Option<Duration>,
        session: Option<Uuid>,
    ) -> BoxFuture<'_, anyhow::Result<Launched>> {
        let (gateway, command) = (self.gateway.clone(), self.command.clone());
        // In a task of its own, so that dropping the future does not cut off a call to the gateway
        // and lose track of what it started. A worker nobody takes is dropped and so ended.
        let start = tokio::spawn(async move {
            match session {
                Some(session) => {
                    let names = gateway.shared_names(session);
                    remote::start_shared(gateway, names, command).await
                }
                None => remote::start(gateway, run_worker(command), None).await,
            }
        });
        Box::pin(async {
            start
                .await
                .context("starting a worker on OpenShell failed")?
        })
    }
}

/// A sandbox that was ready.
#[derive(Clone)]
struct OpenShellSandbox {
    name: String,
    /// Tells it from later ones with the same name.
    id: String,
}

impl Service for Gateway {
    type Sandbox = OpenShellSandbox;

    async fn create(
        &self,
        name: Option<&str>,
        _limit: Option<Duration>,
    ) -> anyhow::Result<Option<OpenShellSandbox>> {
        let shared = name.is_some();
        // Chosen here, so that the sandbox can be deleted even if creating it seems to fail.
        let name = name.map_or_else(new_name, String::from);
        let config = &self.config;
        let request = CreateSandboxRequest {
            name: name.clone(),
            labels: HashMap::from([(LABEL.0.to_string(), LABEL.1.to_string())]),
            workspace_scope: self.workspace(),
            spec: Some(SandboxSpec {
                // Not with the command, which the gateway writes to its log.
                environment: self.env.clone(),
                template: Some(SandboxTemplate {
                    image: config.image.clone(),
                    resources: Some(resources(config)),
                    ..Default::default()
                }),
                policy: Some(policy(&config.network)),
                // Without a command it is a shell, which takes 5 seconds to end.
                command: vec!["sleep".to_string(), "infinity".to_string()],
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut client = self.client.raw_grpc();
        let created = timeout(STEP_TIMEOUT, client.create_sandbox(request)).await;
        let id = match created {
            Ok(Ok(response)) => id(response.into_inner().sandbox.as_ref()),
            Ok(Err(e)) if shared && e.code() == Code::AlreadyExists => return Ok(None),
            failed => {
                // Another proxy may have created the shared one.
                if !shared {
                    self.end_by_name(&name).await;
                }
                return Err(match failed {
                    Ok(Err(e)) => anyhow!("could not create an OpenShell sandbox: {}", text(&e)),
                    _ => anyhow!("the OpenShell gateway took too long to create a sandbox"),
                });
            }
        };
        let sandbox = OpenShellSandbox { name, id };
        if let Err(e) = self.wait_until_ready(&sandbox.name).await {
            self.end(&sandbox).await;
            return Err(e);
        }
        Ok(Some(sandbox))
    }

    async fn find(&self, name: &str) -> anyhow::Result<Found<OpenShellSandbox>> {
        let Some(sandbox) = self.get(name).await? else {
            return Ok(Found::Gone);
        };
        let found = OpenShellSandbox {
            name: name.to_string(),
            id: id(Some(&sandbox)),
        };
        if phase(&sandbox) == SandboxPhase::Deleting {
            return Ok(Found::Gone);
        }
        if let Err(e) = self.wait_until_ready(name).await {
            debug!(name, "Deleting a shared sandbox that does not work: {e:#}");
            self.end(&found).await;
            return Ok(Found::Gone);
        }
        Ok(Found::Sandbox(found))
    }

    async fn run(
        &self,
        sandbox: &OpenShellSandbox,
        command: Vec<String>,
    ) -> anyhow::Result<Process> {
        let (input, worker_input) = duplex(CHUNK);
        let (worker_output, output) = duplex(CHUNK);
        let events = self.exec(&sandbox.name, command, worker_input).await?;
        let (gateway, sandbox) = (self.clone(), sandbox.clone());
        let serve = async move {
            tokio::select! {
                served = serve(events, worker_output) => served,
                // The gateway does not end the streams of a sandbox that is deleted.
                _ = gateway.until_gone(&sandbox) => {
                    Err("the OpenShell sandbox was deleted".to_string())
                }
            }
        };
        Ok(Process {
            input,
            output,
            serve: Box::pin(serve),
        })
    }

    async fn end(&self, sandbox: &OpenShellSandbox) {
        // The gateway deletes by name only, and that can belong to a new sandbox by now.
        match self.get(&sandbox.name).await {
            Ok(Some(current)) if id(Some(&current)) == sandbox.id => {}
            Ok(_) => return debug!(sandbox = sandbox.name, "The OpenShell sandbox is gone"),
            Err(e) => warn!(sandbox = sandbox.name, "{e:#}"),
        }
        self.end_by_name(&sandbox.name).await;
    }

    fn id(sandbox: &OpenShellSandbox) -> String {
        sandbox.name.clone()
    }

    fn ends_at(_sandbox: &OpenShellSandbox) -> Option<Instant> {
        None
    }
}

impl Gateway {
    /// OpenShell takes at most 19 characters.
    fn shared_names(&self, session: Uuid) -> [String; 2] {
        let OpenShellConfig {
            image,
            cpu,
            memory_mib,
            network,
            // Say where the sandbox is and not what it is, and may differ between machines.
            gateway: _,
            tls_dir: _,
            workspace: _,
        } = &self.config;
        remote::shared_names(session, &(image, cpu, memory_mib, network))
            .map(|name| format!("s-{:016x}", name.as_u64_pair().0))
    }

    async fn get(&self, name: &str) -> anyhow::Result<Option<Sandbox>> {
        let request = GetSandboxRequest {
            name: name.to_string(),
            workspace_scope: self.workspace(),
        };
        let mut client = self.client.raw_grpc();
        let found = timeout(STEP_TIMEOUT, client.get_sandbox(request))
            .await
            .context("the OpenShell gateway does not respond")?;
        match found {
            Ok(response) => Ok(response.into_inner().sandbox),
            Err(e) if e.code() == Code::NotFound => Ok(None),
            Err(e) => bail!("could not look for an OpenShell sandbox: {}", text(&e)),
        }
    }

    /// Returns when a sandbox was deleted or is just being deleted.
    async fn until_gone(&self, sandbox: &OpenShellSandbox) {
        loop {
            sleep(CHECK_INTERVAL).await;
            match self.get(&sandbox.name).await {
                Ok(Some(current))
                    if id(Some(&current)) == sandbox.id
                        && phase(&current) != SandboxPhase::Deleting => {}
                Ok(_) => return,
                Err(e) => debug!(sandbox = sandbox.name, "{e:#}"),
            }
        }
    }

    async fn wait_until_ready(&self, name: &str) -> anyhow::Result<()> {
        let mut client = self.client.raw_grpc();
        let ready = async {
            let request = WatchSandboxRequest {
                sandbox: name.to_string(),
                follow_status: true,
                stop_on_terminal: true,
                workspace_scope: self.workspace(),
                ..Default::default()
            };
            let mut events = client.watch_sandbox(request).await?.into_inner();
            let mut last = None;
            while let Some(event) = events.message().await? {
                if let Some(sandbox_stream_event::Payload::Sandbox(sandbox)) = event.payload {
                    if phase(&sandbox) == SandboxPhase::Ready {
                        return Ok(None);
                    }
                    last = Some(sandbox);
                }
            }
            Ok::<_, Status>(Some(last.unwrap_or_default()))
        };
        let failed = timeout(STEP_TIMEOUT, ready)
            .await
            .context("the OpenShell gateway took too long to start a sandbox")?
            .map_err(|e| anyhow!("could not create an OpenShell sandbox: {}", text(&e)))?;
        if let Some(sandbox) = failed {
            let status = sandbox.status.as_ref();
            let reasons: Vec<_> = status
                .iter()
                .flat_map(|status| &status.conditions)
                .filter(|c| c.status != "True" && !c.message.is_empty())
                .map(|c| c.message.as_str())
                .collect();
            bail!(
                "an OpenShell sandbox did not start ({}): {}",
                phase(&sandbox).as_str_name(),
                reasons.join("; ")
            );
        }
        Ok(())
    }

    /// Starts a command in a sandbox that is ready.
    async fn exec(
        &self,
        sandbox: &str,
        command: Vec<String>,
        input: impl AsyncRead + Send + 'static,
    ) -> anyhow::Result<Streaming<ExecSandboxEvent>> {
        let start = exec_sandbox_input::Payload::Start(ExecSandboxRequest {
            sandbox: sandbox.to_string(),
            command,
            // A shell's startup files could write to the output.
            no_login_shell: true,
            workspace_scope: self.workspace(),
            ..Default::default()
        });
        // The worker's input ends with these messages.
        let input = ReaderStream::with_capacity(input, CHUNK)
            .map_while(|chunk| Some(exec_sandbox_input::Payload::Stdin(chunk.ok()?.to_vec())));
        let messages = tokio_stream::once(start)
            .chain(input)
            .map(|payload| ExecSandboxInput {
                payload: Some(payload),
            });
        let mut client = self.client.raw_grpc();
        let events = timeout(STEP_TIMEOUT, client.exec_sandbox_interactive(messages))
            .await
            .context("the OpenShell sandbox does not respond")?
            .map_err(|e| {
                let e = text(&e);
                anyhow!("could not start the worker in the OpenShell sandbox: {e}")
            })?;
        Ok(events.into_inner())
    }

    async fn end_by_name(&self, name: &str) {
        let error = match timeout(STEP_TIMEOUT, self.delete(name)).await {
            Ok(Ok(())) => return debug!(sandbox = name, "Deleted the OpenShell sandbox"),
            Ok(Err(e)) => e.grpc_status().map_or_else(|| e.to_string(), text),
            Err(_) => "the gateway does not respond".to_string(),
        };
        warn!(
            sandbox = name,
            error, "Could not delete an OpenShell sandbox, it stays until someone does"
        );
    }

    async fn delete(&self, name: &str) -> Result<(), SdkError> {
        let options = DeleteOptions {
            allow_missing: true,
        };
        let workspace = self.client.workspace(&self.config.workspace);
        workspace.delete_sandbox(name, options).await?;
        Ok(())
    }

    fn workspace(&self) -> Option<WorkspaceSelector> {
        Some(WorkspaceSelector {
            selection: Some(workspace_selector::Selection::Workspace(
                self.config.workspace.clone(),
            )),
        })
    }
}

/// A name for a sandbox that no other has. OpenShell takes at most 19 characters.
fn new_name() -> String {
    format!("w-{:016x}", Uuid::new_v4().as_u64_pair().0)
}

fn run_worker(command: Vec<String>) -> Vec<String> {
    ["sh", "-c", RUN_WORKER, "worker"]
        .map(String::from)
        .into_iter()
        .chain(command)
        .collect()
}

/// The id of a sandbox, which the gateway makes up.
fn id(sandbox: Option<&Sandbox>) -> String {
    sandbox
        .and_then(|s| s.metadata.as_ref())
        .map(|m| m.id.clone())
        .unwrap_or_default()
}

fn phase(sandbox: &Sandbox) -> SandboxPhase {
    sandbox
        .status
        .as_ref()
        .map_or_else(Default::default, |s| s.phase())
}

/// The most a sandbox may use.
fn resources(config: &OpenShellConfig) -> prost_types::Struct {
    use prost_types::{Struct, Value, value::Kind};
    let object = |fields: Vec<(&str, Kind)>| Struct {
        fields: fields
            .into_iter()
            .map(|(name, kind)| (name.to_string(), Value { kind: Some(kind) }))
            .collect(),
    };
    let millicores = (config.cpu * 1000.0).ceil();
    let limits = object(vec![
        ("cpu", Kind::StringValue(format!("{millicores}m"))),
        (
            "memory",
            Kind::StringValue(format!("{}Mi", config.memory_mib)),
        ),
    ]);
    object(vec![("limits", Kind::StructValue(limits))])
}

/// What a worker may do. Always sent, because an image can bring a policy of its own otherwise.
fn policy(network: &[Destination]) -> SandboxPolicy {
    let endpoints = network.iter().map(|destination| NetworkEndpoint {
        host: destination.host.clone(),
        ports: vec![destination.port.into()],
        // The gateway would replace the server's certificate with its own.
        tls: NetworkTlsMode::Skip.into(),
        ..Default::default()
    });
    let rule = NetworkPolicyRule {
        name: "worker".to_string(),
        endpoints: endpoints.collect(),
        // Every program.
        binaries: vec![NetworkBinary {
            path: "/**".to_string(),
        }],
    };
    SandboxPolicy {
        version: 1,
        filesystem: Some(FilesystemPolicy {
            include_workdir: true,
            read_only: vec!["/".to_string()],
            read_write: vec!["/tmp".to_string(), "/dev/null".to_string()],
        }),
        landlock: Some(LandlockPolicy {
            compatibility: "hard_requirement".to_string(),
        }),
        network_policies: match network {
            [] => HashMap::new(),
            _ => HashMap::from([("worker".to_string(), rule)]),
        },
        ..Default::default()
    }
}

/// Carries a worker's output until it exits, then returns its exit code.
async fn serve(
    mut events: Streaming<ExecSandboxEvent>,
    mut output: impl AsyncWrite + Unpin,
) -> Result<i32, String> {
    use exec_sandbox_event::Payload;
    let mut errors = tokio::io::stderr();
    loop {
        let event = events
            .message()
            .await
            .map_err(|e| format!("lost the connection to the OpenShell sandbox: {}", text(&e)))?
            .ok_or("the OpenShell gateway did not say how the worker ended")?;
        // Writing fails if nobody reads any more. The rest is still taken, to see the worker end.
        match event.payload {
            Some(Payload::Stdout(chunk)) => {
                let _ = output.write_all(&chunk.data).await;
            }
            Some(Payload::Stderr(chunk)) => {
                let _ = errors.write_all(&chunk.data).await;
                let _ = errors.flush().await;
            }
            Some(Payload::Exit(exit)) => return Ok(exit.exit_code),
            None => {}
        }
    }
}

/// What the gateway says about an error, without the metadata that comes with it.
fn text(status: &Status) -> String {
    format!("{} ({:?})", status.message(), status.code())
}

/// These need an OpenShell gateway that can get the image `debian:trixie-slim`. Its URL is in
/// `TEST_OPENSHELL_GATEWAY` and, if it has them, the directory with its certificates in
/// `TEST_OPENSHELL_TLS_DIR`. Run with `cargo test openshell -- --ignored`.
#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    const MINUTE: Duration = Duration::from_secs(60);

    /// A launcher whose workers run a script.
    async fn connect(script: &str, network: &[&str]) -> OpenShellLauncher {
        let program = Program {
            command: ["bash", "-c", script].map(String::from).to_vec(),
            env: vec![("PASSED".to_string(), "a 'value'".into())],
        };
        let config = OpenShellConfig {
            gateway: std::env::var("TEST_OPENSHELL_GATEWAY").expect("TEST_OPENSHELL_GATEWAY"),
            tls_dir: std::env::var_os("TEST_OPENSHELL_TLS_DIR").map(Into::into),
            workspace: "default".to_string(),
            image: "debian:trixie-slim".to_string(),
            cpu: 0.5,
            memory_mib: 256,
            network: network
                .iter()
                .map(|destination| {
                    let (host, port) = destination.rsplit_once(':').unwrap();
                    Destination {
                        host: host.to_string(),
                        port: port.parse().unwrap(),
                    }
                })
                .collect(),
        };
        OpenShellLauncher::connect(program, config).await.unwrap()
    }

    async fn soon<T>(what: impl Future<Output = T>) -> T {
        timeout(Duration::from_secs(30), what)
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

    async fn all_output(launcher: &OpenShellLauncher) -> String {
        let mut launched = launcher.launch(Some(MINUTE), None).await.unwrap();
        let mut output = String::new();
        soon(launched.output.read_to_string(&mut output))
            .await
            .unwrap();
        soon(launched.worker.wait()).await.unwrap();
        output
    }

    /// Whether the gateway has deleted a sandbox, or does so soon.
    async fn is_gone(launcher: &OpenShellLauncher, id: &str) -> bool {
        for _ in 0..20 {
            let request = WatchSandboxRequest {
                sandbox: id.to_string(),
                follow_status: true,
                stop_on_terminal: true,
                workspace_scope: launcher.gateway.workspace(),
                ..Default::default()
            };
            let watched = launcher
                .gateway
                .client
                .raw_grpc()
                .watch_sandbox(request)
                .await;
            if watched.is_err_and(|e| e.code() == tonic::Code::NotFound) {
                return true;
            }
            sleep(Duration::from_millis(500)).await;
        }
        false
    }

    #[tokio::test]
    #[ignore = "needs OpenShell"]
    async fn worker_talks_over_its_streams_and_exits_when_input_closes() {
        let launcher = connect("echo $PASSED; cat; exit 3", &[]).await;
        let mut launched = launcher.launch(Some(MINUTE), None).await.unwrap();
        assert_eq!(line(&mut launched).await, "a 'value'");
        let sent: Vec<u8> = (0..20_000_000u32).map(|i| (i % 251) as u8).collect();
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
        assert!(is_gone(&launcher, &launched.id).await);
    }

    #[tokio::test]
    #[ignore = "needs OpenShell"]
    async fn what_a_worker_started_ends_with_it() {
        // The background process holds the output open.
        let launcher = connect("sleep 600 & setsid sleep 600 & echo started", &[]).await;
        let mut launched = launcher.launch(Some(MINUTE), None).await.unwrap();
        assert_eq!(line(&mut launched).await, "started");
        assert!(soon(launched.worker.wait()).await.unwrap().success());
        assert!(is_gone(&launcher, &launched.id).await);
    }

    #[tokio::test]
    #[ignore = "needs OpenShell"]
    async fn workers_are_apart_and_end_when_killed_or_dropped() {
        // Fills its output, which nobody reads, once it has said what it found.
        let script = "ls /tmp | wc -l; echo x > /tmp/file; read; exec cat /dev/zero";
        let launcher = connect(script, &[]).await;
        let mut other = launcher.launch(None, None).await.unwrap();
        assert_eq!(line(&mut other).await, "0");
        for kill in [true, false] {
            let mut launched = launcher.launch(None, None).await.unwrap();
            assert_eq!(line(&mut launched).await, "0");
            launched.input.write_all(b"\n").await.unwrap();
            sleep(Duration::from_secs(2)).await;
            if kill {
                soon(launched.worker.kill()).await.unwrap();
                assert!(!soon(launched.worker.wait()).await.unwrap().success());
            } else {
                drop(launched.worker);
            }
            assert!(is_gone(&launcher, &launched.id).await);
        }
        assert!(
            timeout(Duration::from_secs(1), other.worker.wait())
                .await
                .is_err()
        );
        soon(other.worker.kill()).await.unwrap();
    }

    #[tokio::test]
    #[ignore = "needs OpenShell"]
    async fn a_worker_is_lost_when_its_sandbox_is_deleted() {
        let launcher = connect("cat", &[]).await;
        let mut launched = launcher.launch(None, None).await.unwrap();
        launcher.gateway.delete(&launched.id).await.unwrap();
        soon(launched.worker.wait()).await.unwrap_err();
    }

    #[tokio::test]
    #[ignore = "needs OpenShell"]
    async fn worker_can_write_only_to_its_own_directories() {
        let script = "for d in /tmp . /etc /usr/bin /dev/shm; do
              (echo x > $d/new) 2>/dev/null && echo $d
            done; id -u | grep -qx 0 && echo root; exit 0";
        let launcher = connect(script, &[]).await;
        assert_eq!(all_output(&launcher).await, "/tmp\n.\n");
    }

    #[tokio::test]
    #[ignore = "needs OpenShell"]
    async fn network_opens_only_the_listed_destinations() {
        let script = "for host in pypi.org github.com; do
              (exec 3<>/dev/tcp/$host/443) 2>/dev/null && echo $host
            done; exit 0";
        for (network, want) in [(&[][..], ""), (&["pypi.org:443"], "pypi.org\n")] {
            let launcher = connect(script, network).await;
            assert_eq!(all_output(&launcher).await, want);
        }
    }

    #[tokio::test]
    #[ignore = "needs OpenShell"]
    async fn workers_of_a_session_share_a_sandbox() {
        let script = "echo x >> /tmp/file; wc -l < /tmp/file; sleep 600 & cat";
        // Two proxies.
        let (one, other) = tokio::join!(connect(script, &[]), connect(script, &[]));
        let session = Some(Uuid::new_v4());
        let (first, second) = tokio::join!(one.launch(None, session), other.launch(None, session));
        let (mut first, mut second) = (first.unwrap(), second.unwrap());
        assert_eq!(first.id, second.id);
        let lines = [line(&mut first).await, line(&mut second).await];
        assert!(lines.contains(&"2".to_string()), "{lines:?}");
        let mut elsewhere = one.launch(None, Some(Uuid::new_v4())).await.unwrap();
        assert_eq!(line(&mut elsewhere).await, "1");
        soon(elsewhere.worker.kill()).await.unwrap();

        soon(first.worker.kill()).await.unwrap();
        second.input.write_all(b"still here\n").await.unwrap();
        assert_eq!(line(&mut second).await, "still here");
        let mut third = one.launch(None, session).await.unwrap();
        assert_eq!(line(&mut third).await, "3");
        soon(second.worker.kill()).await.unwrap();
        soon(third.worker.kill()).await.unwrap();
        assert!(is_gone(&one, &first.id).await);
        // The name is free again.
        let mut next = other.launch(None, session).await.unwrap();
        assert_eq!(line(&mut next).await, "1");
        soon(next.worker.kill()).await.unwrap();
    }
}
