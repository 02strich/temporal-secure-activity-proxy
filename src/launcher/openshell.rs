//! Runs workers in sandboxes of OpenShell, whose gateway starts them with Docker, Podman, Kubernetes
//! or as virtual machines. Every worker gets a sandbox of its own, which is deleted with the worker.
//! Its main process is a timer, so that it also ends without the proxy.

use super::{
    BoxFuture, Launched, Launcher, Program,
    remote::{self, PROBE_LIMIT, STEP_TIMEOUT},
};
use crate::config::{Destination, OpenShellConfig};
use anyhow::{Context, anyhow, bail, ensure};
use proto::{
    CreateSandboxRequest, DeleteSandboxRequest, ExecSandboxEvent, ExecSandboxInput,
    ExecSandboxRequest, FilesystemPolicy, LandlockPolicy, ListSandboxesRequest, NetworkBinary,
    NetworkEndpoint, NetworkPolicyRule, NetworkTlsMode, Sandbox, SandboxPhase, SandboxPolicy,
    SandboxSpec, SandboxTemplate, WatchSandboxRequest, WorkspaceSelector, exec_sandbox_event,
    exec_sandbox_input, open_shell_client::OpenShellClient, sandbox_stream_event,
    workspace_selector::Selection,
};
use std::{collections::HashMap, path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, duplex},
    time::{Instant, timeout},
};
use tokio_stream::StreamExt;
use tokio_util::io::ReaderStream;
use tonic::{
    Request, Status, Streaming,
    metadata::{Ascii, MetadataValue},
    service::{Interceptor, interceptor::InterceptedService},
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity},
};
use tracing::{debug, info, warn};
use uuid::Uuid;

/// The part of the gateway's API that is used here.
mod proto {
    tonic::include_proto!("openshell.v1");
}

/// Set for the proxy to sign in with a token.
const TOKEN_VAR: &str = "OPENSHELL_TOKEN";
/// Every sandbox of a proxy has this label.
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

type Client = OpenShellClient<InterceptedService<Channel, SignIn>>;

pub struct OpenShellLauncher {
    command: Vec<String>,
    gateway: Arc<Gateway>,
}

/// What it takes to create a sandbox.
struct Gateway {
    client: Client,
    env: HashMap<String, String>,
    config: OpenShellConfig,
}

/// Adds the token, if there is one, to every request.
#[derive(Clone)]
struct SignIn(Option<MetadataValue<Ascii>>);

impl Interceptor for SignIn {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if let Some(token) = &self.0 {
            request
                .metadata_mut()
                .insert("authorization", token.clone());
        }
        Ok(request)
    }
}

impl OpenShellLauncher {
    /// Connects to the gateway and runs a command in a sandbox, to find out now whether everything
    /// is in place.
    pub async fn connect(program: Program, config: OpenShellConfig) -> anyhow::Result<Self> {
        let token = match std::env::var(TOKEN_VAR) {
            Ok(token) => {
                ensure!(
                    config.gateway.starts_with("https://"),
                    "{TOKEN_VAR} is set, but would go unencrypted to {}",
                    config.gateway
                );
                let mut value = MetadataValue::try_from(format!("Bearer {token}"))
                    .with_context(|| format!("{TOKEN_VAR} is not a token"))?;
                value.set_sensitive(true);
                Some(value)
            }
            Err(_) => None,
        };
        let channel = endpoint(&config)?.connect().await.with_context(|| {
            format!("no connection to the OpenShell gateway {}", config.gateway)
        })?;
        let gateway = Arc::new(Gateway {
            client: OpenShellClient::with_interceptor(channel, SignIn(token)),
            env: remote::env(&program)?,
            config,
        });
        gateway
            .delete_leftovers()
            .await
            .context("could not list the OpenShell sandboxes")?;
        let probe = vec!["true".to_string()];
        let mut probe = gateway.clone().start(probe, Some(PROBE_LIMIT)).await?;
        let status = probe.worker.wait().await?;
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

/// How to reach the gateway.
fn endpoint(config: &OpenShellConfig) -> anyhow::Result<Endpoint> {
    let mut endpoint = Endpoint::from_shared(config.gateway.clone())
        .context("sandbox: gateway")?
        .connect_timeout(Duration::from_secs(10))
        // Notices a connection that is gone while a worker has nothing to do.
        .http2_keep_alive_interval(Duration::from_secs(10))
        .keep_alive_while_idle(true);
    if config.gateway.starts_with("https://") {
        let mut tls = ClientTlsConfig::new();
        if let Some(dir) = &config.tls_dir {
            tls = tls.ca_certificate(Certificate::from_pem(read(&dir.join("ca.crt"))?));
            let certificate = dir.join("tls.crt");
            if certificate.exists() {
                let key = read(&dir.join("tls.key"))?;
                tls = tls.identity(Identity::from_pem(read(&certificate)?, key));
            }
        } else {
            tls = tls.with_native_roots();
        }
        endpoint = endpoint.tls_config(tls).context("sandbox: tls_dir")?;
    }
    Ok(endpoint)
}

fn read(path: &Path) -> anyhow::Result<Vec<u8>> {
    std::fs::read(path).with_context(|| format!("sandbox: cannot read {}", path.display()))
}

impl Launcher for OpenShellLauncher {
    fn launch(&self, limit: Option<Duration>) -> BoxFuture<'_, anyhow::Result<Launched>> {
        // In a task of its own, so that dropping the future does not cut off a call to the gateway
        // and lose track of what it started. A worker nobody takes is dropped and so ended.
        let start = tokio::spawn(self.gateway.clone().start(self.command.clone(), limit));
        Box::pin(async {
            start
                .await
                .context("starting a worker on OpenShell failed")?
        })
    }
}

impl Gateway {
    async fn start(
        self: Arc<Self>,
        command: Vec<String>,
        limit: Option<Duration>,
    ) -> anyhow::Result<Launched> {
        // Chosen here, so that the sandbox can be deleted even if creating it seems to fail.
        let name = new_name();
        let lifetime = remote::lifetime(limit, self.config.lifetime());
        let ends_at = Instant::now() + lifetime;
        let (input, worker_input) = duplex(CHUNK);
        let (worker_output, output) = duplex(CHUNK);
        let started = async {
            self.create_sandbox(&name, lifetime).await?;
            self.exec(&name, command, worker_input).await
        };
        let events = match started.await {
            Ok(events) => events,
            Err(e) => {
                self.end(&name).await;
                return Err(e);
            }
        };
        let id = name.clone();
        let serve = serve(events, worker_output);
        let end = async move { self.end(&name).await };
        Ok(remote::spawn_task(id, ends_at, (input, output), serve, end))
    }

    /// Creates a sandbox that ends after `lifetime`, and waits until it is ready.
    async fn create_sandbox(&self, name: &str, lifetime: Duration) -> anyhow::Result<()> {
        let config = &self.config;
        let request = CreateSandboxRequest {
            name: name.to_string(),
            labels: HashMap::from([(LABEL.0.to_string(), LABEL.1.to_string())]),
            workspace_scope: self.workspace(),
            spec: Some(SandboxSpec {
                // Not with the command, which the gateway writes to its log.
                environment: self.env.clone(),
                template: Some(SandboxTemplate {
                    image: config.image.clone(),
                    resources: Some(resources(config)),
                }),
                policy: Some(policy(&config.network)),
                command: vec!["sleep".to_string(), lifetime.as_secs().to_string()],
            }),
        };
        let mut client = self.client.clone();
        let ready = async {
            client.create_sandbox(request).await?;
            let request = WatchSandboxRequest {
                sandbox: name.to_string(),
                follow_status: true,
                stop_on_terminal: true,
                workspace_scope: self.workspace(),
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

    /// Starts the worker in a sandbox that is ready.
    async fn exec(
        &self,
        sandbox: &str,
        command: Vec<String>,
        input: impl AsyncRead + Send + 'static,
    ) -> anyhow::Result<Streaming<ExecSandboxEvent>> {
        let command = ["sh", "-c", RUN_WORKER, "worker"]
            .map(String::from)
            .into_iter()
            .chain(command)
            .collect();
        let start = exec_sandbox_input::Payload::Start(ExecSandboxRequest {
            sandbox: sandbox.to_string(),
            command,
            // A shell's startup files could write to the output.
            no_login_shell: true,
            workspace_scope: self.workspace(),
        });
        // The worker's input ends with these messages.
        let input = ReaderStream::with_capacity(input, CHUNK)
            .map_while(|chunk| chunk.ok().map(exec_sandbox_input::Payload::Stdin));
        let messages = tokio_stream::once(start)
            .chain(input)
            .map(|payload| ExecSandboxInput {
                payload: Some(payload),
            });
        let mut client = self.client.clone();
        let events = timeout(STEP_TIMEOUT, client.exec_sandbox_interactive(messages))
            .await
            .context("the OpenShell sandbox does not respond")?
            .map_err(|e| {
                let e = text(&e);
                anyhow!("could not start the worker in the OpenShell sandbox: {e}")
            })?;
        Ok(events.into_inner())
    }

    /// Ends a sandbox and everything in it.
    async fn end(&self, name: &str) {
        let error = match timeout(STEP_TIMEOUT, self.delete(name)).await {
            Ok(Ok(())) => return debug!(sandbox = name, "Deleted the OpenShell sandbox"),
            Ok(Err(e)) => text(&e),
            Err(_) => "the gateway does not respond".to_string(),
        };
        warn!(
            sandbox = name,
            error, "Could not delete an OpenShell sandbox, it runs until its time limit"
        );
    }

    async fn delete(&self, name: &str) -> Result<(), Status> {
        let request = DeleteSandboxRequest {
            name: name.to_string(),
            allow_missing: true,
            workspace_scope: self.workspace(),
        };
        self.client.clone().delete_sandbox(request).await?;
        Ok(())
    }

    /// Deletes the sandboxes of proxies that crashed, once their time limit has passed. No other
    /// proxy still uses one that has ended.
    async fn delete_leftovers(&self) -> anyhow::Result<()> {
        let mut request = ListSandboxesRequest {
            label_selector: format!("{}={}", LABEL.0, LABEL.1),
            workspace_scope: self.workspace(),
            ..Default::default()
        };
        let mut ended = Vec::new();
        loop {
            let page = self.client.clone().list_sandboxes(request.clone()).await;
            let page = page.map_err(|e| anyhow!(text(&e)))?.into_inner();
            ended.extend(page.sandboxes.into_iter().filter(has_ended));
            if page.next_page_token.is_empty() {
                break;
            }
            request.page_token = page.next_page_token;
        }
        for sandbox in ended {
            let name = sandbox.metadata.unwrap_or_default().name;
            info!(sandbox = name, "Deleting a leftover OpenShell sandbox");
            self.end(&name).await;
        }
        Ok(())
    }

    fn workspace(&self) -> Option<WorkspaceSelector> {
        Some(WorkspaceSelector {
            selection: Some(Selection::Workspace(self.config.workspace.clone())),
        })
    }
}

/// A name for a sandbox that no other has. OpenShell takes at most 19 characters.
fn new_name() -> String {
    format!("w-{:016x}", Uuid::new_v4().as_u64_pair().0)
}

fn phase(sandbox: &Sandbox) -> SandboxPhase {
    sandbox
        .status
        .as_ref()
        .map_or_else(Default::default, |s| s.phase())
}

fn has_ended(sandbox: &Sandbox) -> bool {
    use SandboxPhase::{Completed, Error, Stopped};
    matches!(phase(sandbox), Completed | Error | Stopped)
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
    use tokio::{io::AsyncReadExt, time::sleep};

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
            lifetime: Some(10 * MINUTE),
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
        let mut launched = launcher.launch(Some(MINUTE)).await.unwrap();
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
            };
            let watched = launcher.gateway.client.clone().watch_sandbox(request).await;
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
        let mut launched = launcher.launch(Some(MINUTE)).await.unwrap();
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
        let mut launched = launcher.launch(Some(MINUTE)).await.unwrap();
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
    async fn a_sandbox_ends_at_its_limit_and_is_cleaned_up() {
        let launcher = connect("sleep 600", &[]).await;
        // What a proxy that crashes leaves behind.
        let name = new_name();
        let limit = Duration::from_secs(8);
        launcher.gateway.create_sandbox(&name, limit).await.unwrap();
        launcher.gateway.delete_leftovers().await.unwrap();
        let input = tokio::io::empty();
        let running = launcher
            .gateway
            .exec(&name, vec!["true".to_string()], input);
        running.await.expect("should not be deleted while in use");
        sleep(limit + Duration::from_secs(2)).await;
        launcher.gateway.delete_leftovers().await.unwrap();
        assert!(is_gone(&launcher, &name).await);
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
}
