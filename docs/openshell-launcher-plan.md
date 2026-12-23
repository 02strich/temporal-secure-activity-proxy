# Plan: OpenShell launcher

Status: not started. Written 2026-12-21, based on proxy commit `b29787cd` and
OpenShell v0.1.13. From reading OpenShell's docs, protocol and parts of its source;
nothing has been run. OpenShell releases about weekly, so recheck the facts below
before starting.

## Goal

A fourth way to run workers, `type = "openshell"`, next to no sandbox,
`sandbox-exec` and `bubblewrap`. It would add CPU and memory limits, network rules per
destination, a real container on macOS, and workers on Kubernetes or another
machine. The price is a gateway service to operate and a container image for each
worker.

If stronger isolation on one Linux machine is all that is needed, bubblewrap plus
CPU and memory limits is much less to operate.

## What OpenShell offers

- A gateway manages sandboxes through a gRPC API. Compute drivers: Docker, Podman,
  microVM, Kubernetes.
- `ExecSandboxInteractive` runs a command in a ready sandbox. The client streams
  stdin, the server streams stdout, stderr and the exit code. `tty = false` works
  since the fix for issue 2228.
- When the exec channel closes, the supervisor terminates the command.
- The command runs through `bash -lc`, or `bash -c` with `no_login_shell`. The image
  therefore needs bash.
- The Rust SDK (`openshell-sdk`) comes from the Git repository only. It uses tonic
  and prost 0.14, as the proxy does, and needs Rust 1.95. It wraps creating,
  waiting for and deleting sandboxes. Interactive exec needs its raw gRPC client.
- A package-managed local gateway expects a client certificate. The docs say the SDK
  does not support that, but its `ClientConfig` has a `client_identity`.
- Docker and Podman refuse an image that runs as root, unless the policy names
  another user. Bind mounts are off by default, so the worker's code belongs in the
  image.

## Step 1: prototype

Answers whether this is worth building. Throwaway code outside this repository.

1. Install OpenShell and its local gateway, with telemetry off
   (`OPENSHELL_TELEMETRY_ENABLED=false` on the gateway). On macOS only Docker
   Desktop is listed as supported, so OrbStack may need work.
2. Build an image with a small stdio worker. It needs bash and a non-root user.
3. Create a sandbox, run the worker through `ExecSandboxInteractive` and speak the
   stdio protocol with it.

Questions to answer:

| Question | Continue if |
| --- | --- |
| Do frames pass unchanged in both directions, with stderr kept apart? | Yes. |
| How long from creating a sandbox to `Ready`, with the image already there? | Pool: well under `startup_timeout`. Per-task: short compared with the tasks. |
| Do several 2 MB task payloads at once stay under the 4 MiB input limit? | Yes, or there is a way to pace them. |
| Is the worker gone after the call is cancelled, and after the proxy is killed? | Yes, at least once the sandbox is deleted. |
| Can the SDK log in to the local gateway with a client certificate? | Yes, or a token works. |

## Step 2: launcher

In `src/launcher/openshell.rs`, for pool mode first.

1. **Launch:** create a sandbox, wait until it is ready, start the worker with
   `tty = false` and `no_login_shell = true`, and adapt the gRPC streams to the
   `input` and `output` of `Launched`. Copy stderr to the proxy's stderr. Split input
   into chunks well below the gRPC message limit.
2. **Cancelled launch:** `launch` may be dropped at any point and must leave nothing
   behind. Delete the sandbox in that case, also when the create call itself was
   cut off.
3. **Wait, kill, drop:** `wait` returns when the exec ends, and deletes the sandbox.
   `kill` deletes the sandbox and waits until it is gone. Dropping cannot wait, so it
   hands the deletion to a task that finishes before the proxy exits.
4. **Leftovers:** sandboxes outlive a proxy that crashes. Label each with an id of
   the proxy instance, and delete those of dead instances at startup. Two proxies on
   one gateway must not delete each other's.
5. **Startup check:** ask the gateway for its health, then run one sandbox with
   `/usr/bin/true`, as the other sandboxes do.

Changes to existing code:

- `RunningWorker::wait` returns `std::process::ExitStatus`, which only a local process
  has. Replace it with a type of the proxy's own.
- `launcher::create` stays the only place that picks a launcher.

## Step 3: config

The settings of `[sandbox]` now differ by type, so `SandboxConfig` becomes an enum
tagged by `type`. `read`, `write` and `network` stay with the two existing sandboxes
and are errors for this one. A sketch:

```toml
[sandbox]
type = "openshell"
gateway = "https://localhost:17670"
image = "registry.example.com/worker:1.0"
policy = "worker-policy.yaml"
cpu = "1"
memory = "1Gi"
```

- **Credentials for the gateway:** files or an environment variable of the proxy,
  never values in the config file. Such a variable must be refused in `pass_env`, as
  `TEMPORAL_*` is.
- **`pass_env`:** its default names `PATH` and `HOME`, which are wrong inside a
  container. For this type the default is empty.
- **`command`:** paths are inside the image. The checks for local paths do not apply.
- **Policy:** without one, the image can bring its own. Always send a policy, so
  that the image cannot decide what it may do.

## Step 4: tests and docs

1. Unit tests for the stream adapters and the cleanup, against a fake gateway.
2. End to end in pool mode, as for the other launchers: activities, Nexus, crash,
   hang, shutdown during a task.
3. The break-out probe: files, network, the proxy's environment, signals, processes
   that outlive the worker, memory limit.
4. New cases: proxy killed outright, gateway restarted, gateway unreachable, image
   missing, large payloads.
5. `docs/SPEC.md` sections 2.5 and 8, `README.md`, `examples/proxy.toml`.

## Step 5: per-task mode

Only if the prototype shows a short startup, because that time counts against the
task's timeout. Running several tasks as separate commands in one long-lived sandbox
would be faster, but the tasks would share its files and processes, which defeats the
point of the mode.

## Risks

- **Input limit:** the supervisor ends the command with exit code 74 when more than
  4 MiB of input waits to be read. Large payloads for several tasks can add up to
  that.
- **Command line tool:** `openshell sandbox exec` is no shortcut. It accepts at most
  4 MiB of piped input in total, which a long-lived worker exceeds.
- **Startup time:** no published figures found. Issue 5873 reports minutes in another
  setup.
- **Stability:** weekly releases, and an SDK that has to match the gateway's version.
- **Trust:** the proxy's gateway credentials let it manage sandboxes, so they are as
  sensitive as the Temporal API key.

## Open decisions

- Local gateway or a shared one, and with which compute driver?
- Who builds and publishes worker images?
- Is network access per destination needed, or is no network enough?

## References

- [OpenShell repository](https://github.com/ai-openshell/openshell)
- [API definition](https://github.com/ai-openshell/openshell/blob/v0.1.13/proto/openshell.proto)
- [Manage Sandboxes](https://docs.nvidia.com/openshell/v0.1.13/how-it-works/sandboxes/overview)
- [Rust SDK](https://github.com/ai-openshell/openshell/blob/v0.1.13/docs/sdk/rust.mdx)
- [Issue 2228, exec ignored `tty=false`](https://github.com/ai-openshell/openshell/issues/2228)
- [Issue 5873, sandbox startup time](https://github.com/ai-openshell/openshell/issues/5873)
