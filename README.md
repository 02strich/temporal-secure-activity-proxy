# temporal-secure-activity-proxy

Runs an untrusted Temporal activity and Nexus worker in child processes, or in a
sandbox on Modal or OpenShell, with no server connection of their own. The proxy
polls Temporal for tasks and dispatches them to the worker over the worker's stdin
and stdout, using the sdk-rust stdio protocol (`arch_docs/stdio_worker.md` in sdk-rust). It keeps the worker to the
tasks it was given, kills it when a task runs past its timeout, and restarts it.

[docs/SPEC.md](docs/SPEC.md) describes the behavior in full.

**Pick a sandbox for code you do not trust.** The config file has to name one, or say
`"none"`, see [Sandbox](#sandbox) below. Section 8 of the spec lists what it does not cover.

## Build

Needs `protoc`. The sdk-rust crates come from the `stdioworker` branch of
`https://github.com/02strich/temporalio-sdk-rust.git`, which has the stdio
protocol. OpenShell's SDK also comes from its Git repository.

```sh
cargo build --release
```

## Run

```sh
temporal-secure-activity-proxy --config proxy.toml
```

The config file says what to serve, which worker to run and what confines it:

```toml
task_queue = "untrusted"
command = ["python", "-u", "worker.py"]

[sandbox]
type = "none" # only for code you trust
```

The other settings below go above `[sandbox]`, unless they are about the sandbox.

The worker does not see the proxy's environment, only `PATH`, `HOME`, `TMPDIR`,
`LANG`, `LC_ALL` and `TZ`. To pass other variables, name all it needs:

```toml
pass_env = ["PATH", "HOME", "MODEL_DIR"]
```

The server connection comes from the Temporal SDK environment configuration:
`TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `TEMPORAL_API_KEY` and the other
`TEMPORAL_*` variables, or a `temporal.toml` profile.

By default one long-lived worker process serves all tasks. `lifecycle` changes
that:

```toml
# Several long-lived processes. One that exits is restarted.
lifecycle = "pool"
pool_size = 4
```

```toml
# A new process for each task.
lifecycle = "per-task"
max_concurrent_tasks = 10
```

```toml
# A process for each workflow ID, shared by its activities and the Nexus operations it calls.
lifecycle = "per-session"
session_idle_timeout = "5m" # optional
max_sessions = 10 # optional, for local sandboxes or none
```

`per-session` lets tasks of a workflow use what earlier ones left in memory or on disk,
and keeps workflows apart. The proxy cannot tell when a workflow is done. With
`session_idle_timeout`, a session ends when it had no task for that long. A session
also ends, and its files are lost, when a task runs past its timeout.

`max_sessions` protects the proxy's machine: when more workflows need a process, the
session that was idle for the longest ends. So set it to at least the number of
workflows active at the same time. It is only expected to work correctly with local
sandboxes or without one, because each proxy counts only its own sessions. With neither
of the two settings, sessions stay until the proxy exits, or on Modal until the
sandbox's `lifetime` ends.

Several proxies can serve the same task queue. On Modal and OpenShell their workers for
one workflow ID share a sandbox, and so its files. With the other sandbox types, and
without one, each proxy has its own, so let only one proxy serve the task queue there.
Section 2.4 of the [spec](docs/SPEC.md#24-lifecycle--per-session) has the details.

`per-task` keeps tasks apart, but each one pays for starting the worker, and that
time counts against the task's timeout.

Worker versioning is off by default. Naming a deployment version turns it on:

```toml
deployment_name = "untrusted-worker"
deployment_version = "v1"
```

The proxy then gets tasks only once its version is current (or ramping). With
the proxy running:

```sh
temporal worker deployment set-current-version \
  --deployment-name untrusted-worker --build-id v1
```

Logs go to stderr; `RUST_LOG` sets the level.

## Sandbox

The `[sandbox]` section at the end of the config file says what confines the worker. It
and its `type` are required, the proxy does not choose for you:

| `type`           | Workers run                                 | Needs                                            |
| ---------------- | ------------------------------------------- | ------------------------------------------------ |
| `"sandbox-exec"` | on this machine, macOS                      | nothing, macOS has it                            |
| `"bubblewrap"`   | on this machine, Linux                      | `bwrap` and permission to create user namespaces |
| `"modal"`        | in the cloud, on [Modal](https://modal.com) | a Modal account and an image with the worker     |
| `"openshell"`    | where the [OpenShell](https://github.com/ai-openshell/openshell) gateway runs them | a running gateway and an image with the worker |
| `"none"`         | on this machine, with nothing to confine them | nothing. Only for code you trust |

Sections 2.5 to 2.10 of the [spec](docs/SPEC.md#25-sandbox) have all settings.

### `sandbox-exec`

The worker can read only the operating system's programs and libraries, write only
to a private directory that is deleted afterwards, and not use the network. List
what else it needs. For a worker that runs on Homebrew's Python:

```toml
task_queue = "untrusted"
command = ["/opt/homebrew/bin/python3.11", "-u", "/srv/worker/worker.py"]

[sandbox]
type = "sandbox-exec"
read = ["/srv/worker", "/opt/homebrew/bin", "/opt/homebrew/opt", "/opt/homebrew/Cellar"]
write = []
network = false
```

Keep the API key and other credentials in `temporal.toml`: the proxy does not start
while they are in its environment, because the worker could read them there.

### `bubblewrap`

The worker can read only the operating system's programs and libraries, write only
to a private directory that is deleted afterwards, and not use the network. List
what else it needs. For a worker with a Python environment of its own:

```toml
task_queue = "untrusted"
command = ["/srv/worker/.venv/bin/python", "-u", "/srv/worker/worker.py"]

[sandbox]
type = "bubblewrap"
read = ["/srv/worker"]
write = []
network = false
```

### `modal`

The worker can use only what is in its image, and not the network. Each worker gets a
sandbox of its own on Modal. So with `lifecycle = "per-task"` each task gets one, and
with `"per-session"` each workflow ID:

```toml
task_queue = "untrusted"
command = ["python", "-u", "/srv/worker.py"]
lifecycle = "per-task"

[sandbox]
type = "modal"
app = "my-workers" # created if it does not exist
image = "docker.io/acme/worker:1" # or "im-..." for one built on Modal
network = false
```

Set `MODAL_TOKEN_ID` and `MODAL_TOKEN_SECRET` for the proxy. The image needs the
worker, `sh` and `setsid`. No environment variables are passed unless `pass_env`
names them.

A sandbox and its worker take 2 to 3 seconds to start. With `"per-task"`, every task waits for that,
and it counts against the task's timeouts. With `"pool"`, tasks don't wait, but the
sandboxes run and cost money as long as the proxy does. With `"per-session"`, only the
first task of a workflow ID waits. The sandbox costs money until its `lifetime` ends, 1h
by default, or until `session_idle_timeout` after the last task if you set that.

`cargo test modal -- --ignored` runs the tests that need a Modal account.

### `openshell`

The worker can use only what is in its image, write only to its working directory and
`/tmp`, and connect only to the destinations you list. Each worker gets a sandbox of
its own from an OpenShell gateway. So with `lifecycle = "per-task"` each task gets one,
and with `"per-session"` each workflow ID:

```toml
task_queue = "untrusted"
command = ["python", "-u", "/srv/worker.py"]
lifecycle = "per-task"

[sandbox]
type = "openshell"
gateway = "https://localhost:17670"
tls_dir = "/home/me/.config/openshell/gateways/openshell/mtls"
image = "docker.io/acme/worker:1"
network = [] # or e.g. ["api.example.com:443"]
```

`tls_dir` has the certificates for the gateway, in the files the `openshell` command
keeps for each gateway. For a gateway that wants a token, set `OPENSHELL_TOKEN` for
the proxy. The image needs the worker, `sh`, `sleep` and a user other than root, and for
`"per-session"` also `setsid`. No environment variables are passed unless `pass_env`
names them.

A sandbox and its worker take 2 to 3 seconds to start with Docker. With `"per-task"`,
every task waits for that, and it counts against the task's timeouts. With `"pool"`,
tasks don't wait, and with `"per-session"` only the first task of a workflow ID does.

`cargo test openshell -- --ignored` runs the tests that need a gateway, named in
`TEST_OPENSHELL_GATEWAY`. `TEST_OPENSHELL_TLS_DIR` is its `tls_dir`, if it needs one.

## Python worker

With sdk-python built against the same sdk-rust (`StdioWorker` in
`temporalio.worker`):

```python
worker = StdioWorker(activities=[my_activity], nexus_service_handlers=[MyHandler()])
await worker.run()
```

The namespace and task queue come from the host. There is no client:
`activity.client()` and `nexus.client()` raise.

`examples/python` has the worker and the workflow starter used for the end-to-end
check against `temporal server start-dev`: greeting and heartbeating
activities, a Nexus echo operation, an activity that hangs past its timeout,
and one that asks for a client. Create the Nexus endpoint first:

```sh
temporal operator nexus endpoint create --name untrusted-endpoint \
  --target-namespace default --target-task-queue untrusted
temporal-secure-activity-proxy --config examples/proxy.toml &
python examples/python/starter.py run1 greet slow nexus hang slowlong needs_client
```
