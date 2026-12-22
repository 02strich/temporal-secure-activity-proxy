# temporal-secure-activity-proxy

Runs an untrusted Temporal activity and Nexus worker in child processes, or in a
sandbox on Modal, with no server connection of their own. The proxy polls Temporal for tasks and dispatches
them to the worker over the worker's stdin and stdout, using the sdk-rust stdio
protocol (`arch_docs/stdio_worker.md` in sdk-rust). It keeps the worker to the
tasks it was given, kills it when a task runs past its timeout, and restarts it.

[docs/SPEC.md](docs/SPEC.md) describes the behavior in full.

**The sandbox is off by default.** Turn it on for code you do not trust, see
[Sandbox](#sandbox) below. Section 8 of the spec lists what it does not cover.

## Build

Needs `protoc`. The sdk-rust crates come from the `stdioworker` branch of
`https://github.com/02strich/temporalio-sdk-rust.git`, which has the stdio
protocol.

```sh
cargo build --release
```

## Run

```sh
temporal-secure-activity-proxy --config proxy.toml
```

The config file says what to serve and which worker to run:

```toml
task_queue = "untrusted"
command = ["python", "-u", "worker.py"]
```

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

A `[sandbox]` section at the end of the config file confines the worker. It can
then read only the operating system's programs and libraries, write only to a
private directory that is deleted afterwards, and not use the network. List what
else it needs. For a worker that runs on Homebrew's Python:

```toml
task_queue = "untrusted"
command = ["/opt/homebrew/bin/python3.11", "-u", "/srv/worker/worker.py"]

[sandbox]
type = "sandbox-exec"
read = ["/srv/worker", "/opt/homebrew/bin", "/opt/homebrew/opt", "/opt/homebrew/Cellar"]
write = []
network = false
```

`type` is required, the proxy does not choose for you:

- `"sandbox-exec"` for macOS, which has it already.
- `"bubblewrap"` for Linux. Needs `bwrap` and permission to create user namespaces.

With `sandbox-exec`, keep the API key and other
credentials in `temporal.toml`: the proxy does not start while they
are in its environment, because the worker could read them there.

### On Modal

`type = "modal"` runs the workers on [Modal](https://modal.com) instead of on the
proxy's machine, each task in a process of its own:

```toml
task_queue = "untrusted"
command = ["python", "-u", "/srv/worker.py"]
lifecycle = "per-task"

[sandbox]
type = "modal"
image = "docker.io/acme/worker:1" # or "im-..." for one built on Modal
region = "us-east"
```

Set `MODAL_TOKEN_ID` and `MODAL_TOKEN_SECRET` for the proxy. The image needs the
worker, `sh` and `setsid`. No environment variables are passed unless `pass_env`
names them.

The proxy starts one sandbox and uses it for all tasks. When there has been no task
for `idle_timeout`, Modal ends it, and the next task starts a new one.
[Section 2.5](docs/SPEC.md#25-workers-on-modal) of the spec has all settings.

**Tasks on Modal are not kept apart yet.** They share the sandbox's files and
processes, so do not use this for tasks that must not see each other.

`cargo test -- --ignored` runs the tests that need a Modal account.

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
