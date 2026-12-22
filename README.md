# temporal-secure-activity-proxy

Runs an untrusted Temporal activity and Nexus worker as a child process with no
server access of its own. The worker talks to this host over its stdin and
stdout using the sdk-rust stdio protocol (`arch_docs/stdio_worker.md` in
sdk-rust). The host:

- connects to Temporal and sends the worker a `Hello` with the namespace, task
  queue, identity and namespace description (with `worker_poll_complete_on_shutdown`
  cleared);
- polls the server for the worker, one poll per poll call the worker has open,
  so the worker's free slots drive polling;
- forwards heartbeats and responses only for task tokens it handed to that
  worker process, with the host's namespace and identity;
- kills the worker when a task runs past its start-to-close, schedule-to-close
  or heartbeat timeout (or a Nexus task past its request timeout) plus
  `--timeout-grace`, reports the worker's other tasks as retryable failures
  (`SecureActivityWorkerLost`), and starts a new worker;
- restarts a worker that exits, with backoff;
- on SIGINT or SIGTERM sends `Shutdown`, keeps serving the worker until it has
  reported its tasks and exited, and kills it after `--shutdown-grace`. A second
  signal exits at once.

Sandboxing the child (no network, limited filesystem) is not done yet; wrap the
worker command in bubblewrap or sandbox-exec for that.

## Build

Needs `protoc`. The sdk-rust crates come from the `stdioworker` branch of
`https://github.com/02strich/temporalio-sdk-rust.git`, which has the stdio
protocol.

```sh
cargo build --release
```

## Run

```sh
temporal-secure-activity-proxy --task-queue untrusted -- python worker.py
```

`--help` lists the connection options (`--address`, `--namespace`, `--api-key`,
TLS) and the timing options. Logs go to stderr; `RUST_LOG` sets the level.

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
temporal-secure-activity-proxy --task-queue untrusted --timeout-grace 2s -- python -u examples/python/worker.py &
python examples/python/starter.py run1 greet slow nexus hang slowlong needs_client
```
