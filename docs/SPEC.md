# Proxy behavior

`temporal-secure-activity-proxy` runs an untrusted Temporal worker in child
processes, on its own machine or on Modal, and is the only party that talks to the Temporal server. The worker
serves activity and Nexus tasks. Each process is connected to the proxy through
its stdin and stdout and speaks the sdk-rust stdio protocol, version 1
(`arch_docs/stdio_worker.md` in sdk-rust).

In this document, a _server poll_ is a long poll the proxy has open at the
Temporal server. A _worker poll_ is a poll call the worker has open at the
proxy.

## 1. Configuration

### 1.1 Server connection

1. The connection and the namespace come only from the Temporal SDK environment
   configuration: the `temporal.toml` profile, with `TEMPORAL_*` variables on
   top. `TEMPORAL_CONFIG_FILE` and `TEMPORAL_PROFILE` select the file and the
   profile. Without either, the proxy uses `localhost:7233` and `default`.
2. At startup the proxy connects and describes the namespace. If either fails,
   it exits with an error and does not start the worker.

### 1.2 Proxy config file

The proxy reads the TOML file named by `--config`. It exits with an error if the
file is missing, incomplete or has an unknown setting. Durations are strings
such as `"500ms"`, `"5s"` or `"2m"`.

| Setting                 | Default                       | Meaning                                                                                                                  |
| ----------------------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| `task_queue`            | required                      | Task queue to serve.                                                                                                     |
| `command`               | required                      | Worker program and arguments, as a list. Not run through a shell. Relative paths start at the proxy's working directory. |
| `pass_env`              | see 2.1                       | Names of the environment variables the worker gets, as a list. Replaces the default list.                                |
| `[sandbox]`             | none                          | Section that confines the worker (2.4). Without it the worker is a plain child process.                                  |
| `lifecycle`             | `"pool"`                      | `"pool"`: long-lived worker processes (2.2). `"per-task"`: one process for each task (2.3).                              |
| `pool_size`             | `1`                           | Number of worker processes. Only with `lifecycle = "pool"`.                                                              |
| `max_concurrent_tasks`  | `10`                          | Most tasks at once, for each of activities and Nexus. Only with `lifecycle = "per-task"`.                                |
| `deployment_name`       | none                          | Worker deployment name. Turns worker versioning on (1.3).                                                                |
| `deployment_version`    | none                          | Build ID of the worker deployment version. Goes together with `deployment_name`.                                         |
| `activities`            | `true`                        | Serve activity tasks.                                                                                                    |
| `nexus`                 | `true`                        | Serve Nexus tasks.                                                                                                       |
| `max_concurrent_polls`  | `5`                           | Most server polls open at once, for each of activities and Nexus.                                                        |
| `timeout_grace`         | `"5s"`                        | Time a task may run past its timeout before its worker is killed.                                                        |
| `startup_timeout`       | `"30s"`                       | Time a new worker has to start and complete the handshake.                                                               |
| `shutdown_grace`        | `"30s"`                       | Time a worker has to exit, from the shutdown signal (7) or from the end of its only task (2.3).                          |

### 1.3 Worker versioning

1. Without `deployment_name` and `deployment_version`, the proxy polls as an
   _unversioned_ worker and gets the tasks the server routes to those.
2. With both, it polls as a _versioned_ worker of that deployment version. The
   server sends it tasks only as the deployment's routing allows, so a new
   version gets no regular traffic until it is made current or ramping.
3. Setting only one of them is an error.
4. The version a worker reports about itself is ignored.

### 1.4 Identity

The proxy's identity on every request to the server is
`<pid>@secure-activity-proxy`.

## 2. Worker processes

### 2.1 Every worker process

1. Each worker runs in a process group of its own. Its stderr goes to the proxy's
   stderr.
   When the worker exits or is killed, everything left in that group is killed.
2. The worker's environment holds only the variables named in `pass_env`, with the
   values the proxy was started with. A variable the proxy does not have is left
   out. The default is `PATH`, `HOME`, `TMPDIR`, `LANG`, `LC_ALL` and `TZ`.
   With the `"modal"` sandbox (2.7) the default is none.
   Patterns are not supported. Naming a `TEMPORAL_*` variable is an error, because
   these give access to the server.
3. The proxy sends `Hello` with the namespace, task queue, identity and
   namespace description. `worker_poll_complete_on_shutdown` is cleared in the
   description, because a draining worker drops its open polls.
4. The worker must be started and answer `Ready` with protocol version 1 within
   `startup_timeout`, or it is killed.
5. A worker that breaks the protocol is killed.

### 2.2 `lifecycle = "pool"`

1. The proxy starts `pool_size` worker processes at startup and keeps that many
   running. Each serves many tasks, several at once.
2. When a worker exits or is killed, for whatever reason, the proxy starts
   another in its place. The wait starts at 500ms, doubles each time up to
   30s, and starts over after a worker that ran for more than 60s. Each place in
   the pool has its own wait.

### 2.3 `lifecycle = "per-task"`

1. The proxy starts a worker process when it has received a task, and only then.
   No worker runs while there is no task.
2. The process gets that one task, as the answer to its first poll of the task's
   kind. Its other polls stay open until it exits.
3. Once the worker has reported the task and the server has answered, the proxy
   sends `Shutdown`. A worker still running `shutdown_grace` later is killed.
4. At most `max_concurrent_tasks` processes run at once for activities, and as
   many for Nexus. A process counts until it is gone, not just until its task is
   done.
5. A process that ends without reporting its task, or cannot be started, is not
   restarted. The task is reported as in section 6, and a retry by the server
   gets a new process.

### 2.4 Sandbox

A `[sandbox]` section in the config file confines every worker, in both
lifecycles. Its `type` names one of these, and the other settings depend on it:

| `type`           | Workers run                   | Section |
| ---------------- | ----------------------------- | ------- |
| `"sandbox-exec"` | on the proxy's machine, macOS | 2.5     |
| `"bubblewrap"`   | on the proxy's machine, Linux | 2.6     |
| `"modal"`        | in the cloud, on Modal        | 2.7     |

1. The proxy uses the type the config file names and without the section it runs
   workers unconfined, on every system.
2. The proxy tries the sandbox once at startup. If it does not work the proxy exits
   with an error. It never falls back to another sandbox or to none.

### 2.5 `type = "sandbox-exec"`

Uses `sandbox-exec`, which is part of macOS.

| Setting   | Default  | Meaning                                                          |
| --------- | -------- | ---------------------------------------------------------------- |
| `type`    | required | `"sandbox-exec"`.                                                |
| `read`    | `[]`     | Files and directories the worker can read and run programs from. |
| `write`   | `[]`     | Files and directories the worker can also change.                |
| `network` | `false`  | Whether the worker can use the network, local services included. |

1. Besides the listed paths a worker can read only the programs and libraries of
   the operating system. Everything else has to be listed, such as the worker's own
   code and a Python that is not part of the system.
2. Each worker gets an empty private directory. It is the worker's working
   directory, and `HOME` and `TMPDIR` point to it. It is deleted when the worker
   is gone.
3. Paths must be absolute and must exist. `/` is refused. The program in
   `command` must be an absolute path or a name to find in `PATH`, and paths among
   its arguments must be absolute.
4. A worker cannot signal or debug the proxy or other processes. With `network`
   on, it still cannot reach Unix sockets by their path.
5. On macOS every process can read the environment that the user's other processes
   were started with, sandboxed or not. The proxy therefore refuses to start with
   this sandbox while its own environment has `TEMPORAL_API_KEY`,
   `TEMPORAL_TLS_CLIENT_KEY_DATA` or a `TEMPORAL_GRPC_META_*` variable. These
   belong in `temporal.toml`, which the worker cannot read unless it is listed.

### 2.6 `type = "bubblewrap"`

Uses the `bwrap` program on Linux, which has to be installed and needs permission
to create user namespaces.

| Setting   | Default  | Meaning                                                          |
| --------- | -------- | ---------------------------------------------------------------- |
| `type`    | required | `"bubblewrap"`.                                                  |
| `read`    | `[]`     | Files and directories the worker can read and run programs from. |
| `write`   | `[]`     | Files and directories the worker can also change.                |
| `network` | `false`  | Whether the worker can use the network, local services included. |

1. Besides the listed paths a worker can read only the programs and libraries of
   the operating system. Everything else has to be listed, such as the worker's own
   code and a Python that is not part of the system.
2. Each worker gets an empty private directory. It is the worker's working
   directory, and `HOME` and `TMPDIR` point to it. It is deleted when the worker
   is gone.
3. Paths must be absolute and must exist. `/` is refused. The program in
   `command` must be an absolute path or a name to find in `PATH`, and paths among
   its arguments must be absolute.
4. A worker cannot signal or debug the proxy or other processes. With `network`
   on, it still cannot reach Unix sockets by their path.
5. The worker sees only its own processes, and is killed when the proxy dies for
   whatever reason.

### 2.7 `type = "modal"`

Uses a virtual machine on [Modal](https://modal.com), which Modal calls a sandbox.
All workers of a proxy share it.

| Setting        | Default  | Meaning                                                                                          |
| -------------- | -------- | ------------------------------------------------------------------------------------------------ |
| `type`         | required | `"modal"`.                                                                                       |
| `image`        | required | A public image such as `"docker.io/acme/worker:1"`, or the ID of an image on Modal (`"im-..."`). |
| `app`          | required | Modal app the sandboxes belong to. Created if it does not exist.                                 |
| `region`       | none     | Modal region, such as `"us-east"`. Without it Modal picks one.                                   |
| `cpu`          | `1.0`    | Physical cores, for all workers in the sandbox together.                                         |
| `memory_mib`   | `1024`   | Memory, for all workers in the sandbox together.                                                 |
| `idle_timeout` | `"60s"`  | Time without a worker after which Modal ends the sandbox. At least `"10s"`.                      |
| `lifetime`     | `"1h"`   | Time after which Modal ends the sandbox in any case. At most `"24h"`.                            |
| `network`      | `false`  | Whether the workers can use the network.                                                         |

1. The Modal token comes from `MODAL_TOKEN_ID` and `MODAL_TOKEN_SECRET` or from
   `~/.modal.toml`. Naming a `MODAL_*` variable in `pass_env` is an error.
2. The image holds the worker program and everything it needs, plus `sh` and
   `setsid`. `command` is run in the image. Nothing is copied from the proxy's
   machine.
3. The proxy keeps one sandbox and starts every worker in it as a process of its
   own. All tasks share the sandbox, because starting one takes 2 to 3 seconds and a
   process in a running one well under a second. The price is that tasks are not kept
   apart, see section 8.
4. Modal ends the sandbox when it had no worker for `idle_timeout`. With
   `lifecycle = "per-task"` that happens when there are no tasks, and the next task
   gets a new sandbox. With `"pool"` there is always a worker, so the sandbox runs,
   and costs money, as long as the proxy does.
5. `"per-task"`: a task gets a new sandbox if the current one could reach its
   `lifetime` before the task's deadline (5) and `shutdown_grace` have passed. The
   earlier one goes on until its workers are done. A task that may take longer than
   a whole `lifetime` always gets a new one, and is lost if it is still running at
   the end of that.
6. `"pool"`: the proxy moves the workers to a new sandbox before the current one
   reaches its `lifetime`. It starts the new workers first, `startup_timeout`,
   `shutdown_grace` and 10s ahead. Once a new worker is ready, the one it replaces
   gets no more tasks and has `shutdown_grace` to finish those it has. Then it is
   killed, and unfinished tasks are lost (6). `lifetime` must be at least 120s longer
   than `startup_timeout` and `shutdown_grace` together.
7. If the current sandbox is gone or does not respond, the worker is started in a
   new one, within the same `startup_timeout`. Workers that were in a lost sandbox
   are lost (6).
8. When the proxy has to kill a worker (2.1, 2.3, 5, 7), it runs `kill` in the
   sandbox for that worker's process group. The other workers go on. If the worker
   is not gone within 10s, the proxy has Modal end the sandbox, and with it every
   worker in it.
9. Modal itself also ends each worker at a time limit, which matters when the proxy
   has crashed and cannot kill it. For `"per-task"` that is shortly after the task's
   deadline and `shutdown_grace` have passed, and the sandbox is idle after that.
   For `"pool"` it is the end of the sandbox's `lifetime`, so after a crash the
   sandbox can run on for that long.
10. The proxy starts a sandbox and runs a command in it at startup. If that does not
    work, it exits with an error. The first start with an image takes longer, because
    Modal fetches the image.
11. Each proxy has a sandbox of its own. A proxy that exits leaves it to its idle
    timeout.
12. The proxy connects to `api.modal.com` and `*.w.modal.host` directly. It does not
    use an HTTP proxy.

## 3. Polling and dispatch

The proxy polls the server itself and hands each task to someone who waits for
one: in `pool` mode a worker poll, in `per-task` mode a free place for another
process. Activities and Nexus are handled separately and by the same rules.

1. A task goes to whoever has waited longest. In `pool` mode that is the oldest
   open worker poll across all processes. Which server poll returned the task
   does not matter.
2. The proxy opens a server poll only while more are waiting than there are open
   server polls, up to `max_concurrent_polls`. It opens none while nobody waits,
   so tasks stay on the task queue for other workers.
3. Everything in a server poll comes from the proxy's configuration. Whatever a
   worker put into its poll is ignored.
4. A worker poll is never answered with an empty response or with a server error.
   It waits until there is a task for it. Polls for a kind that is turned off
   wait until the worker exits.
5. Server polls belong to the proxy, not to a worker process, and stay open when
   a worker goes away. If such a poll returns a task while nobody waits, the task
   is reported to the server as in section 6. The proxy never keeps a task for
   later.
6. A task that was matched to a worker poll but not sent before the worker was
   gone is reported in the same way.
7. After a failed server poll, the proxy waits 100ms before the next, doubling up
   to 10s while polls keep failing. Workers do not see the failure.

## 4. Task ownership

1. The proxy records the token of every task it hands to a worker process.
2. It accepts a heartbeat or a response only for a token held by that process and
   of the matching kind. A response releases the token. Anything else is answered
   with `NOT_FOUND` and not sent to the server.
3. From a worker's heartbeat or response the proxy takes only the token and the
   outcome: result, failure, cause or details. It fills in the namespace,
   identity, deployment version (if configured) and routing fields itself.
4. The server's answer to a heartbeat, including cancel, pause and reset
   requests, and to a response goes back to the worker.
5. A call the proxy does not know is answered with `UNIMPLEMENTED`.

## 5. Timeouts

1. An activity's deadline is the smaller of its start-to-close timeout and what
   is left of its schedule-to-close timeout, plus `timeout_grace`.
2. An activity with a heartbeat timeout also has to heartbeat within that timeout
   plus `timeout_grace`.
3. A Nexus task's deadline is its `Request-Timeout`, or 60s if it has none,
   plus `timeout_grace`.
4. Deadlines count from when the proxy received the task from the server. In
   `per-task` mode this includes the time to start the process.
5. When a task passes its deadline, the proxy kills the worker process. It does
   not report that task, because the server has already timed it out.

## 6. Lost workers

When a worker process exits or is killed, every task it held, except one
that ran out of time (5.5), is reported to the server as a retryable failure:

- activities fail with an application failure of type `SecureActivityWorkerLost`;
- Nexus tasks fail with a retryable `INTERNAL` handler error.

Such a failure counts as an attempt of the task's retry policy.

## 7. Shutdown

On the first SIGINT or SIGTERM:

1. The proxy opens no more server polls and does not restart pool workers.
2. If the namespace supports it, the proxy asks the server to complete the open
   polls and waits up to 5s for them. Tasks they return are dispatched as usual.
   Otherwise, and after the 5s, it cancels them. A task the server hands out at
   the moment of a cancelled poll is retried only after its timeout.
3. Then it sends `Shutdown` to the pool workers and keeps serving their
   heartbeats and responses until they exit. A `per-task` worker finishes its
   task and exits as usual.
4. Workers still running `shutdown_grace` after the signal are killed.
5. Tasks a worker still held are reported as in section 6.
6. The proxy exits with status 0.

A second signal makes the proxy exit at once with status 130.

## 8. Not covered yet

- **TODO: tasks on Modal are not kept apart.** They share one sandbox (2.7) and run
  as the same user. A task can read and change files that another left or is using,
  stop its process, read its memory, and use up the CPU, memory and disk space they
  share. Something it leaves running outside its process group stays until the
  sandbox ends. Do not use `"modal"` for tasks that must not see each other.
  Options are a sandbox for each task, which costs a start each time, or a user and
  a private directory for each task inside the shared one.
- **No sandbox by default:** without a `[sandbox]` section the worker can use the
  network and read any file the proxy's user can, including `temporal.toml` and
  TLS keys, and it can look up the proxy's environment.
- **Resources:** except on Modal, there is no limit on CPU, memory, disk space, or how many worker
  polls and so tasks a pool worker can hold.
- **Network:** it is all or nothing. A worker with network access can also connect
  to services on the same machine and to the Temporal server. On Linux that
  includes abstract Unix sockets, which have a name but no path.
- **macOS:** the sandbox is for development. Apple has deprecated `sandbox-exec`.
  A worker can read the environment of the user's other programs (2.5). A process
  that leaves the worker's process group outlives it, though it stays in the
  sandbox.
- **Linux kernel:** system calls are not filtered, so a kernel bug can be a way
  out of the sandbox.
- **Orphans:** if the proxy crashes, gets SIGKILL or a second signal, it does not
  kill its workers, except in the Linux sandbox. Their stdin closes, which makes a
  well-behaved worker exit. On Modal it stays open, and they run until their time
  limit (2.7).
- **Modal client:** Modal has no official client for Rust. The proxy uses
  `terse-modal`, a port of Modal's Go client that also presents itself to Modal as
  that client.
