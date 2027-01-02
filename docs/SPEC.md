# Proxy behavior

`temporal-secure-activity-proxy` runs an untrusted Temporal worker in child
processes, on its own machine or in a sandbox on another, and is the only party that
talks to the Temporal server. The worker serves activity and Nexus tasks. Each
process is connected to the proxy through its stdin and stdout and speaks the
sdk-rust stdio protocol, version 1 (`arch_docs/stdio_worker.md` in sdk-rust).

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
| `[sandbox]`             | required                      | Section that says what confines the worker (2.5).                                                                        |
| `lifecycle`             | `"pool"`                      | `"pool"`: long-lived worker processes (2.2). `"per-task"`: one for each task (2.3). `"per-session"`: one for each workflow ID (2.4). |
| `pool_size`             | `1`                           | Number of worker processes. Only with `lifecycle = "pool"`.                                                              |
| `max_concurrent_tasks`  | `10`                          | Most tasks at once, for each of activities and Nexus. Only with `lifecycle = "per-task"`.                                |
| `max_sessions`          | none                          | Most worker processes at once, for each of activities and Nexus. No limit without it. Meant for local sandboxes or none (2.4). Only with `lifecycle = "per-session"`. |
| `session_idle_timeout`  | none                          | How long a worker waits for another task of its workflow ID. No limit without it. Only with `lifecycle = "per-session"`. |
| `deployment_name`       | none                          | Worker deployment name. Turns worker versioning on (1.3).                                                                |
| `deployment_version`    | none                          | Build ID of the worker deployment version. Goes together with `deployment_name`.                                         |
| `activities`            | `true`                        | Serve activity tasks.                                                                                                    |
| `nexus`                 | `true`                        | Serve Nexus tasks.                                                                                                       |
| `max_concurrent_polls`  | `5`                           | Most server polls open at once, for each of activities and Nexus.                                                        |
| `timeout_grace`         | `"5s"`                        | Time a task may run past its timeout before the proxy gives up on it (5).                                                |
| `startup_timeout`       | `"30s"`                       | Time a new worker has to start and complete the handshake.                                                               |
| `shutdown_grace`        | `"30s"`                       | Time a worker has to exit, from the shutdown signal (7) or from when it gets no more tasks (2.3, 2.4).                   |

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
   With the `"modal"` (2.8) and `"openshell"` (2.9) sandboxes the default is none.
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

### 2.4 `lifecycle = "per-session"`

Which setups keep a workflow's files together depends on the sandbox type:

| Sandbox                                | One proxy on the task queue | Several proxies on the task queue               |
| -------------------------------------- | --------------------------- | ----------------------------------------------- |
| `"modal"`, `"openshell"`               | yes                         | yes, they share the workflow's sandbox (10, 11) |
| `"sandbox-exec"`, `"bubblewrap"`, none | yes                         | **no**, each proxy has its own files            |

So with a local sandbox or none, let only one proxy serve the task queue. The proxy
cannot tell whether there are others.

1. All activities of a workflow ID go to the same worker process, and so do the Nexus
   operations the workflow calls. What they leave in its memory, its private directory
   and its sandbox is there for the next. With a sandbox (2.5), workflows with other
   IDs cannot see it, except for what is in the `write` paths they share. A new run
   with the same workflow ID gets the same worker, if that still runs.
2. The proxy starts the worker when it has received the first task of a workflow ID.
   That task's timeouts include the time to start.
3. Tasks of a workflow that run at the same time run in the same worker at the same
   time.
4. The proxy does not know when a workflow ends. With `session_idle_timeout`, a worker
   that has had no task for that long is sent `Shutdown`, and killed if it still runs
   `shutdown_grace` later. Without it, an idle worker stays until its place is needed
   (5), its sandbox reaches the end of its `lifetime` (2.8) or the proxy shuts down.
   Without `max_sessions` either, nothing else ends the workers of finished workflows,
   so set at least one of the two, except on `"modal"`.
   With several proxies, each one counts from the last task that it gave its own
   worker. A shared sandbox (11) stays as long as any proxy has a worker in it, so its
   files last until `session_idle_timeout` after the last task on any of them.
5. `max_sessions` is optional and protects the proxy's machine. Without it, every
   workflow ID gets a worker, however many there are. With it, at most that many
   workers run at once for activities and as many for Nexus tasks, so twice that
   if the proxy serves both. When that many run and a task of
   another workflow ID comes, the proxy kills the worker that was idle for the longest
   and logs a warning. While `max_sessions` workers are busy with one kind of task, it
   takes no more of that kind from the server, not even for the workflows they belong
   to. For sessions not to end early, `max_sessions` must be at least the number of
   workflows that are active at the same time.
6. When a worker exits or is killed, what it held in memory is lost, and its sandbox
   ends with it. The next task of that workflow ID gets a new worker in an empty
   sandbox. That goes for a retry after a timeout as well, if the worker was killed (5.6). The exception is a
   sandbox that several proxies share (11). Each has a worker of its own in it, so when
   one worker exits, those of the other proxies go on, and the sandbox and its files
   stay. The next worker joins them.
7. While a task is past its timeout, or less than 500ms before it, the worker gets no
   others. They wait until it has finished or the proxy has given up on it. If the
   worker is killed then (5.6), they go to the next. One that times out while it waits is dropped, because the server has already
   timed it out.
8. The workflow of a Nexus operation comes from the link to its caller in the task. A
   workflow in another namespace is another workflow, even with the same ID. The link
   is as trustworthy as the caller: one that calls the Nexus endpoint directly, not
   from a workflow, can name any workflow and so get into its session (8).
9. A task that names no workflow gets a worker of its own, as in 2.3. That is the case
   for an activity that no workflow started, for a Nexus operation without such a link
   and for the cancellation of a Nexus operation, which never has one. A cancellation
   comes as a task of its own, only for an operation that was started asynchronously.
   Its handler gets the operation token that the start returned, but not the session's
   memory or files. So the token has to be enough to cancel the operation, for example
   the ID of a job in another system. Work that runs in the session's worker or sandbox
   cannot be cancelled this way (8).
10. If several proxies serve the task queue, tasks of one workflow ID can go to each of
    them, and each starts a worker of its own for it. On `"modal"` and `"openshell"`
    these workers share one sandbox, see 11. With every other sandbox type, and without
    one, each proxy has its own session. What an activity left in a worker's memory is
    there only for tasks that go to the same proxy.
11. Proxies share the sandbox of a workflow ID if they have the same namespace, task
    queue, worker deployment version, `command`, names in `pass_env` and settings for
    what the sandbox is, and the same Modal app or OpenShell workspace. The first one
    creates it, and the last whose worker exits or is killed ends it. So a worker that
    is killed, for example after a timeout, takes the files with it only if no other
    proxy has one in the sandbox. The workers can see each other's files and processes.
12. **`max_sessions` is only expected to work correctly with local sandboxes
    (`"sandbox-exec"` and `"bubblewrap"`) or without a sandbox.** Each proxy counts only
    its own workers. With several proxies on `"modal"` or `"openshell"` it does not limit
    the number of sandboxes: three proxies can have three times as many, and a sandbox
    they share counts for each of them. A proxy that ends an idle session to make room
    does not end the sandbox while another proxy uses it. Use `session_idle_timeout`
    there instead.

### 2.5 Sandbox

The `[sandbox]` section in the config file says what confines every worker, in every
lifecycle. Its `type` names one of these, and the other settings depend on it:

| `type`           | Workers run                   | Section |
| ---------------- | ----------------------------- | ------- |
| `"sandbox-exec"` | on the proxy's machine, macOS | 2.6     |
| `"bubblewrap"`   | on the proxy's machine, Linux | 2.7     |
| `"modal"`        | in the cloud, on Modal        | 2.8     |
| `"openshell"`    | where an OpenShell gateway is | 2.9     |
| `"none"`         | on the proxy's machine        |         |

1. The proxy tries the sandbox once at startup. If it does not work the proxy exits
   with an error. It never falls back to another sandbox or to none.
2. With `"none"` the worker is a plain child process that nothing confines (8). It has
   no other settings, and the proxy logs a warning at startup.

What the sandbox types have in common is in 2.10.

### 2.6 `type = "sandbox-exec"`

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

### 2.7 `type = "bubblewrap"`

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

### 2.8 `type = "modal"`

Uses a virtual machine on [Modal](https://modal.com), which Modal calls a sandbox.
Every worker gets one of its own, except for what 2.4 says about several proxies.

| Setting      | Default  | Meaning                                                                                          |
| ------------ | -------- | ------------------------------------------------------------------------------------------------ |
| `type`       | required | `"modal"`.                                                                                       |
| `image`      | required | A public image such as `"docker.io/acme/worker:1"`, or the ID of an image on Modal (`"im-..."`). |
| `app`        | required | Modal app the sandboxes belong to. Created if it does not exist.                                 |
| `region`     | none     | Modal region, such as `"us-east"`. Without it Modal picks one.                                   |
| `cpu`        | `1.0`    | Physical cores for each worker.                                                                  |
| `memory_mib` | `1024`   | Memory for each worker.                                                                          |
| `lifetime`   | `"1h"`   | How long a sandbox lasts, at most `"24h"`, see 4 and 5. Not with `lifecycle = "per-task"`.       |
| `network`    | `false`  | Whether the workers can use the network.                                                         |

1. The Modal token comes from `MODAL_TOKEN_ID` and `MODAL_TOKEN_SECRET` or from
   `~/.modal.toml`. Naming a `MODAL_*` variable in `pass_env` is an error.
2. The image holds the worker program and everything it needs, plus `sh` and
   `setsid`. `command` is run in the image. Nothing is copied from the proxy's
   machine.
3. The proxy does not restrict which files a worker can change in its sandbox.
4. `"pool"`: the proxy replaces a worker before its sandbox reaches its `lifetime`.
   It starts the new worker first, `startup_timeout`, `shutdown_grace` and 10s ahead.
   Once the new worker is ready, the old one gets no more tasks and has
   `shutdown_grace` to finish those it has. Then it is killed, and unfinished tasks
   are lost (6). `lifetime` must be at least 120s longer than `startup_timeout` and
   `shutdown_grace` together.
5. `"per-session"`: `lifetime` is also the most a session can last. `shutdown_grace`
   and 10s before its end, the worker gets no more tasks and has
   `shutdown_grace` to finish those it has. Then it is killed, and unfinished ones are
   lost (6). The next task gets a new sandbox, without the files of the old one.
   Proxies that share a sandbox (2.4) also share the new one.
   `lifetime` has the same minimum as for `"pool"`.
6. If the proxy crashes, Modal ends the sandboxes at their time limit. For
   `"per-task"` that is 10s after the task's deadline and `shutdown_grace` have
   passed, but at most 24h after the start. For the others it is the `lifetime`, also
   if other proxies share the sandbox and are done with it earlier.
7. The proxy connects to `api.modal.com` and `*.w.modal.host`.

### 2.9 `type = "openshell"`

Uses a sandbox of an [OpenShell](https://github.com/ai-openshell/openshell) gateway,
which has to be running. The gateway decides whether that is a container, a pod on
Kubernetes or a virtual machine. Every worker gets one of its own, except for what
2.4 says about several proxies.

| Setting      | Default     | Meaning                                                                                                                                                                                                     |
| ------------ | ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `type`       | required    | `"openshell"`.                                                                                                                                                                                              |
| `gateway`    | required    | URL of the gateway, such as `"https://localhost:17670"`.                                                                                                                                                    |
| `tls_dir`    | none        | Directory with `ca.crt`, which the gateway's certificate must come from, and optionally `tls.crt` and `tls.key` to sign in with. Without it the gateway's certificate must be one that the system trusts. |
| `workspace`  | `"default"` | Workspace on the gateway that the sandboxes belong to.                                                                                                                                                      |
| `image`      | required    | An image the gateway can get, such as `"docker.io/acme/worker:1"`.                                                                                                                                          |
| `cpu`        | `1.0`       | Most cores for each worker.                                                                                                                                                                                 |
| `memory_mib` | `1024`      | Most memory for each worker.                                                                                                                                                                                |
| `network`    | `[]`        | The only destinations the workers can connect to, as `"host:port"`.                                                                                                                                         |

1. The proxy signs in with the certificate in `tls_dir`, with the token in
   `OPENSHELL_TOKEN`, or both. It does not renew the token, and refuses to send it to
   an `http://` gateway. Naming an `OPENSHELL_*` variable in `pass_env` is an error.
2. The image holds the worker program and everything it needs, plus `sh` and
   `sleep`, and `setsid` for `"per-session"`. It should name a user other than root, because the gateway may refuse
   it otherwise. `command` is run in the image. Nothing is copied from the proxy's
   machine.
3. A worker can read the whole image, and write only to its working directory and
   `/tmp`. The proxy always sends these rules, so the image cannot bring others. The
   gateway's operator can.
4. OpenShell has no time limit for sandboxes. If the proxy crashes, OpenShell ends the
   workers, but their sandboxes stay until someone deletes them, together with
   anything a worker left running in them. One that is shared (2.4) is deleted when
   the other proxies are done with it. The sandboxes have the label
   `managed-by=temporal-secure-activity-proxy`.
5. OpenShell ends a worker that leaves more than 4 MiB of its input unread, with exit
   code 74.
6. The gateway keeps the values of the variables in `pass_env` with the sandbox.

### 2.10 Considerations for all sandbox types

1. Every worker gets a sandbox of its own, and with `lifecycle = "per-task"` so does
   every task, with `"per-session"` every workflow ID. Workers cannot see each
   other's files, except in the directories listed in `write`, and in a sandbox that
   several proxies share for one workflow ID (2.4).
2. With `"per-task"`, starting the sandbox and the worker is part of every task and
   counts against its timeouts, the heartbeat timeout included (5.4). With
   `"modal"`, and with `"openshell"` on Docker, this takes 2 to 3 seconds, and can
   take longer if many start at once. With `"per-session"` this is part of the first
   task of a workflow ID.

The rest is only about `"modal"` and `"openshell"`:

3. The proxy ends the sandbox when its worker has exited or has to be killed (2.1,
   2.3, 2.4, 5, 7). Everything in it ends with it. If workers of other proxies share
   the sandbox (2.4), only the worker and what it started is ended.
4. The first start with an image takes longer, because the image has to be fetched.
5. The proxy ignores `HTTP_PROXY` and `HTTPS_PROXY` when it connects to Modal or the
   gateway. It must be able to reach them without an HTTP proxy.

## 3. Polling and dispatch

The proxy polls the server itself and matches the tasks it gets with _task requests_.
A task request means that there is room for one more task. The lifecycle decides when
that is so: in `pool` mode there is a request for each open worker poll, in `per-task`
mode for each free place for another process, and in `per-session` mode for each free
place for a session. Activities and Nexus are handled separately and by the same rules.

1. A task goes to the oldest request. In `pool` mode that is the oldest open worker
   poll across all processes. Which server poll returned the task does not matter.
2. The proxy opens a server poll only while there are more requests than open server
   polls, up to `max_concurrent_polls`. It opens none while there is no request, so
   tasks stay on the task queue for other workers.
3. Everything in a server poll comes from the proxy's configuration. Whatever a
   worker put into its poll is ignored.
4. A worker poll is never answered with an empty response or with a server error.
   It waits until there is a task for it. Polls for a kind that is turned off
   wait until the worker exits.
5. Server polls belong to the proxy, not to a worker process, and stay open when
   a worker goes away. If such a poll returns a task while there is no request, the task
   is reported to the server as in section 6. The proxy keeps a task for later only in
   `per-session` mode, until the worker of its workflow ID can take it (2.4).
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
   `per-task` and `per-session` mode this includes the time to start the process.
5. When a task passes its deadline, the proxy gives up on it: what the worker still
   sends for it is refused (4). It does not report the task, because the server has
   already timed it out. The worker's other tasks go on, and the code that ran out of
   time may go on too, next to a retry of it.
6. If the worker then has no other task that is still in time, the proxy kills it. Tasks
   that wait for the worker to poll do not count. So a worker that is stuck, or whose
   slots are all taken by stuck code, is replaced once its last task is out of time.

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
   heartbeats and responses until they exit. A `per-task` or `per-session` worker
   finishes its tasks and exits.
4. Workers still running `shutdown_grace` after the signal are killed.
5. Tasks a worker still held are reported as in section 6.
6. The proxy exits with status 0.

A second signal makes the proxy exit at once with status 130.

## 8. Not covered yet

- **Nothing confines a worker with `type = "none"`:** it can use the
  network and read any file the proxy's user can, including `temporal.toml` and TLS
  keys, and it can look up the proxy's environment.
- **Nexus callers choose the session:** with `"per-session"`, whoever can call the
  Nexus endpoint directly can name any workflow in the link and get into its session
  (2.4). To do: see whether the proxy can check that the link is genuine.
- **Nexus cancellations:** with `"per-session"`, they do not reach the session of the
  operation (2.4). To do: see whether the operation token can lead the proxy to it.
- **Resources:** there is no limit on how many worker polls and so tasks a pool
  worker can hold, and except on Modal and OpenShell none on CPU and memory.
- **Network:** except on OpenShell it is all or nothing. A worker with network access
  can also connect to services on the same machine and to the Temporal server. On
  Linux that includes abstract Unix sockets, which have a name but no path.
- **macOS:** the sandbox is for development. Apple has deprecated `sandbox-exec`.
  A worker can read the environment of the user's other programs (2.6). A process
  that leaves the worker's process group outlives it, though it stays in the
  sandbox.
- **Linux kernel:** system calls are not filtered, so a kernel bug can be a way
  out of the sandbox.
- **Orphans:** if the proxy crashes, gets SIGKILL or a second signal, it does not
  kill its workers, except in the Linux sandbox. Their stdin closes, which makes a
  well-behaved worker exit. On Modal it stays open, and they run, and cost money,
  until their time limit (2.8). On OpenShell the workers end, but their sandboxes
  stay until someone deletes them (2.9).
- **Modal client:** Modal has no official client for Rust. The proxy uses
  `terse-modal`, a port of Modal's Go client that also presents itself to Modal as
  that client.
- **OpenShell versions:** the proxy uses OpenShell's Rust SDK v0.1.14. It is tested with
  a gateway of that version and the Docker driver only.
