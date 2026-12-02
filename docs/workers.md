# Worker pools and listener handoff

`WorkerPool` composes explicit `Worker` lifecycles: `start(listeners)`, `ready`, `wait()` and `stop()`. A synchronous factory receives a generated worker ID and returns a fresh worker. Pools are single-use, used from one event loop, and have finite `PoolLimits(max_workers=32, timeout_start=10)`. There is no mandatory HTTP server dependency.

```python
from serve_runner import ASGIWorker, ListeningSocket, WorkerPool
from serve_asgi import Config, Listener, Server  # explicitly selected optional server

listener = ListeningSocket.tcp("127.0.0.1", 8000)
def factory(worker_id):
    return ASGIWorker(lambda fd: Server(app, Config(lifespan="on"), listener=Listener(fd=fd)))

async with WorkerPool(factory, [listener], size=2) as pool:
    await pool.scale(3)
    await pool.roll()  # warm a candidate, then stop the previous worker
    # Keep the application owner running here, or use await pool.run() separately.
```

`ASGIWorker` runs injected server objects in the current event loop. Each selected server must expose `serve()`, `started` and `shutdown()`, duplicate the supplied descriptor and honor shutdown/cancellation. `AsyncWorker` instead runs an injected `async workload(listeners, ready_event, stop_event)`: signal ready only after warmup, stop cooperatively, and release workload resources in finally. Async tasks share one process; use command workers for process isolation or CPU parallelism. Their stop timeout ends in cancellation, so uncooperative task code still needs external process termination.

## Command workers and health

`CommandWorker(Service(...), health_check=...)` reuses the supervisor's health/recovery and process-group termination. An explicit `HealthPolicy` is required. Its readiness check must identify that particular process, rather than merely connecting to a listener shared with older workers. TCP probes against a selected listener's port are refused. A custom check can validate the current PID in a protected receipt; the qualification profile uses unique per-worker heartbeat paths. Built-in heartbeat readiness requires a timestamp newer than the first probe of the current PID, including after a restart, so an old ready file cannot warm its replacement. Custom health providers own their freshness/restart policy. Commands must delay accepting application traffic until warmup is complete; sharing a socket does not create an acceptance barrier for arbitrary programs.

Children receive `SERVE_WORKER_ID` and comma-separated `SERVE_LISTEN_FDS` descriptor numbers. The parent binds once, retains its listener sockets across scale/roll, and passes only selected descriptors with POSIX `pass_fds`. Child-side adapters duplicate their descriptor. Worker IDs are internal identifiers, never authentication credentials. Parent systemd activation/notification/watchdog variables are removed from command workers' environments; the pool owner sends notifications. Additional `Service.pass_fds` are allowed only explicitly. `Service.unset_env` removes inherited keys before explicit env overrides. Both have strict TOML array forms and finite capacities; neither owns or closes caller-selected extra descriptors.

Inherited output remains the supervisor convention. Command workers get fresh process groups and the service's bounded TERM/KILL/reap lifecycle. Health/restart budgets remain per service; an exhausted worker or unexpected clean exit marks pool failure and wakes `run()`. There is no extra hidden automatic pool retry. Supply a new worker factory to `roll(factory)` for configuration/application replacements.

## Scaling, rollback and ownership

`start()` warms the initial set, and `scale(n)` allows zero through max_workers. Growth is committed only after all new candidates are ready; failure stops provisional workers and retains the previous set. `roll()` serially admits at most one extra candidate, so peak population is max_workers plus one. A failed candidate leaves the currently serving set intact; earlier successful replacements in the same roll stay committed. Stop old workers only after their replacements report ready. Listener identity remains stable throughout. This preserves the bound listener; application transaction/connection semantics remain the workload's responsibility.

Pool mutations reject overlapping operations instead of queuing unbounded callers. Warmup has a deadline. `stop()` wakes `run()` and clears readiness; `run()` returns zero on requested stop and one on an unexpected worker exit. `start()`/the context manager permit a separate lifecycle owner, which must call `close()`. Close interrupts pending warmup/scale/roll, cancels monitors, stops/reaps every owned worker and closes listeners. Cancellation of the closing caller still completes cleanup. Custom Worker implementations must honor `stop()` and report readiness honestly.

The pool normally owns its selected `ListeningSocket` objects; set `owns_listeners=False` when another owner closes them. `ListeningSocket.tcp()` binds a numeric IPv4/IPv6 address; `unix()` refuses existing paths, applies explicit permissions and removes only its created socket inode. Parent directories must already be protected. `duplicate(socket)` retains the original caller's descriptor/path ownership. Never call shutdown on a shared listener, since it affects all duplicates. Zero workers retains the bound listener while reporting not ready.

## systemd integration

Call `listeners_from_systemd()` early, before creating an event loop, threads or subprocesses. It follows the [systemd descriptor activation contract](https://www.freedesktop.org/software/systemd/man/latest/sd_listen_fds.html): matching LISTEN_PID, at most 128 LISTEN_FDS starting at fd 3, type validation and close-on-exec. It adopts those descriptors as caller-owned listener objects, without owning their socket paths. The manager retains its own copies. Activation environment keys are removed after inspection. A mismatched PID returns no listeners. If LISTEN_PIDFDID is supplied, a supported pidfd inode must match; unavailable/mismatched pidfd identity fails closed. Descriptor names and per-connection Accept=yes activation are outside this listener profile.

Inject `notifier=SystemdNotifier.from_environment()` to send [systemd readiness and watchdog notifications](https://www.freedesktop.org/software/systemd/man/latest/sd_notify.html). READY=1 follows initial worker readiness (including a later scale from zero), STOPPING=1 accompanies close, and WATCHDOG=1 is sent only while the pool is ready. WATCHDOG_PID must match when present; WATCHDOG_USEC supplies a finite positive interval up to one day, with heartbeats at half that interval. Watchdog send failures mark pool failure. Missing NOTIFY_SOCKET is a no-op. Notification addresses are absolute Unix paths or Linux-only abstract addresses. These are standard-library datagrams, without a libsystemd runtime dependency.

Unix sockets, descriptor inheritance, process groups and signals are qualified on Linux/macOS. Full systemd service management requires Linux and a correctly configured Type=notify/NotifyAccess/watchdog unit; CI validates the wire interface with private Unix datagrams, rather than claiming a running system manager. OS isolation and production deployment remain separate responsibilities.

## Verification

Tests cover real inherited-socket traffic, subprocess scaling/replacement, PID-specific failed-warmup rollback, reaping, partial growth, zero scale, cancellation during startup/run, Unix path replacement, activation fd adoption and readiness/watchdog datagrams. `uv run --locked --group qualification python scripts/qualify_workers.py` composes a pinned development-only serve-asgi revision, preserving the empty base runtime dependency set. It completes 100 read-only GET probes through async ASGI mutations and 100 through process-worker mutations, verifies failed ASGI lifespan rollback and checks reaped worker PIDs. Linux/macOS CI also installs and tests wheel/source artifacts.

A retiring server may close a connection waiting for initial headers before admitting its request. Retaining the parent listener preserves the acceptance endpoint; it does not make each TCP connection a completed request. The probe uses at most three transport attempts per completed GET and ten extra attempts per topology, and reports the actual attempt/retry counts. It retries only connection closure before observing any response bytes. Timeouts, partial/error HTTP responses, body-length mismatches, unknown worker identities and exhausted retry budgets fail the profile. Deterministic socket tests cover these boundaries, including installed-artifact runs. Application clients own safe retries and destination idempotency; this fixture's read-only policy is consistent with [HTTP idempotent retry semantics](https://www.rfc-editor.org/rfc/rfc9110.html#section-9.2.2).
