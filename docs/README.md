# Service topology

The runtime defines immutable service declarations, finite restart/stop budgets, a deterministic dependency graph and subprocess supervision. It uses argument vectors, never shell command strings. Application health, readiness, worker pools and listener handoff are available through explicit APIs. No HTTP or messaging package is imported.

```toml
# serve.toml
[services.once]
command = ["python", "-c", "print('hello')"]
restart = "never"
max_restarts = 3
backoff_initial = 0.1
backoff_max = 5.0
timeout_stop = 5.0
```

Run `uv run serve-runner validate serve.toml`. Python executable resolution uses PATH; use an explicit interpreter path when reproducibility matters. Optional `depends_on` lists service names; `cwd` sets the working directory and `env` supplies string overrides to the inherited environment. Environment overrides are hidden from the Service representation, not encrypted. Keep secrets in protected configuration or the parent process environment.

`Manager([Service(...)])` rejects duplicate names, missing dependencies, cycles and more than 256 services. `start_order` contains dependencies before dependents; shutdown uses its reverse. Unknown TOML fields and wrong types fail validation rather than being ignored. Relative working directories are relative to the invoking process.

| State | Allowed next states |
| --- | --- |
| pending | starting, stopped |
| starting | running, failed, stopping |
| running | exited, failed, stopping |
| stopping | stopped |
| exited, failed | starting, stopped |
| stopped | terminal |

The model is single-use. A new run uses a new runtime instance. `running` initially means a process was spawned; configured health providers separately establish measured liveness/readiness. This distinction remains visible to operators.

See [development and releases](development.md) and the [implementation plan](../IMPLEMENTATION_PLAN.md).

## Run services

`uv run serve-runner start serve.toml` supervises the example above until the command completes. For long-lived services it waits until SIGINT/SIGTERM or a terminal service failure. Output inherits the parent stdout/stderr and stdin is disconnected; no output pipe or interactive terminal is created. The CLI returns 0 for clean completion/requested stop and 1 for terminal process failure, restart exhaustion or an execution error. Invalid configuration returns 2.

```python
import asyncio
import sys
from serve_runner import Manager, Service, Supervisor

async def example():
    supervisor = Supervisor(Manager([
        Service("once", (sys.executable, "-c", "print('hello')")),
    ]))
    result = await supervisor.run()
    print(result, supervisor.statuses["once"])

asyncio.run(example())
```

For long-lived async use, own the run task and call `supervisor.stop()` from its event loop. `started` means all initial subprocesses were spawned, not that the applications are ready. A launch failure raises an execution exception and cleans up previously started services. The synchronous `run_sync()` wrapper installs/restores supported signal handlers. Instances are single-use.

`never` does not restart; `on-failure` retries nonzero exits; `always` also retries clean exits. `max_restarts` counts additional launches after the initial process. Backoff starts at backoff_initial, doubles and caps at backoff_max; stop interrupts the wait. Exhaustion is a supervisor failure even if an always-restarted process last exited zero. A service that finishes successfully stays exited while other services run; a terminal failure stops the topology. Dependency ordering guarantees process-spawn order only; application readiness and failure propagation policies arrive in RUN-04.

Shutdown cancels restart monitors, then terminates services in reverse dependency order. On POSIX each service starts a new session/process group. SIGTERM goes to the group, followed by SIGKILL after timeout_stop, and the direct child is reaped. Descendants left in the group after a leader exits are also terminated before replacement. Descendants that deliberately detach into another session are outside this guarantee; use systemd/OS isolation for that case. Process reaping and signal delivery depend on OS scheduling; uninterruptible kernel work cannot be given a hard wall-clock bound. On non-POSIX systems only direct-process termination exists and support is not yet qualified. Windows is not advertised.

The runtime provides optional authenticated local controls, reviewed deployment-profile generation and persistent scheduled/job worker adapters. OS resource ceilings remain opt-in. HTTP protocol handling remains application-server-owned. These are development qualification profiles; production deployment has separate evidence gates.

[Initial developer qualification](qualification-v0.1.md) records the foundation release-review scope and reproduction commands.

[Health and recovery](health.md) defines measured liveness/readiness, worker heartbeats, readiness prerequisites and stable-window restart budgets.

[Private local IPC](ipc.md) provides authenticated bounded pub/sub and a structural gateway transport seam.

[Worker pools and listener handoff](workers.md) covers async/ASGI/command workers, bounded scaling/replacement and optional systemd integration.

[Pretty Notebook staging topology](prettynb-staging.md) composes pinned installed workers, local IPC, ingress and complete stopped-state recovery.

[Resource policy and crash recovery](resources-and-recovery.md) defines opt-in OS ceilings, scoped accounting and measured supervisor/worker death boundaries.

[Durable jobs, leases and recovery](jobs.md) defines SQLite queue semantics, fenced attempts, cancellation, idempotency, backup and optional workflow composition.

[Scheduled and queue workers](scheduling.md) defines persistent UTC/civil schedules, explicit missed-run/overlap policy and bounded async/process execution.

[Deployment profiles and local control](operations.md) covers protected configuration, status/scale/reload/logs/stop, systemd/nginx generation and operational checks.

[Backup, restoration and rollback](restoration.md) defines coordinated state boundaries, lease reconciliation and the installed-artifact recovery rehearsal.

[Service compatibility and guarantees](stability.md) records the v1 public API, platform matrix and recovery/shutdown qualification boundaries.

[Optional connectivity services](connectivity.md) composes independent signaling/relay worker adapters, explicit capability probes and the native browser topology profile.
