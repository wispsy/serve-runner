# Health, readiness and recovery

Process existence (`alive`), application liveness (`live`), admission readiness (`ready`) and progress counters are distinct. Services without a health policy retain the original process-only behavior and report live/ready as None while running. Spawning never supplies application-health evidence. The aggregate Supervisor.ready is true only when every service has measured readiness.

```python
from serve_runner import HealthPolicy, HealthResult, Manager, Service, Supervisor

async def check(service, process):
    # Inspect caller-owned application state, not just the PID.
    return HealthResult(live=True, ready=True, progress=1)

worker = Service("worker", ("python", "-m", "application.worker"),
                 health=HealthPolicy(), restart="on-failure")
runtime = Supervisor(Manager([worker]), health_checks={"worker": check})
```

A custom async HealthCheck is injected by service name. Its result is validated, its execution has a deadline, and checks do not overlap. Exceptions are reported by class name without logging argument/environment values. Probes must cooperate with cancellation. The runtime provides TCP reachability and single-host heartbeat-file strategies for declarative configurations; neither is an application-specific business-health check.

```toml
[services.backend]
command = ["python", "-m", "application.backend"]
restart = "on-failure"
max_restarts = 3
restart_stability = 30.0
backoff_jitter = 0.1

[services.backend.health]
kind = "tcp"
host = "127.0.0.1"
port = 8000
interval = 0.25
timeout = 0.5
startup_grace = 5.0
failure_threshold = 2

[services.frontend]
command = ["python", "-m", "application.frontend"]
depends_on = ["backend"]
requires_ready = ["backend"]
timeout_start = 10.0
```

`depends_on` continues to declare spawn order for compatibility. `requires_ready` explicitly gates launch on measured application readiness; it must be drawn from depends_on and every named prerequisite must have a health policy. Missing health evidence is rejected. Failure/timeout while waiting cleans up already launched processes. A dependent with its own health policy becomes unready when a readiness prerequisite becomes unready. A terminal dependency failure stops the topology through the existing failure policy.

The startup grace tolerates initial probe failures; a service that never becomes ready fails after grace. After initial readiness, losing readiness while live does not itself trigger restart. Liveness failures past the configured threshold do. Health-triggered termination is a failure for on-failure recovery even if a graceful TERM handler exits zero.

The restart budget counts unstable additional launches. A configured interval of continuous healthy readiness resets that budget; lifetime restart counts remain visible. Set restart_stability=0 to disable the reset. Unmeasured services do not gain automatic stability evidence. Backoff includes bounded uniform jitter and remains capped at backoff_max; stop interrupts pending recovery.

## Worker heartbeats

A heartbeat policy points to a caller-owned local regular file containing at most 4096 bytes:

```json
{"timestamp": 12345.5, "ready": true, "progress": 7}
```

The worker writes `time.monotonic()` from the same host, preferably using atomic replacement in a protected runtime directory. CPython's clock is shared across local processes. heartbeat_timeout bounds freshness; stale/future timestamps fail liveness. The reader rejects symlinks where the OS supports O_NOFOLLOW, nonregular files, other owners and group/public write access. These local checks do not replace IPC authentication or OS isolation. File/OS scheduling cannot provide hard real-time guarantees.

## Verification

The health suite uses actual subprocesses and injected probes to exercise admission gates, healthy/unready versus unhealthy/alive states, stale worker heartbeats, probe/startup deadlines, stable-window recovery and TCP readiness loss. Existing cancellation/restart/process-group tests remain passing. Qualified installed-artifact checks retain the original lifecycle profile; new health behavior is checked by CI's relevant source suite and installed smoke.
