# Resource policy, accounting and crash recovery

`ResourcePolicy` is an explicit opt-in for subprocess services/command workers. Unconfigured services retain their existing execution profile. OS/systemd owns enclosing service management and isolation; these resource ceilings do not create a sandbox or enforce a whole-host/tenant budget.

```toml
[services.worker]
command = ["python", "-m", "example.worker"]
restart = "on-failure"
max_restarts = 3
timeout_stop = 5

[services.worker.resources]
max_open_files = 256
max_cpu_seconds = 300
max_file_bytes = 104857600
core_dump_bytes = 0
```

The equivalent Python field is `Service(..., resources=ResourcePolicy(...))`. Values are bounded integers; unknown/wrong fields fail typed configuration. The supervisor validates platform support, starts a dedicated standard-library child bootstrap, lowers its resource limits and executes the literal argument vector. It uses no shell or threaded preexec callback. Selected inherited descriptors remain available. The parent process's limits stay unchanged, and inherited stricter soft/hard limits are never loosened. Setup failures return 126 with a fixed error type, excluding command arguments and exception text.

| Ceiling | Meaning and qualified platform behavior |
| --- | --- |
| max_open_files | Per-process descriptor ceiling via RLIMIT_NOFILE, Linux/macOS |
| max_cpu_seconds | Per-process integer CPU-time ceiling via RLIMIT_CPU, Linux/macOS; this is not elapsed time or a pool-total CPU quota |
| max_file_bytes | Per-regular-file size ceiling via RLIMIT_FSIZE, Linux/macOS; this is not a total disk quota |
| max_address_space_bytes | Virtual address-space ceiling via RLIMIT_AS, qualified on Linux only; it is not a resident-memory limit |
| core_dump_bytes | Core-file ceiling via RLIMIT_CORE, default zero when a policy is selected |

Absent optional ceilings preserve inherited values. Explicit unsupported requests fail before spawn rather than silently claiming enforcement. `resource_capabilities()` reports the selected platform support. Limits follow the [Python/OS resource interface](https://docs.python.org/3.14/library/resource.html); process setup follows the [subprocess ownership model](https://docs.python.org/3.14/library/subprocess.html). Setrlimit application is public only for a dedicated child before exec, not for the shared application/supervisor event loop. Children may inherit ceilings, but this does not create a combined descendant-group budget or prevent deliberate session escape. Use systemd/OS controls for those guarantees.

## Scoped accounting

`resource_snapshot()` and `supervisor.resource_usage` return an immutable ResourceSnapshot. It records current-process descriptor count where available, current-process peak RSS, the OS high-water RSS for reaped children and cumulative user/system CPU time for all reaped children of that process. RSS units are normalized to bytes for Linux/macOS. Peak RSS does not represent current memory, sum of child memory or a recoverable allocation counter. Descriptor sampling has directory-iteration/scheduling overhead.

The snapshot explicitly labels its scope as the current process and all its reaped children. Concurrent unrelated child processes share that OS accounting scope, so it is not exact per-service attribution or billing. Use an enclosing PID/cgroup-aware observer for live per-worker/tenant accounting. No command, environment value, credential or application payload is included.

## Death and cleanup boundaries

Normal shutdown and a handled supervisor SIGTERM stop the topology, signal owned process groups, enforce TERM/KILL deadlines and reap direct children. Spawn/cancellation and dependency-readiness races retain their existing regression tests. An unexpected worker exit uses its declared health/restart budget and backoff; it cannot silently create an unbounded replacement loop.

SIGKILL ends a supervisor before Python cleanup can execute. Process groups do not disappear merely because their supervisor dies. The enclosing systemd/OS owner must stop the recorded worker groups/cgroup; configure its whole-service cleanup and restart policy accordingly. The qualification harness tests that exact boundary: after killing its own supervisor fixture it observes the still-live private worker listener, then emulates the enclosing owner, terminates the known fixture group and verifies no fixture member remains running. It does not claim a dead supervisor performed cleanup. Deliberately detached descendants and hard isolation remain OS responsibilities.

Application state and in-flight side effects are separate from process recovery. This serving profile does not persist/replay jobs or promise exactly-once effects; RUN-09 owns durable claims/leases/idempotency. After an application worker rejoins, reconcile authoritative application state rather than infer success from transient events. The v0.4 Pretty Notebook profile separately verifies complete stopped-state restoration and retained-stack rollback.

## Reproducible crash/load/soak profile

```sh
uv run --locked python scripts/crash_profile.py --cycles 20 --seconds 60 --output reports/crash.json
```

The private profile forces worker death between verified echo operations while retaining the parent listener and a PID-specific readiness check. It then serves traffic for the selected duration. It checks restart generations, direct-child reaping, descriptor/task trends and a declared 32 MiB current-process peak-RSS growth budget. Descriptor growth is limited to eight sampled descriptors and task growth to two tasks after cleanup. These thresholds belong to this bounded fixture/workload, not arbitrary applications.

Additional fixtures exercise supervisor TERM and KILL with descendants, explicit enclosing-owner cleanup, a real one-second CPU ceiling, and Linux-only address-space exhaustion. Focused tests independently force descriptor/file-size exhaustion, preserve selected descriptors, prove parent limits are unchanged and verify setup-error redaction. Limits are 1–200 restart cycles and up to 600 traffic seconds per run; source, duration, resource capabilities and before/after scoped observations are retained. Failure receipts omit process arguments/private logs.

Linux/macOS `reliability.yaml` uses a small PR smoke and longer main/scheduled/manual profiles; it retains sanitized JSON reports. Existing CI repeats source/installed tests and the actual application/ASGI worker profiles after runtime changes. This supplies measured crash/resource regression gates and configurable soak reproduction. Production qualification still requires the actual workload, enclosing OS owner and deployment's capacity/isolation choices.
