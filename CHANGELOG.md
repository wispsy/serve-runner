# Release notes

## 1.0.0 — 2026-12-03

First stable release of the documented core API and compatibility policy. CPython 3.14 on Linux/macOS is the qualified platform matrix; base runtime dependencies remain empty. All changes below are included in this release.

### First-party relay recovery

- Installed optional relay supervision with private current-PID readiness and fresh heartbeats, finite crash/restart exercise and independent signaling availability.
- Linux/macOS recovery receipts retain source/settings/outcomes while base runtime dependencies remain empty.

### Optional connectivity

- Independently owned worker endpoints and opt-in capability checks with finite deadlines and fixed diagnostics.
- Pinned installed browser-signaling topology with independent scaling/restart, affinity guidance and process/receipt cleanup.
- Explicit relay infrastructure boundary; base runtime dependencies remain empty.

### Core stable contract

- Versioned public constructor/method/dataclass/enum and coroutine contract checks from source and installed artifacts.
- Compatibility/deprecation, private security reporting and explicit platform/lifecycle/IPC/job/recovery guarantees.
- Stable qualification review of installation, crash/soak, handoff, restoration and application rollback receipts.

### Restoration and rollback

- Installed prior/candidate artifact rehearsal with real process death during an upgrade transaction.
- Clean coordinated snapshot restore, lease/terminal-state reconciliation, schedule cursor preservation and application-owned effect idempotency.
- Recoverable deployment guidance and Linux/macOS restoration receipts with artifact hashes.

### Deployment controls

- Authenticated bounded local status/inspect/scale/reload/logs/stop with protected runtime directories and secret-file references.
- Reviewable systemd/nginx profiles, doctor checks and CLI pool/socket-activation composition with signal and path cleanup.

### Scheduled workers

- Transactional schedule cursors and durable materialization with explicit UTC/DST, missed-run and overlap policies.
- Bounded queue/scheduler workers, automatic lease renewal and fixed-command process handlers with cancellation and output caps.

### Handoff qualification correction

- Count completed read-only probes separately from bounded pre-response connection retries during worker retirement.
- Reject partial/error responses and unexpected worker identities; retain independent workflow evidence after unrelated qualification failures.

### Durable jobs

- Replaceable persistent queue and private SQLite WAL implementation with atomic claims, lease fencing, retries, cancellation and bounded opaque checkpoints.
- Submission idempotency, explicit terminal retention, consistent backup/reopen and crash-window qualification.
- Single-attempt execution and injected optional Function Sequence composition preserving caller-owned workflow recovery policy.

### Resource and crash qualification

- Opt-in child process descriptor/CPU/file/address-space ceilings with inherited-limit protection and redacted setup failures.
- Explicitly scoped resource observations and reproducible worker/supervisor death, enclosing-owner cleanup and recovery/soak receipts.

### Application topology

- Pinned installed Pretty Notebook profile across four supervised workers and private nginx/local IPC.
- Actual shared-state/conflict checks, rolling traffic, restart, complete stopped-state backup/restore and prior-stack rollback on Linux/macOS.

### Worker pools

- Parent-owned TCP/Unix/activated listeners with explicit descriptor inheritance and cleanup.
- Async, injected ASGI and command workers with health-gated scaling, rolling replacement and failed-warmup rollback.
- Optional readiness/watchdog notifications and real ASGI traffic qualification across async/process workers.

### Local IPC

- Private owned Unix endpoints, per-peer credentials, versioned bounded pub/sub and explicit delivery/reconnection behavior.
- Cancellation-safe transport cleanup, output/client backpressure and a structural gateway transport seam.

### Health recovery

- Injectable bounded probes, TCP/worker-heartbeat health, explicit application-readiness gates and progress snapshots.
- Threshold/grace recovery, capped jitter and stable-window budgets preserve lifetime restart counts.

### Package foundations

- Standalone Python >=3.14 package with no external runtime dependencies.
- Documented literal subprocess execution, finite restarts, signals, reaping, partial startup and process-group cleanup.
- Locked build, Linux/macOS checks, isolated wheel/source execution and OIDC publishing workflow.

Qualification receipts cover their declared workloads and durations. See the [stable core contract](docs/stability.md) for supported guarantees and limits. Production deployment requires its own application-specific verification and authorization.
