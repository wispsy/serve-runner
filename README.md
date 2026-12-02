# serve-runner

A general-purpose Python service runtime and subprocess supervisor.

Python >=3.14. Linux and macOS are the initial qualification targets. No external Python runtime dependencies. The current 0.1.0 source label is unreleased; the initial APIs are a bounded developer foundation.

See [getting started and supported behavior](docs/README.md), the [coordinated implementation plan](IMPLEMENTATION_PLAN.md), and [Project 32](https://github.com/orgs/wispsy/projects/32).

[Durable jobs](docs/jobs.md) provides a replaceable queue with transactional SQLite leases, explicit at-least-once recovery and optional Function Sequence composition.

```sh
uv sync --locked
uv run serve-runner --help
uv run python -m unittest discover -s tests -v
```

[Development and releases](docs/development.md) describes testing, artifact checks and Trusted Publishing. Protocol/security/production claims depend on their explicit qualification issues.

[Scheduled and queue workers](docs/scheduling.md) defines persistent UTC/civil schedules, explicit missed-run/overlap policy and bounded async/process execution.

[Deployment profiles and local control](docs/operations.md) covers protected configuration, status/scale/reload/logs/stop, systemd/nginx generation and operational checks.

[Backup, restoration and rollback](docs/restoration.md) defines coordinated state boundaries, lease reconciliation and the installed-artifact recovery rehearsal.

[Service compatibility and guarantees](docs/stability.md) records the v1 public API, platform matrix and recovery/shutdown qualification boundaries.

[Optional connectivity services](docs/connectivity.md) covers independent signaling endpoints, explicit capability opt-ins and browser topology qualification.
