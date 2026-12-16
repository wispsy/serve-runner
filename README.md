<table>
  <tr>
    <td><img src="https://raw.githubusercontent.com/wispsy/serve-runner/main/docs/assets/serve-runner-avatar.png" width="75" alt="serve-runner mark" /></td>
    <td>
      <h1>serve-runner</h1>
      <a href="https://pypi.org/project/serve-runner/"><img src="https://img.shields.io/pypi/v/serve-runner" alt="PyPI version" /></a>
    </td>
  </tr>
</table>

A general-purpose Python service runtime and subprocess supervisor.

Python >=3.14, with CPython 3.14 on Linux and macOS qualified. No external Python runtime dependencies. Version 1.0.0 establishes the documented stable core API and compatibility policy.

See [getting started and supported behavior](docs/README.md), the [coordinated implementation plan](IMPLEMENTATION_PLAN.md), and [Project 32](https://github.com/orgs/wispsy/projects/32).

[Durable jobs](docs/jobs.md) provides a replaceable queue with transactional SQLite leases, explicit at-least-once recovery and optional Function Sequence composition.

## Quickstart

Install the stable release with Python 3.14 or later and check the available commands.

```sh
python -m pip install serve-runner==1.0.0
serve-runner --help
```

For source development:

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
