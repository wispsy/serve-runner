# Service topology

The initial foundation defines immutable service declarations, finite restart/stop budgets and a deterministic dependency graph. It uses argument vectors, never shell command strings. Process execution is delivered by RUN-02; application health and worker pools are later tasks. No HTTP or messaging package is imported.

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

The initial model is single-use. A new run uses a new runtime instance. `running` initially means a process was spawned; liveness/readiness checks arrive in RUN-04. This distinction must remain visible to operators.

See [development and releases](development.md) and the [implementation plan](../IMPLEMENTATION_PLAN.md).
