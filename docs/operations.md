# Deployment profiles and local control

The CLI supports a service topology or one explicitly declared command-worker pool. `load_profile(path, overrides={...})` reads only a named TOML file; runtime defaults are overlaid by its `[runtime]` table and then explicit runtime overrides. CLI `--runtime-dir` and `--token-file` provide those overrides. There is no automatic file search or environment expansion. Existing `load_config(path)` returns the validated profile's `Manager`.

```toml
[services.app]
command = ["/srv/application/env/bin/python", "-I", "/srv/application/worker.py"]
timeout_start = 10.0
timeout_stop = 5.0
restart = "on-failure"
max_restarts = 3

[services.app.env_files]
APP_TOKEN = "/var/lib/serve-runtime/application.token"

[services.app.health]
kind = "heartbeat"
path = "/run/serve-runtime/{worker_id}.json"
interval = 0.25
timeout = 0.5

[pool]
service = "app"
size = 2
max_workers = 8
timeout_start = 10.0

[runtime]
directory = "/run/serve-runtime"
token_file = "/var/lib/serve-runtime/control.token"
max_connections = 16
max_frame_bytes = 65536
log_capacity = 128
timeout_io = 2.0
timeout_operation = 30.0
```

A pool profile contains exactly one independent service and requires a unique `{worker_id}` heartbeat path. Its child receives `SERVE_WORKER_ID`, `SERVE_HEARTBEAT_PATH` and inherited `SERVE_LISTEN_FDS`. The application writes the documented [heartbeat envelope](health.md) atomically to its own path. Replacements must become healthy before retirement; a shared TCP endpoint cannot prove individual worker health. Heartbeat files owned by retired workers are removed after termination. General library `WorkerPool` factories can still supply async, job or ASGI adapters.

Omit `[pool]` for a dependency-ordered `Supervisor` topology. Omit the runtime directory to disable local control. All tables, keys, types, counts and deadlines are validated; runtime paths are absolute and pool size must fit its ceiling. Configuration validation does not start processes or resolve secret contents.

## Protected directories and secret references

Prepare the runtime directory owned by the service account with mode 0700. Provision a random 32-256 byte control credential in an owned regular 0600 file before starting; the default reference is `<runtime>/control.token`. The server refuses an existing socket path and binds a 0600 Unix socket. Linux peer UID checks supplement the file permissions and constant-time credential check. macOS uses the protected socket and credential. Keep the socket off remote mounts and do not expose it through an HTTP proxy.

`env_files` maps environment variable names to absolute protected file references. Files must be owned regular 0600 files, at most 8192 bytes, under an owned directory without group/other write access; symlinks are rejected. UTF-8 values lose one trailing newline and reject NUL. Values are read at each spawn, never stored in configuration representations, control responses or logs. Names cannot overlap inline `env`. Command-worker children do not inherit systemd notification/activation credentials. Provisioning and credential rotation remain explicit operator actions; restarting the control server is required after replacing its credential.

Inherited and inline environment values still follow the [service contract](README.md); command arguments are visible to the OS. The operator must keep credentials out of commands and sanitize application stdout/stderr independently.

## Commands and authorization

```sh
serve-runner validate serve.toml
serve-runner doctor serve.toml
serve-runner start serve.toml
serve-runner status serve.toml
serve-runner inspect serve.toml
serve-runner scale 3 serve.toml
serve-runner reload serve.toml
serve-runner logs serve.toml --limit 32
serve-runner stop serve.toml
```

`doctor` reads configuration, checks protected references, executable availability and selected OS resource capabilities without starting services. Remote control commands authenticate through the local protected token reference. `status` exposes lifecycle/readiness and worker counts; `inspect` adds sanitized states, PIDs, restart counts and failure flags. Commands, environment, secret paths/values, arbitrary health failure text and child output are excluded.

`scale` and `reload` operate on a running pool. Reload rolls the reviewed startup factory, rereading secret references for new workers; changing TOML topology or command definitions requires a validated restart. Supervisor profiles support status/inspect/logs/stop and explicitly reject unsupported pool operations. Mutations are serialized with immediate busy rejection, finite operation deadlines and the pool's own capacity/readiness checks. Read-only status remains available during an in-progress scale. A timeout can leave a partial warm replacement; inspect the actual worker count and readiness before deciding whether to scale back or restart. Do not blindly repeat a failed mutation.

`logs` returns the bounded process-local operational journal: fixed operation names, success flags and generated request IDs. It does not collect application stdout/stderr. The ring is ephemeral, capped by `log_capacity` and independently constrained by the response byte limit; oversized responses fail closed. Python structured logging uses the same sanitized fields. Use the service manager's application log facilities with an application-specific redaction policy.

A request is one bounded version-one JSON frame on one Unix connection; credentials are checked before dispatch. Unknown/duplicate fields, malformed or oversized frames, stalled peers and invalid argument types are rejected. `max_connections` bounds active control tasks, read/write and operation deadlines are independent, and only fixed error codes leave the server. Do not retry mutations whose result is unknown without inspecting state.

## Reviewable configuration and installation

Build or obtain approved wheel/source artifacts, retain their hashes and install into an isolated Python 3.14+ environment with an explicit interpreter. A source version label is not publication evidence.

```sh
python3.14 -m venv /srv/application/env
uv pip install --python /srv/application/env/bin/python /srv/artifacts/serve_runner-0.1.0-py3-none-any.whl
/srv/application/env/bin/serve-runner validate /srv/application/serve.toml
/srv/application/env/bin/serve-runner doctor /srv/application/serve.toml
serve-runner generate systemd /srv/application/serve.toml --executable /srv/application/env/bin/serve-runner
serve-runner generate nginx --host 127.0.0.1 --port 8000 --server-name app.example
```

Generators print text for review; they do not write system configuration, create accounts, install/enable/reload services, start ingress or alter routing. For generated systemd profiles, the control credential must have an explicit persistent reference outside the ephemeral runtime directory (for example the state directory in the example). Provision it under the service account before starting; runtime files may disappear on stop or reboot. The systemd profile uses a private runtime/state directory, a dedicated user, restrictive umask, process-group cleanup and bounded stop/restart settings. Its runtime directory must match `/run/<unit>`; `--unit` and `--user` choose validated names. Pool profiles use notify/watchdog; service topologies use simple process supervision. Review the outer stop/watchdog windows against the total worker/service drain/start budgets, and install the application/account/artifacts separately.

Socket activation is adopted before the CLI opens an event loop. Pool command workers receive inherited listening descriptors while the parent retains ownership through scaling/reloads. A systemd socket unit must target this service and grant only intended listener access; configure it explicitly. The existing listener API supports inherited TCP and Unix sockets. SIGINT/SIGTERM stop the runtime, drain/terminate workers, remove owned heartbeat/control paths and restore previous handlers.

The nginx profile defaults to a public port-80 listener; `--listen-host`/`--listen-port` select its bind address. Qualification uses an ephemeral loopback listener because even nginx syntax checks can bind sockets. The profile targets loopback HTTP/1.1, handles WebSocket upgrades, disables response buffering and overwrites forwarded client/scheme headers. Review body/idle/drain limits for the application, add operator-managed TLS/certificates, restrict upstream access and configure the application server's immediate-proxy trust. Only perform ingress/systemd validation and installation after reviewing the generated files. A successful syntax check does not prove TLS, application health or production readiness.

## Verification, incidents and rollback

Private Unix-socket tests cover credentials, redaction, busy operations, malformed frames, finite deadlines and inode-safe cleanup. Actual installed subprocess tests exercise protected environment injection, per-worker readiness, scale/reload/stop, CLI activation, signals and child/listener/file cleanup. Linux CI builds the existing pinned qualification-only nginx tool and parses generated nginx plus simple/notify systemd profiles without starting services; reports are retained.

For an incident, retain source/artifact/configuration identities and sanitized operational counts. Inspect readiness and the failed worker's application-owned health without copying credentials into a report. Request stop and verify process groups/descriptors and runtime paths are cleaned up. Preserve the prior artifact/configuration and authoritative application/job backups before an upgrade; restoring an older artifact does not undo committed side effects. [Scheduled jobs](scheduling.md) and [durable jobs](jobs.md) define cursor/lease behavior. The [restoration guide](restoration.md) defines the coordinated backup boundary and installed-artifact interrupted-upgrade rehearsal. Publication and production deployment remain separate authorized operations.
