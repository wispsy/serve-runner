# Service runtime compatibility and guarantees

This is the v1 core contract selected for release qualification. The source version remains the unreleased `0.1.0` scaffold until a separately authorized version/publication change. Optional signaling/relay operation is outside this core contract. The runtime supplies explicit lifecycle and persistence tools; application state, workflows, authentication and OS isolation remain with their respective owners.

## Supported APIs and compatibility

The root `serve_runner.__all__` exports form the supported Python surface: service/topology models, health and supervisor lifecycle, worker/listener/pool/systemd integration, resource observations, local IPC/control, deployment profiles and jobs/schedules. `tests/contracts/public-api-v1.json` records constructors, public methods/properties, dataclass field order/mutability, enums and coroutine boundaries. Source and isolated wheel/source tests compare this fixture. Private names, direct SQLite/internal queue mutation and private child bootstraps are outside the contract.

After the first stable release, compatible additions use minor releases and corrective changes use patch releases. Incompatible signatures, removals, persisted/wire formats and lifecycle meanings require a major release. Deprecations name a replacement and migration path in release notes and remain supported for at least two minor releases and six months, whichever is longer, before removal in a major release. Explicit security advisories may shorten the window for urgent restrictions. Updating a fixture requires compatibility review and does not substitute for behavioral evidence.

Strict TOML and version-one IPC/control parsers reject unknown fields. Deploy matched producers/consumers before sending new fields; additive fields are not automatically understood by older parsers. Queue schema identity/version and versioned schedule definitions must remain readable within a supported line. Unsupported schemas fail closed; migration requires a reviewed backup/compatibility plan and is never inferred by an older artifact. The console commands and exit statuses documented in [operations](operations.md) and [service topology](README.md) are supported interfaces; human-readable diagnostic wording is not a machine protocol.

## Platform and ownership matrix

| Surface | Qualified boundary |
| --- | --- |
| Interpreter/OS | CPython 3.14, Linux and macOS; later Python minors need their own evidence. Windows/alternate interpreters are not qualified. |
| Lifecycle | One owning loop; finite start/stop/restart/health policies. Custom async workers/probes/handlers must cooperate with cancellation. |
| Processes | POSIX groups, direct-child reaping and bounded TERM/KILL escalation. Detached descendants and supervisor SIGKILL need an enclosing OS/systemd owner. |
| Listeners | Parent-owned TCP/Unix and inherited descriptors; ownership flags/inode-safe path cleanup. Listener retention does not guarantee completion of every TCP attempt. |
| systemd | Linux only for a real manager; private notify/watchdog/activation wire tests on supported POSIX hosts. Generated units are parsed on Linux, not installed by qualification. |
| Resources | Per-process descriptor/CPU/file ceilings on Linux/macOS; address-space enforcement on Linux only. Observations label current-process/reaped-child scope, not per-tenant totals. |
| SQLite | Private single-host/local-filesystem WAL; one writer, short transactions, owning-thread connections and finite contention budgets. Platform SQLite/storage durability remains deployment-owned. |
| Adapters | Independent empty base runtime dependencies; ASGI/Function Sequence/application composition uses explicit pinned development adapters. |

## Operational guarantees and evidence

| Behavior | Contract | Regression/qualification |
| --- | --- | --- |
| Supervision | Dependency order, finite restart budget/backoff, startup cleanup and reverse stop. `started`/spawn is weaker than configured readiness. | `test_supervisor.py`, `test_health.py` |
| Pool replacement | New workers must pass declared health before retirement; failed warmup is removed. Partial timeout/cancellation requires inspecting actual state before retry. | worker/deployment/control suites; 100 completed read-only probes per async/process topology |
| IPC/control | Authentication before dispatch, finite frames/queues/deadlines and explicit overflow/fixed error codes. Queue acceptance is not durable processing; uncertain mutations are not retried automatically. | real Unix sockets/child processes, malformed/busy/cancellation tests |
| Jobs | Transactional claims, token/expiry fencing and at-least-once execution within attempt budgets. Queue fencing does not fence external effects. | competing-connection/real crash-window tests and optional workflow receipt |
| Scheduling | Persisted cursor plus submission commit atomically per schedule; explicit DST/missed-run/overlap policy. No exactly-once side-effect claim. | virtual-clock, restart/backup and worker suites |
| Recovery | Interrupted transactions roll back; artifact rollback keeps committed data; clean snapshot recovery reconciles leases and preserves schedule/idempotency records. | installed prior/candidate [restoration rehearsal](restoration.md) |
| Shutdown/resources | Configured cooperative deadlines and finite cleanup. Uninterruptible kernel work/blocking application code has no hard wall-clock guarantee. | crash/soak profile, reaping/descriptor/task/resource checks |

The crash profile checks 20 abrupt restart cycles and 60 seconds of post-recovery traffic for the stable qualification run. Its fixture gates include no running recorded worker generations, at most two extra tasks/eight extra descriptors when measurable, and 32 MiB peak-RSS growth. It separately enforces selected child ceilings and demonstrates the enclosing-owner boundary after supervisor death. These are measured finite fixture budgets, not production SLOs or evidence of indefinite uptime. The inherited-listener profile permits only its documented bounded pre-response retries for safe read-only probes; application clients own their retry/idempotency policy.

## Reproduce and review

```sh
uv run --locked python -W error -m unittest discover -s tests -p test_public_api.py -v
gh workflow run ci.yaml --ref test/RUN-14-stable-guarantees
gh workflow run reliability.yaml --ref test/RUN-14-stable-guarantees -f cycles=20 -f seconds=60
gh workflow run application.yaml --ref test/RUN-14-stable-guarantees
```

CI covers Linux/macOS source/installed contracts, portable installation, metadata/dependency checks, generated Linux profiles, ASGI handoff, optional durable workflow composition and installed restoration from explicit artifact hashes. The independent reliability and pinned Pretty Notebook topology workflows cover crash/soak, worker scaling, ingress, shared-state backup/restoration and prior-stack rollback. Retain run URLs/head SHAs, artifact identities and finite settings in the owning issue/PR. All required gates must pass before declaring a selected revision qualified; changed behavior invalidates its affected receipts. Passing source checks do not prove registry publication or deterministic byte-for-byte builds.

Keep deployment-specific migration, storage, secret, ingress and enclosing-manager evidence before production use. Follow [restoration](restoration.md) for upgrade/rollback; [SECURITY.md](../SECURITY.md) defines private reporting and the security support line. No package upload, infrastructure provisioning or production activation is performed by these qualification commands.
