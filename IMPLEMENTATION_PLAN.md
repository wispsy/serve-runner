# Serving Infrastructure implementation plan

Planning baseline: 2026-12-01. [GitHub Project 32](https://github.com/orgs/wispsy/projects/32) and the linked issues are the current development queue. This coordinated plan is carried in all three repositories; changes to shared architecture and task scope should be reflected in each copy. Issue and pull request history own delivery status and verification receipts.

## Purpose and independence

Build independent, interoperable application serving, service execution and communication libraries. The target is zero mandatory third-party Python runtime packages outside Wispsy and zero mandatory external application infrastructure services. The initial packages use only the Python standard library and require Python >=3.14, preserving their original project configuration. CPython, the OS, OpenSSL, SQLite, browsers, DNS and certificate infrastructure remain platform dependencies. External development and qualification tools are permitted without becoming runtime requirements.

Each library must work outside Wispsy. Pretty Notebook is the first integration application, not the owner of general-purpose runtime contracts. No mandatory dependency between the three packages is necessary for their standalone APIs. Integrations use explicit adapters and injected callables; circular dependencies are prohibited. Do not extract a shared protocol repository until concrete implementations demonstrate reusable behavior and conformance tests.

## Ownership

| Package | Owns | Excludes |
| --- | --- | --- |
| serve-asgi | ASGI 3 application execution; HTTP/WebSocket framing and handshakes; sockets, TLS, transport backpressure and connection draining | Process supervision; application routing/authentication; session and message policy; durable state |
| serve-runner | Service lifecycle, subprocess supervision, worker pools, listener ownership/handoff, local IPC, scheduling, job execution and recovery | HTTP/WebSocket codecs; application workflows; database/cache semantics; OS isolation |
| serve-gateway | Transport-independent peers, sessions, connections, channels, subscriptions, discovery, relaying and message distribution | WebSocket framing/ping/pong; process management; application auth policy; durable application persistence |

```mermaid
flowchart LR
  Client[HTTP and WebSocket clients] --> ASGI[serve-asgi]
  ASGI --> App[ASGI application]
  App --> Gateway[serve-gateway]
  Gateway <--> IPC[Local IPC adapter]
  IPC <--> Worker[Other application workers]
  Runner[serve-runner] -. supervises .-> ASGI
  Runner -. supervises .-> Worker
  App --> State[Application-owned persistent state]
```

WebSocket protocol events belong to the server; connection registration, presence, sessions and pub/sub belong to the gateway. A gateway may run on any conforming ASGI server. systemd owns overall service management and OS isolation; runner integrates with socket activation/readiness/watchdog rather than duplicating them. function-sequence owns workflow definition; runner owns execution, leases and recovery. backpack-store/application adapters own persistent data and versioning; gateway events distribute invalidations and runner IPC transports them.

## Contracts before expansion

- Configuration uses typed immutable dataclasses and a deliberately documented TOML subset. Reject unknown keys, invalid types, non-finite timeouts and unbounded budgets. New configuration surfaces need explicit precedence and secret-redaction rules.
- All queues, messages, connections, registrations, retries and deadlines have finite budgets. Define overflow as rejection, bounded wait or eviction before implementing a feature; never silently create an unbounded buffer.
- ASGI is a single async callable `(scope, receive, send)`. Lifespan and application requests execute on the same event loop. Per-request state is a shallow copy of lifespan state. Unsupported lifespan in auto mode differs from an explicit startup.failed event.
- Services have explicit pending, starting, running, stopping, stopped, exited and failed states. Startup follows dependency order and shutdown reverses it. Process-spawn readiness is explicitly weaker than application health until RUN-04.
- A peer is an identity, a session is a logical interaction, and a connection is one active link. Reconnection/resumption requires explicit policy; the initial in-memory gateway is ephemeral and process-local.
- IPC and gateway delivery guarantees state ordering, duplicates, overflow and disconnection behavior. Durable jobs are at-least-once with leases/idempotency; do not claim exactly-once side effects.
- Logging uses Python logging; counters/gauges/histograms and tracing use injected, interoperable hooks. Request/session/job/correlation IDs and liveness/readiness are distinct. Never log credentials or opaque authentication tokens.
- Listener and process ownership include cleanup responsibilities. Cancellation and partial startup failure must release tasks, subprocesses, sockets and registry entries. Draining has a deadline followed by cancellation or process termination.
- Initial runtime support is Linux and macOS, CPython 3.14+. Windows support requires an explicit qualification task before it is advertised. POSIX signals, process groups and Unix sockets need documented capability checks.
- HTTP/2 and HTTP/3 are later optional decisions: ingress may terminate them and speak HTTP/1.1 to the application. Cryptography uses ssl and reviewed platform/protocol implementations.

## Milestones and release gates

Versions describe coordinated development gates, not mandatory simultaneous releases. Each repository releases independently; empty later milestones may reflect work owned by another package. A version label in pyproject.toml is not evidence of a published release. No dates are promised before qualification evidence exists.

| Milestone | Acceptance gate |
| --- | --- |
| v0.1 | Contracts and foundations: bounded, minimal runnable implementations; no production claim. |
| v0.2 | Core implementation: complete HTTP/1.1, WebSocket adapters and supervised recovery. |
| v0.3 | Operational composition: worker pools, IPC, sessions and graceful draining. |
| v0.4 | Pretty Notebook integration: staging profile, shared-state correctness and rollback. |
| v0.5 | Production hardening: conformance, security, crash recovery, load and soak evidence. |
| v0.6 | Independent operations: durable jobs, deployment profiles, diagnostics and restoration. |
| v0.7 | Extended connectivity: peer discovery and browser WebRTC signaling. |
| v0.8 | First-party relay: authenticated STUN/TURN implementation and qualified fallback. |
| v0.9 | Optional native endpoints: explicit dependency decision and interoperability qualification. |
| v1.0 | Stable platform: published guarantees, compatibility policy and reproducible qualification. |

The v0.1 deliverables are validated ASGI/lifespan contracts plus a bounded one-request HTTP development server; validated service topology plus a bounded subprocess supervisor; and bounded in-memory messaging with distinct peer/session/connection identities. It is not a production-readiness claim. The three v0.1 qualification issues gate developer release review. Full HTTP/1.1 streaming/persistence, WebSockets and application health recovery belong to v0.2.

At v0.4, actual Pretty Notebook behavior must work in a controlled staging profile without mandatory Uvicorn, Gunicorn or external messaging infrastructure. Inspect the application and its dependency graph at implementation time. Prove cross-worker state visibility, version tracking, concurrent writes, authentication, restart and rollback. Existing deployment remains available until the replacement is verified. Production deployment is a separate operation.

v0.7 adds browser-native signaling. The v0.8 track selected on 2026-12-02 implements an optional first-party STUN/TURN service using standard-library/platform cryptography, then qualifies authenticated UDP relay and TCP/TLS fallback. The v0.9 track evaluates an existing reviewed DTLS binding or a narrow native wrapper around platform OpenSSL before any optional native data endpoint is selected. Media has a separate needs-driven decision. These optional connectivity tracks do not block stable core serving, supervision or messaging APIs.

## First stable package release

The completed core and optional-connectivity gates form the 1.0.0 release target selected on 2026-12-03. Each repository tracks its reviewed source, CI, Trusted Publishing run and registry verification in its release task: [serve-asgi REL-01](https://github.com/wispsy/serve-asgi/issues/29), [serve-runner REL-01](https://github.com/wispsy/serve-runner/issues/34), and [serve-gateway REL-01](https://github.com/wispsy/serve-gateway/issues/46). The earlier 0.1.0 labels identify unpublished development baselines. Native endpoint implementation remains deferred under the recorded feasibility decision; publication does not provision or deploy services.

## Testing and evidence

| Layer | Required evidence and placement |
| --- | --- |
| Contracts | tests/ unittest cases for validation, topology/state machines, event ordering, identities and resource budgets |
| Runtime | Real loopback sockets/subprocesses, cancellation, partial startup, slow peers, queue overflow, cleanup and bounded shutdown |
| Protocol | RFC 9110/9112 vectors, ASGI 3 and lifespan events, RFC 6455 frames, Autobahn reports and differential tests against established servers |
| Security | Request smuggling/splitting, trusted proxy spoofing, slowloris, oversized/malformed frames/envelopes, authorization/replay and IPC permissions |
| Composition | Actual installed Pretty Notebook; multiple workers/connections; state invalidation; artifact upgrades and rollback |
| Reliability | Worker/supervisor death, descriptor/task/memory trends, bounded retries, leases, interrupted jobs and restored state |
| Performance | Defined workload/hardware, startup/idle memory, memory per connection, throughput, p95/p99, queue depth and shutdown duration |
| Packaging | Fresh wheel and source installations, dependency metadata, console scripts and independent runnable API smokes |
| Portability | Linux/macOS CI on supported CPython; capability-specific tests for POSIX behavior |

Ordinary pull requests run the smallest affected checks locally plus the relevant suite, then Linux/macOS CI. Build and install both distributions for packaging changes. Security corpora, Autobahn, fuzzing, load, crash, soak and application qualification grow with their owning tasks and run in scheduled/manual workflows where expensive. Keep raw evidence and immutable source/artifact identifiers in issues/PRs. Do not infer conformance from a handful of development-server tests.

## Repository layout and automation

Each repository contains src/<package>/, tests/, docs/, scripts/, README.md, IMPLEMENTATION_PLAN.md, pyproject.toml, uv.lock, LICENSE, .github/workflows/ci.yaml and .github/workflows/release.yaml. docs/ owns public contracts, examples, support limits, testing and operator guidance. New behavior ships with its focused tests and relevant documentation.

CI uses locked uv environments, treats compilation warnings as errors, runs unittest discovery, builds wheel/source distributions, and tests installed API/CLI behavior in fresh isolated environments. The original uv_build backend range is preserved. No new runtime dependency is added for implementation convenience.

release.yaml runs only for a published GitHub release, checks that the tag is exactly v<package-version> and belongs to main, reruns relevant verification, builds and validates both artifacts, and passes those artifacts to a separate publish job. Only that job has id-token: write and uses environment pypi plus PyPA Trusted Publishing. Each repository's pypi environment permits v* tags. There are no API tokens in workflow files. The PyPI publisher configuration must match wispsy/<repository>, release.yaml and pypi; the first authorized publication verifies that identity through OIDC. Release tasks retain publication and registry receipts separately from implementation qualification. Production deployment requires separate authorization.

## First delivery batch

1. ASGI-01: shared plan, package/CI/release foundations, ASGI/config/import/lifespan APIs.
2. RUN-01: shared plan, package/CI/release foundations, typed service topology and validate CLI.
3. GW-01: shared plan, package/CI/release foundations, bounded in-memory pub/sub and demo.
4. ASGI-02: minimal bounded HTTP server, real-socket tests and support-limit documentation.
5. RUN-02: bounded subprocess supervision, real-process tests and start CLI.

These are five focused PRs. Independent foundations target main; dependent runtime tasks may stack on their corresponding foundation branch. Merge a passing child into its parent before squash-merging that parent into main, following the chosen stack workflow. Preserve issue closure and verification evidence for each task, remove completed branches after reconciliation, update the Project, and smoke final main. Stop at the initial release qualification gate rather than publishing automatically.

## Task registry

Acceptance and verification are included here for a complete baseline; linked issues own subsequent scope changes, status and implementation receipts. Native GitHub dependency links mirror the prerequisites below. First-party relay implementation and a subsequent native data-endpoint feasibility spike were selected on 2026-12-02; linked issue status owns current progress and prerequisites.

### serve-asgi

#### [ASGI-01: Establish ASGI contracts, configuration and package foundations](https://github.com/wispsy/serve-asgi/issues/1)

Milestone: **v0.1**. Prerequisites: None.

- Publish the shared roadmap, architecture boundaries, support policy and development/release guides.
- Provide typed ASGI callables, validated immutable server configuration, explicit import loading and bounded lifespan handling.
- Add unittest discovery, wheel/source build verification, Linux/macOS CI and release.yaml with the pypi environment and job-scoped OIDC; keep runtime dependencies empty.

Verification: Configuration boundaries, application import failures, lifespan success/failure/unsupported/timeout/cancellation, clean installed artifacts and CLI help.

#### [ASGI-02: Run a bounded HTTP development server over TCP](https://github.com/wispsy/serve-asgi/issues/2)

Milestone: **v0.1**. Prerequisites: [ASGI-01](https://github.com/wispsy/serve-asgi/issues/1).

- Expose Server.serve(), shutdown() and run() with a loopback default and an importable example application.
- Accept an explicitly limited HTTP/1.1 profile: origin-form targets, one Host, bounded Content-Length requests, streamed close-delimited responses and one request per connection.
- Reject ambiguous framing and unsupported transfer codings, upgrades and expectations before invoking applications; bound connections, headers, bodies and timeouts.
- Propagate lifespan state per request; enforce response event order, disconnect errors and bounded shutdown cancellation. Document every unsupported protocol feature.

Verification: Real loopback HTTP, fragmented input, malformed framing, streaming/HEAD/empty responses, app failures, slow clients, concurrency limits and graceful shutdown.

#### [ASGI-03: Qualify the initial ASGI developer release](https://github.com/wispsy/serve-asgi/issues/3)

Milestone: **v0.1**. Prerequisites: [ASGI-02](https://github.com/wispsy/serve-asgi/issues/2).

- Exercise documented examples from independently installed wheel and source distribution.
- Record the limited HTTP profile against an established server and distinguish rejected features from supported behavior.
- Review public APIs, release notes, package metadata and rollback/install instructions; publish only after separate release authorization.

Verification: Installed artifacts on Linux/macOS; reproducible compatibility transcript and explicit v0.1 release checklist.

#### [ASGI-04: Implement complete HTTP/1.1 framing and streaming](https://github.com/wispsy/serve-asgi/issues/4)

Milestone: **v0.2**. Prerequisites: [ASGI-03](https://github.com/wispsy/serve-asgi/issues/3).

- Implement incremental request streams, chunk decoding and bounded trailers, keep-alive, pipelining order, expectations, target forms and response length rules.
- Define disconnect and response cancellation semantics; stream files and SSE without buffering entire payloads.
- Maintain RFC 9110/9112 acceptance and rejection vectors, including proxy framing mismatches.

Verification: Wire-level fragmented/chunked/pipelined requests, request smuggling corpus, slow readers/writers, SSE and large-file memory checks; differential profile.

#### [ASGI-05: Implement WebSocket protocol and ASGI events](https://github.com/wispsy/serve-asgi/issues/5)

Milestone: **v0.2**. Prerequisites: [ASGI-03](https://github.com/wispsy/serve-asgi/issues/3).

- Implement RFC 6455 handshake, masking, fragmentation, ping/pong, UTF-8, close codes and bounded messages.
- Map ASGI WebSocket connect/accept/receive/send/disconnect events and denial behavior; exclude application sessions and routing.
- Declare supported ASGI HTTP/WebSocket sub-specification and extensions accurately.

Verification: Autobahn client/server compliance profile, malformed frames, fragmented Unicode, close races, application cancellation and queue bounds.

#### [ASGI-06: Support Unix and inherited sockets, TLS and proxy trust](https://github.com/wispsy/serve-asgi/issues/6)

Milestone: **v0.3**. Prerequisites: [ASGI-04](https://github.com/wispsy/serve-asgi/issues/4).

- Support TCP, Unix sockets and inherited socket descriptors through injected listeners; document ownership and cleanup.
- Use ssl.SSLContext for TLS, never custom cryptography; accept proxy headers only from explicitly trusted peers.
- Test socket activation composition with serve-runner without importing it as a mandatory dependency.

Verification: Unix permissions/cleanup, inherited descriptors, TLS handshake failures, trusted/untrusted proxy spoofing and listener ownership.

#### [ASGI-07: Complete connection budgets, flow control and graceful draining](https://github.com/wispsy/serve-asgi/issues/7)

Milestone: **v0.3**. Prerequisites: [ASGI-04](https://github.com/wispsy/serve-asgi/issues/4), [ASGI-05](https://github.com/wispsy/serve-asgi/issues/5).

- Enforce per-connection and global budgets, header/body/idle/write timeouts and bounded buffering.
- Stop accepting, drain HTTP and WebSocket workloads, then cancel within configured deadlines.
- Expose structured logging hooks, connection/request correlation and liveness/readiness separately.

Verification: Saturation, slowloris and slow-reader workloads; timeout and cancellation races; bounded memory, task and descriptor counts.

#### [ASGI-08: Qualify the Pretty Notebook ASGI staging profile](https://github.com/wispsy/serve-asgi/issues/8)

Milestone: **v0.4**. Prerequisites: [ASGI-06](https://github.com/wispsy/serve-asgi/issues/6), [ASGI-07](https://github.com/wispsy/serve-asgi/issues/7), [RUN-05](https://github.com/wispsy/serve-runner/issues/5), [GW-02](https://github.com/wispsy/serve-gateway/issues/2).

- Inventory the current Pretty Notebook ASGI application and dependencies at implementation time.
- Exercise actual authentication, errors, uploads/downloads, SSE and WebSockets where used; retain the prior server rollback path.
- Produce source/artifact evidence and a staging deployment plan; production deployment requires separate authorization.

Verification: Installed application integration, nginx ingress, Unix/inherited listeners, process restart and previous-stack rollback rehearsal.

#### [ASGI-09: Establish protocol, fuzz and security qualification](https://github.com/wispsy/serve-asgi/issues/9)

Milestone: **v0.5**. Prerequisites: [ASGI-08](https://github.com/wispsy/serve-asgi/issues/8).

- Automate HTTP/ASGI/WebSocket conformance and differential testing with reproducible corpora.
- Cover smuggling, response splitting, proxy trust, malformed frames, cancellation and resource exhaustion.
- Add scheduled/manual qualification workflows and retain reports; keep ordinary PR checks focused.

Verification: Seeded fuzz regressions, Autobahn reports, ingress/backend agreement and documented security regression gates.

#### [ASGI-10: Measure sustained server reliability and performance](https://github.com/wispsy/serve-asgi/issues/10)

Milestone: **v0.5**. Prerequisites: [ASGI-09](https://github.com/wispsy/serve-asgi/issues/9).

- Define workload/hardware, startup latency, throughput, p95/p99, memory per connection, idle memory and shutdown duration.
- Run load and extended soak profiles for HTTP, SSE and WebSockets; publish task/descriptor/memory trends and budgets.
- Treat predictable resource usage and correctness as gates, not headline throughput.

Verification: Repeatable load/soak commands with baselines, thresholds and failure artifacts.

#### [ASGI-11: Finish server configuration, diagnostics and operator guides](https://github.com/wispsy/serve-asgi/issues/11)

Milestone: **v0.6**. Prerequisites: [ASGI-10](https://github.com/wispsy/serve-asgi/issues/10).

- Provide typed TOML/CLI configuration, interoperable metrics/tracing hooks and redacted structured logs.
- Document certificates, trust boundaries, capacity, timeout tuning, upgrades and incident diagnostics.
- Keep routing, authentication policy, process supervision and durable state outside this package.

Verification: Configuration precedence, invalid inputs, secret redaction and operator runbook exercises.

#### [ASGI-12: Qualify stable ASGI APIs and operational guarantees](https://github.com/wispsy/serve-asgi/issues/12)

Milestone: **v1.0**. Prerequisites: [ASGI-11](https://github.com/wispsy/serve-asgi/issues/11), [RUN-14](https://github.com/wispsy/serve-runner/issues/14), [GW-13](https://github.com/wispsy/serve-gateway/issues/13).

- Freeze supported APIs, protocol versions, compatibility/deprecation policy and Linux/macOS platform matrix.
- Re-run the release qualification matrix and publish documented limits, security reporting and reproducible artifacts.
- HTTP/2/3 remain optional future decisions; they are not prerequisites while ingress terminates them.

Verification: Signed-off conformance, security, load, soak, installation, integration and rollback evidence; separate publication authorization.

### serve-runner

#### [RUN-01: Establish service contracts, topology and package foundations](https://github.com/wispsy/serve-runner/issues/1)

Milestone: **v0.1**. Prerequisites: None.

- Publish the shared roadmap, runtime boundaries, support policy and development/release guides.
- Define Service, ServiceState, RestartPolicy and Manager with validated argument vectors, finite budgets and dependency ordering; reject missing/cyclic dependencies.
- Parse a small documented serve.toml profile and provide a validate CLI.
- Add unittest, artifact verification, Linux/macOS CI and release.yaml with pypi/OIDC; keep runtime dependencies empty.

Verification: State transitions, topology order/cycles/missing services, typed TOML errors, CLI status codes and clean installed artifacts.

#### [RUN-02: Supervise bounded subprocess services](https://github.com/wispsy/serve-runner/issues/2)

Milestone: **v0.1**. Prerequisites: [RUN-01](https://github.com/wispsy/serve-runner/issues/1).

- Launch argument vectors without a shell; track process state and exit status per service.
- Implement never/on-failure/always restart policies, finite restart budgets and capped backoff; readiness initially means process spawned, not application healthy.
- Start in dependency order and stop in reverse order; terminate, wait, kill and reap on cancellation or startup failure.
- Provide start CLI signal handling and a bounded one-shot example; document POSIX process-group cleanup and platform limits.

Verification: Real subprocess success/failure/restart exhaustion, ordered startup, cancellation, partial-start cleanup, shutdown timeout and process reaping.

#### [RUN-03: Qualify the initial runner developer release](https://github.com/wispsy/serve-runner/issues/3)

Milestone: **v0.1**. Prerequisites: [RUN-02](https://github.com/wispsy/serve-runner/issues/2).

- Run the documented service topology from wheel and source installations on Linux/macOS.
- Record signal behavior, reaping, environment inheritance, process-spawn readiness and restart-limit guarantees.
- Review release notes and public interfaces; keep publication separately authorized.

Verification: Installed subprocess lifecycle fixtures, CLI failures and explicit v0.1 release checklist.

#### [RUN-04: Add health checks, heartbeats and recovery policies](https://github.com/wispsy/serve-runner/issues/4)

Milestone: **v0.2**. Prerequisites: [RUN-03](https://github.com/wispsy/serve-runner/issues/3).

- Distinguish liveness, readiness and progress with deadlines and injectable HealthCheck strategies.
- Add worker heartbeat loss, startup grace and restart stability windows, jitter and operator-visible failure reasons.
- Dependency readiness gates must use health evidence; never equate spawning with application readiness.

Verification: Unhealthy/alive and healthy/unready cases, stale heartbeat, restart storms, flapping and dependency failure propagation.

#### [RUN-05: Implement worker pools and listener handoff](https://github.com/wispsy/serve-runner/issues/5)

Milestone: **v0.3**. Prerequisites: [RUN-04](https://github.com/wispsy/serve-runner/issues/4), [ASGI-06](https://github.com/wispsy/serve-asgi/issues/6).

- Define Worker and WorkerPool interfaces for ASGI, async and command workloads.
- Own listener descriptors once, pass them to workers, scale pools and roll replacements without dropping the listener.
- Integrate systemd LISTEN_PID/LISTEN_FDS, readiness notification and watchdog where supported; document POSIX-only mechanisms.

Verification: Actual inherited socket traffic, pool scaling, rolling replacement, failed warmup rollback and descriptor/orphan cleanup.

#### [RUN-06: Provide bounded authenticated local IPC](https://github.com/wispsy/serve-runner/issues/6)

Milestone: **v0.3**. Prerequisites: [RUN-04](https://github.com/wispsy/serve-runner/issues/4).

- Implement versioned local IPC envelopes, endpoint ownership/permissions, peer identity and bounded queues.
- Define ordering, delivery, cancellation, overflow and restart semantics; avoid claims of durable or exactly-once delivery.
- Provide gateway adapters through explicit integration seams, with no circular dependencies.

Verification: Multi-process delivery, unauthorized access, peer death, malformed/oversized messages, queue saturation and reconnect semantics.

#### [RUN-07: Compose and verify the Pretty Notebook staging topology](https://github.com/wispsy/serve-runner/issues/7)

Milestone: **v0.4**. Prerequisites: [RUN-05](https://github.com/wispsy/serve-runner/issues/5), [RUN-06](https://github.com/wispsy/serve-runner/issues/6), [ASGI-08](https://github.com/wispsy/serve-asgi/issues/8), [GW-06](https://github.com/wispsy/serve-gateway/issues/6).

- Create a pinned staging profile that operates without mandatory Uvicorn, Gunicorn or external messaging infrastructure.
- Prove cross-worker invalidation/version tracking and concurrent-write coordination through the application persistence owner.
- Separate serving, supervision, messaging, auth and durable state ownership; retain a tested prior deployment profile.
- Document staging commands and rollback; do not deploy production without separate authorization.

Verification: Actual installed Pretty Notebook workflow across multiple workers, restart/drain, shared-state visibility, backup restore and rollback rehearsal.

#### [RUN-08: Qualify crash recovery, resource policy and orphan cleanup](https://github.com/wispsy/serve-runner/issues/8)

Milestone: **v0.5**. Prerequisites: [RUN-07](https://github.com/wispsy/serve-runner/issues/7).

- Define ResourcePolicy, resource accounting and platform-specific enforcement; defer OS isolation to systemd/OS.
- Exercise worker and supervisor death, signal races, dependency failures and descriptor exhaustion.
- Add scheduled crash/load/soak profiles with reproducible receipts and leak budgets.

Verification: Supervisor termination, descendant cleanup, repeated restarts, resource exhaustion and sustained topology recovery.

#### [RUN-09: Implement durable jobs, leases and recovery](https://github.com/wispsy/serve-runner/issues/9)

Milestone: **v0.6**. Prerequisites: [RUN-08](https://github.com/wispsy/serve-runner/issues/8).

- Define Job and a replaceable persistent queue, initially single-host SQLite with safe transactions.
- Specify at-least-once execution, leases, retries, idempotency keys, cancellation, checkpoints and crash reconciliation.
- Keep workflow definitions caller-owned; provide an optional function-sequence seam without making it mandatory.

Verification: Death before/after claim and side effect, lease expiry, duplicate attempts, cancellation, retry exhaustion and database restart/backup.

#### [RUN-10: Add scheduled workers and deterministic job policies](https://github.com/wispsy/serve-runner/issues/10)

Milestone: **v0.6**. Prerequisites: [RUN-09](https://github.com/wispsy/serve-runner/issues/9).

- Implement scheduled/queue/process/async worker adapters and declared concurrency limits.
- Specify timezone, DST, missed-run, overlap and clock-adjustment behavior before accepting recurring schedules.
- Allow applications to coordinate checkpointing and idempotent work without embedding workflow semantics.

Verification: Virtual-clock scheduling, DST transitions, restart catch-up, overlap limits, cancellation and persisted recovery.

#### [RUN-11: Build deployment profiles and operational controls](https://github.com/wispsy/serve-runner/issues/11)

Milestone: **v0.6**. Prerequisites: [RUN-08](https://github.com/wispsy/serve-runner/issues/8).

- Add status/inspect/scale/reload/logs/stop and generate systemd/nginx/doctor interfaces through authenticated local control.
- Specify TOML precedence, protected runtime directories, secret references and redacted logging.
- Generate reviewable configuration and reproducible installation instructions; external changes remain explicit operator actions.

Verification: Control authorization, concurrent operations, configuration validation, generated profile checks and signal/socket activation.

#### [RUN-12: Verify backup, restoration and deployment rollback](https://github.com/wispsy/serve-runner/issues/12)

Milestone: **v0.6**. Prerequisites: [RUN-09](https://github.com/wispsy/serve-runner/issues/9), [RUN-10](https://github.com/wispsy/serve-runner/issues/10), [RUN-11](https://github.com/wispsy/serve-runner/issues/11).

- Publish recoverable deployment profiles and database/state backup boundaries.
- Rehearse interrupted upgrades, artifact rollback, restoration and lease reconciliation.
- Document SQLite WAL single-writer/local-filesystem constraints and persistence adapter ownership.

Verification: Restore into a clean environment, interrupted migration/upgrade and rollback preserving application data and job invariants.

#### [RUN-13: Operate optional signaling and relay services](https://github.com/wispsy/serve-runner/issues/13)

Milestone: **v0.7**. Prerequisites: [RUN-12](https://github.com/wispsy/serve-runner/issues/12), [GW-10](https://github.com/wispsy/serve-gateway/issues/10).

- Extend topology examples for gateway/signaling/relay workloads with independent scaling and health checks.
- Expose replaceable worker adapters and capability probes; do not embed WebRTC protocols in the supervisor.
- Record runtime and infrastructure opt-ins explicitly.

Verification: Partial connectivity service outages, independent restart/scaling and browser signaling topology smoke.

#### [RUN-14: Qualify stable service runtime guarantees](https://github.com/wispsy/serve-runner/issues/14)

Milestone: **v1.0**. Prerequisites: [RUN-12](https://github.com/wispsy/serve-runner/issues/12).

- Freeze lifecycle, configuration, IPC, worker and job APIs and the platform support matrix.
- Provide security reporting, compatibility policy and measured recovery/shutdown guarantees.
- Re-run portable installation, crash, soak, restoration and composition evidence before separately authorized publication.

Verification: Stable release qualification report with upgrade/rollback, orphan, resource, durable job and deployment receipts.

#### [RUN-15: Qualify first-party relay supervision and recovery](https://github.com/wispsy/serve-runner/issues/32)

Milestone: **v0.8**. Prerequisites: [GW-11D](https://github.com/wispsy/serve-gateway/issues/35), [GW-11E1](https://github.com/wispsy/serve-gateway/issues/41).

- Supervise the explicitly selected relay through existing command workers without a mandatory gateway dependency.
- Require protected current-PID readiness and fresh heartbeats; refuse stale receipts and retain independent signaling availability during bounded relay restart.
- Record installed Linux/macOS recovery evidence, socket/session loss boundaries and complete process/receipt cleanup.

Verification: Real relay crashes/restarts, independently available signaling, current-PID/fresh-heartbeat admission, UDP availability and owned process/receipt cleanup.

### serve-gateway

#### [GW-01: Establish bounded messaging primitives and package foundations](https://github.com/wispsy/serve-gateway/issues/1)

Milestone: **v0.1**. Prerequisites: None.

- Publish the shared roadmap, communication boundaries, support policy and development/release guides.
- Define Message, Peer, Session, Connection, Channel and transport/registry seams with distinct identities.
- Provide an in-memory Gateway with bounded registration/subscriptions/message queues, explicit overflow and cleanup behavior and a runnable demo.
- Add unittest, wheel/source verification, Linux/macOS CI and release.yaml with pypi/OIDC; keep runtime dependencies empty.

Verification: Pub/sub fan-out, connection/session distinction, invalid identities/payloads, byte/queue/registry bounds, disconnect cleanup and installed demo.

#### [GW-02: Adapt gateway messaging to ASGI WebSockets](https://github.com/wispsy/serve-gateway/issues/2)

Milestone: **v0.2**. Prerequisites: [GW-03](https://github.com/wispsy/serve-gateway/issues/3).

- Provide a standard ASGI application compatible with serve-asgi and an established alternative server.
- Define a versioned application message envelope, JSON/binary limits, serialized sends, cancellation and disconnect cleanup.
- Inject authentication/authorization and origin policies; protocol handshakes/framing remain server responsibilities.

Verification: ASGI event harness, real clients over two servers, oversized/malformed envelopes, denied access, slow consumers and shutdown.

#### [GW-03: Qualify the initial gateway developer release](https://github.com/wispsy/serve-gateway/issues/3)

Milestone: **v0.1**. Prerequisites: [GW-01](https://github.com/wispsy/serve-gateway/issues/1).

- Exercise documented in-memory messaging and transport replacement from wheel and source installations.
- Record process-local, ephemeral, bounded and non-durable delivery guarantees and explicit session lifetime.
- Review public API and release notes; keep publication separately authorized.

Verification: Independent installed demos, overflow/isolation cases, CLI failures and explicit v0.1 release checklist.

#### [GW-04: Implement session resumption, presence and channel policies](https://github.com/wispsy/serve-gateway/issues/4)

Milestone: **v0.3**. Prerequisites: [GW-02](https://github.com/wispsy/serve-gateway/issues/2).

- Separate transport connections from resumable sessions and identifiable peers, with TTL and eviction budgets.
- Define resumption credentials/rotation via injected policy, replay window, sequence IDs and presence semantics.
- Specify subscription lifetime, authorization revocation and offline/slow consumer behavior.

Verification: Concurrent devices, reconnect/replay/expiry, revoked access, duplicate/out-of-order messages and bounded presence/subscriptions.

#### [GW-05: Distribute messages through runner IPC adapters](https://github.com/wispsy/serve-gateway/issues/5)

Milestone: **v0.3**. Prerequisites: [GW-04](https://github.com/wispsy/serve-gateway/issues/4), [RUN-06](https://github.com/wispsy/serve-runner/issues/6).

- Adapt bounded local runner IPC to gateway publish/subscribe without a mandatory dependency.
- Specify cross-worker ordering, deduplication, overflow and transient delivery guarantees.
- Keep durable application state in backpack-store/application adapters; events trigger version-aware invalidation.

Verification: Actual multi-process pub/sub, worker death/rejoin, duplicate events, invalidation, unauthorized endpoints and saturation.

#### [GW-06: Verify Pretty Notebook realtime and shared-state integration](https://github.com/wispsy/serve-gateway/issues/6)

Milestone: **v0.4**. Prerequisites: [GW-05](https://github.com/wispsy/serve-gateway/issues/5), [ASGI-08](https://github.com/wispsy/serve-asgi/issues/8).

- Inventory actual Pretty Notebook realtime and invalidation needs before adding application-specific adapters.
- Verify live operations across multiple connections/workers and reconnection without losing persisted edits.
- Provide a staging profile and prior messaging rollback; leave authentication and persistence policies application-owned.

Verification: Actual application clients, concurrent edits/version conflicts, worker restart, missed event reconciliation and rollback.

#### [GW-07: Qualify gateway security and abuse limits](https://github.com/wispsy/serve-gateway/issues/7)

Milestone: **v0.5**. Prerequisites: [GW-06](https://github.com/wispsy/serve-gateway/issues/6).

- Threat-model peer discovery, unauthorized subscriptions, replay, origin trust and signaling abuse.
- Enforce per-principal rates/quotas through injectable policies and redact credentials from diagnostics.
- Fuzz envelopes and exercise identity/authorization changes during active sessions.

Verification: Cross-principal isolation, forged/replayed messages, rate/queue exhaustion, reconnect storms and malformed inputs.

#### [GW-08: Measure messaging load and sustained resource bounds](https://github.com/wispsy/serve-gateway/issues/8)

Milestone: **v0.5**. Prerequisites: [GW-07](https://github.com/wispsy/serve-gateway/issues/7).

- Record fan-out latency, queue depth, memory per peer/session, recovery and shutdown budgets.
- Exercise slow consumers, reconnect storms, large channels and cross-worker distribution over extended runs.
- Retain scheduled/manual load and soak reports.

Verification: Reproducible mixed-workload benchmarks with memory/task/descriptor trends and declared thresholds.

#### [GW-09: Finish gateway configuration, diagnostics and recovery guides](https://github.com/wispsy/serve-gateway/issues/9)

Milestone: **v0.6**. Prerequisites: [GW-08](https://github.com/wispsy/serve-gateway/issues/8).

- Provide typed configuration, metrics/log/tracing hooks and separate liveness/readiness.
- Document channel/session policy, capacity, failure and restoration behavior with optional adapters.
- Demonstrate standalone use on an alternative ASGI server and operational composition without circular imports.

Verification: Redacted diagnostics, configuration boundaries, adapter failure, recovery exercises and installed interoperability.

#### [GW-10: Add peer discovery and browser WebRTC signaling](https://github.com/wispsy/serve-gateway/issues/10)

Milestone: **v0.7**. Prerequisites: [GW-09](https://github.com/wispsy/serve-gateway/issues/9).

- Define authorized peer discovery and signaling envelopes for browser-native offer/answer/ICE exchange.
- Use gateway channels for signaling; direct data traffic may bypass ingress and gateway.
- Bound negotiation state, expiration, replay and privacy; native WebRTC/media is outside this milestone.

Verification: Two real browsers, discovery authorization, negotiation timeout/retry and direct data-channel exchange.

#### [GW-11: Implement authenticated first-party STUN/TURN relaying](https://github.com/wispsy/serve-gateway/issues/11)

Milestone: **v0.8**. Prerequisites: [GW-10](https://github.com/wispsy/serve-gateway/issues/10), [RUN-13](https://github.com/wispsy/serve-runner/issues/13).

- Implement optional first-party STUN framing/integrity and a bounded Binding service, followed by authenticated TURN UDP allocations, permissions, channels and expiry.
- Add TCP/TLS client access to UDP relays; keep TCP relay endpoints, native DTLS/WebRTC and media separate. Use reviewed standard-library/platform cryptographic primitives, retaining empty base Python runtime dependencies.
- Define temporary credentials, account/port/packet/rate/bandwidth budgets, peer-address policy, listener ownership and health/recovery boundaries.
- Qualify real browsers and independent protocol clients against an explicit constrained-network/security/resource matrix before public deployment. Public infrastructure provisioning and package publication are separate operations.

Verification: Published STUN vectors, bounded parser/socket/security profiles, independent authenticated relay clients, real-browser direct/relay and UDP-blocked TCP/TLS fallback, credential expiry/replay, relay quotas and outage recovery. Record exact IPv4/IPv6/NAT/platform support; finite fixtures do not establish universal traversal.

First-party relay delivery tasks, in prerequisite order:

- [GW-11A](https://github.com/wispsy/serve-gateway/issues/32)
- [GW-11B](https://github.com/wispsy/serve-gateway/issues/33)
- [GW-11C](https://github.com/wispsy/serve-gateway/issues/34)
- [GW-11D](https://github.com/wispsy/serve-gateway/issues/35)
- [GW-11E](https://github.com/wispsy/serve-gateway/issues/36)
- [GW-11E1 private browser configuration/health](https://github.com/wispsy/serve-gateway/issues/41)
- [RUN-15 relay supervision/recovery](https://github.com/wispsy/serve-runner/issues/32)

The [relay qualification guide](https://github.com/wispsy/serve-gateway/blob/main/docs/relay-qualification.md) records exact browser, IPv4/IPv6, network, resource and recovery boundaries. Linked issues and retained CI receipts own current acceptance; configured URLs alone are not interoperability evidence.

#### [GW-12: Evaluate and qualify optional native WebRTC endpoints](https://github.com/wispsy/serve-gateway/issues/12)

Milestone: **v0.9**. Prerequisites: [GW-11](https://github.com/wispsy/serve-gateway/issues/11).

- Produce an explicit feasibility/dependency decision for native data channels, comparing existing DTLS bindings with a narrow optional native OpenSSL wrapper. A wrapper may be compiled C/C++/Rust; cryptography remains platform-owned. Qualify the selected bridge and document any remaining endpoint implementation or deferral.
- Keep native endpoints optional and isolated from base installation; reuse reviewed cryptographic/protocol implementations.
- Audio/video remains a separate needs-driven scope decision.

Verification: Approved endpoint interoperability and resource/security matrix, or documented deferral; base runtime remains independent.

The [native feasibility decision](https://github.com/wispsy/serve-gateway/blob/main/docs/native-endpoints.md) evaluates an existing DTLS binding before assuming a custom compiled wrapper. Its isolated probe does not add a project runtime dependency or implement ICE/SCTP/DCEP. Native endpoint implementation remains deferred pending an approved optional dependency set and finite data-only contract; media remains separate.

#### [GW-13: Qualify stable messaging guarantees and interoperability](https://github.com/wispsy/serve-gateway/issues/13)

Milestone: **v1.0**. Prerequisites: [GW-09](https://github.com/wispsy/serve-gateway/issues/9).

- Freeze core gateway/transport/session APIs with compatibility and deprecation policies.
- Publish ordering, delivery, security, overflow, recovery and operational guarantees backed by evidence.
- Optional WebRTC/relay work does not block core stability; release independently after authorization.

Verification: Multi-server, multi-process, security, load, soak, artifact and recovery reports plus stable release review.

## Operational independence checklist

- [ ] ASGI application serving and conformance evidence
- [ ] Worker supervision, IPC and cross-worker event distribution
- [ ] Local persistent state, version tracking and cache coordination
- [ ] Durable jobs, leases, scheduling, retries and cancellation
- [ ] Application-owned authentication and authorization
- [ ] Configuration, secrets, health, structured logging and metrics
- [ ] Reproducible installation and reviewed deployment profiles
- [ ] Backup, restoration, upgrade and rollback rehearsal
- [ ] Security, load, soak and failure qualification with measured limits

These are future acceptance gates, not an audit of current ecosystem implementations.

## Standards and references

- [ASGI 3](https://asgi.readthedocs.io/en/latest/specs/main.html), [HTTP/WebSocket messages](https://asgi.readthedocs.io/en/latest/specs/www.html), [lifespan 2.0](https://asgi.readthedocs.io/en/latest/specs/lifespan.html)
- [HTTP semantics RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html), [HTTP/1.1 RFC 9112](https://www.rfc-editor.org/rfc/rfc9112.html), [WebSocket RFC 6455](https://www.rfc-editor.org/rfc/rfc6455.html)
- [Autobahn Testsuite](https://autobahn-testsuite.readthedocs.io/en/latest/), [Uvicorn server behavior](https://www.uvicorn.org/server-behavior/)
- [SQLite WAL constraints](https://sqlite.org/wal.html), [systemd socket activation](https://www.freedesktop.org/software/systemd/man/latest/sd_listen_fds.html)
- [PyPI Trusted Publishing](https://docs.pypi.org/trusted-publishers/using-a-publisher/)
