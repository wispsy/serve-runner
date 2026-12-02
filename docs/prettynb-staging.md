# Pinned Pretty Notebook staging topology

The v0.4 profile composes installed wheels over a private staging fixture. It exercises real application workflows and stopped-state recovery without selecting a public deployment or publishing packages.

| Owner | Selected source and responsibilities |
| --- | --- |
| Pretty Notebook | `wispsy/prettynb@1661b61229f4347e4aee3f62bedcf12c80443654` (0.13.0): authentication, grants, SQLite, blobs, version signatures, writer locking and complete-state recovery |
| serve-asgi | `090869b2b43a1339f7a7dc4f48cafa36a6413e1b`: HTTP/ASGI, transport limits, inherited/Unix listeners, ingress trust and connection drain |
| serve-gateway | `0b510dc0d131990c782525bb4a01eac3996ad532`: optional authenticated transient cache hints, finite queues/deduplication and explicit reconciliation |
| serve-runner | Owning source under qualification: parent listener, process workers, current-process readiness, bounded scaling/replacement, IPC ownership and TERM/KILL/reaping |
| nginx | Qualification-only 1.30.8 source pinned by ASGI-08: loopback ingress into the retained parent listener |

The candidate environment installs the application and selected wheels without Gunicorn/Uvicorn. A separate environment retains the prior locked servers. The application remains unchanged. Its current HTTP clients and per-read revision signatures provide shared-state correctness; there is no browser SSE/WebSocket feature requiring a new messaging service. The IPC broker is an owned local object in the topology process, without mandatory external messaging infrastructure.

## Profile and verification

Build the three selected serving wheels, then run ASGI-08's `scripts/prepare_prettynb.py` with the pinned application source, selected `--serving-wheel` and explicit runner/gateway `--extra-wheel` values. Build its qualification nginx binary in a private temporary directory. Run:

```sh
"/tmp/prettynb-profile/candidate/bin/python" scripts/qualify_prettynb.py --manifest /tmp/prettynb-profile/manifest.json --asgi-source /path/to/qualified/serve-asgi --gateway-source /path/to/qualified/serve-gateway --nginx /tmp/qualification-ingress/nginx-1.30.8/objs/nginx --output reports/prettynb.json
```

The controller reserves a parent TCP listener, duplicates it for WorkerPool ownership and keeps the original for the retained-stack rollback. Four command workers receive selected descriptors and distinct protected IPC identities. Readiness requires a fresh per-worker heartbeat whose ready bit combines the application's started server and reconciled messaging. The IPC peer registry, worker/surge count and warmup/stop deadlines are finite. The gateway wrapper belongs only to this qualification profile; its cache-hint demonstration is limited to the fixture publication.

Actual application requests pass through loopback nginx. The fixture verifies bootstrap/login, publication, upload/download and inbox behavior, then proves that all four worker PIDs observe the same publication/search state. Eight concurrent writes using one current ETag produce one success and seven 412 conflicts. Requests continue during health-gated rolling replacement. Scale-down and a new four-worker pool retain state and the parent listener.

After all workers stop, the controller checks SQLite integrity/foreign keys, copies the complete stopped data root to a separate backup and restores another complete root, and verifies every file digest before reopening it. The restored application retains accounts, authenticated access, images, inbox, publication/inventory and cross-worker search visibility. Finally it stops replacement workers and IPC and serves that same restored state with the pinned prior Gunicorn/Uvicorn stack. Every owned candidate PID is checked for reaping. The receipt excludes credentials, document contents, database bytes and private logs.

Linux/macOS `application.yaml` builds the selected wheels, repeats this topology and retains the sanitized source/artifact receipt. Source/distribution checks and the independent ASGI worker profile remain in normal CI. The profile is bounded integration qualification, not sustained load/soak or an assertion about production failure recovery; RUN-08 owns crash/resource qualification.

## Operator staging and rollback plan

Prepare a separate candidate environment and a complete version-matched stopped-site backup using Pretty Notebook's recovery guidance. Restore into a new protected staging root; do not point qualification at production data. Preserve the existing environment and ingress configuration. Use fresh staging-only environment secrets and distinct private IPC worker credentials, supplied by protected runtime files or the environment owner. Restrict both the Unix runtime directory and ingress exposure explicitly.

Select the pinned library/application artifacts and record their hashes. Start the application workers under the actual host owner, retain the parent listener across replacements, and validate application readiness plus authoritative state rather than shared-port connectivity alone. Rehearse authentication, conditional writes, every-worker reads, uploads/downloads, restart/drain and complete stopped-state restoration before changing ingress selection.

For the same application revision, drain and stop replacement workers before selecting the retained server/messaging profile, as rehearsed here. For an application/schema downgrade, restore one complete version-matched stopped backup to a new root. The gateway's native-signature fallback remains available even without event hints. Do not merge partial data trees or infer persistence from an event acknowledgement. systemd/OS owns enclosing service management and isolation; certificate/public ingress operations, actual deployment and publication require their separate authorization.
