# Backup, restoration and artifact rollback

Keep an approved wheel, its SHA-256, the matching explicit TOML profile and handler/application code for each deployment. Install candidates into a new isolated Python 3.14+ environment; validate and run `doctor` before directing workers to it. Retain the prior environment and profile until the rollback window closes. A profile generator does not install or activate a service. The application owns its schema migration plan, secrets provisioning and ingress switch.

## Backup boundary

`SQLiteJobQueue.backup(new_path)` uses SQLite's [online backup API](https://sqlite.org/backup.html) to create a consistent new database, including jobs, submission keys, opaque checkpoints, schedule definitions and cursors. It checks integrity and publishes a private completed file without overwriting a destination. It has a finite deadline. Do not copy just an open database file: committed data can still be in its WAL. Treat an error as a failed backup and inspect the destination before retrying; an error after publication can leave a completed destination.

SQLite WAL supports several readers and one writer at a time on a **single host and local filesystem**. Keep transactions short and monitor contention, storage and WAL growth. It is not a multi-host queue. The SQLite library and filesystem are platform dependencies; qualify their versions and durability behavior for the deployment. See the upstream [WAL constraints](https://sqlite.org/wal.html).

The queue snapshot is not an atomic backup of an application database, uploads, a Function Sequence checkpoint/lock or an external side effect. Persistence adapters and application owners must define those boundaries and the recovery point. For a coordinated stopped-state backup:

1. Stop scheduling and new work admission; drain or terminate workers through their finite stop budgets. Confirm old processes, handlers and external writers are stopped.
2. Record sanitized artifact/configuration/schema identities and the recovery point. Back up the queue through its API, then application databases and files through their owning APIs while writers remain stopped. Keep credentials separate and protected.
3. Verify each snapshot's integrity, hashes and permissions. Retain the whole coordinated set and rehearse its restoration. Reports contain counts and hashes, never opaque job data, resume tokens or secret contents.

## Interrupted upgrade and rollback

An interrupted SQLite transaction rolls back on reopening. A committed incompatible schema does not: this queue refuses unsupported schema identity/version rather than silently downgrading. Before migration, determine whether the previous artifact can read the resulting schema. An incompatible committed migration requires an explicit reverse migration or restoration of the coordinated backup set; changing a schema version number by hand is not recovery.

Stop the candidate and confirm its descendants are gone before reopening state with the retained artifact/profile. Artifact rollback preserves committed application data and queue changes made since backup; it does not reverse effects. Validate configuration, inspect state and readiness, reconcile authoritative application versions, and admit traffic only after the retained artifact is healthy. Keep ingress pointed at the last healthy deployment until that decision. Do not start old and new owners against a restored queue simultaneously.

## Clean restoration and lease reconciliation

Restore into a **new private directory** and isolated environment, leaving the original state for investigation. Place only complete snapshots at the new database paths with private ownership/permissions; never combine a snapshot with an old `-wal`/`-shm` pair. Restore application state and files from the matching coordinated recovery point before starting workers.

Open the queue using the intended artifact and limits. After independently confirming the former owners are stopped, allow their recorded leases to expire under a trustworthy wall clock and call `reconcile()`. Live restored leases remain protected until expiry. Expired cancelled work becomes cancelled; exhausted work fails; eligible work retains its checkpoint and consumes another attempt when claimed. Preserve schedule cursors and submission keys: registering identical schedules is idempotent; rewinding cursors or pruning keys can replay work.

Restoring an earlier snapshot can forget acknowledgements, submissions and schedule progress after that recovery point. Side effects outside the restored set may already have happened. Use stable operation keys and application-owned destination transactions to reconcile them before retries. Lease fencing protects queue writes, not external effects. Function Sequence locks and uncertain actions need its separate owner/recovery decision. No exactly-once effect or zero-loss disaster recovery is promised.

## Reproducible rehearsal

```sh
uv build
uv run --locked python -W error scripts/qualify_restoration.py \
  --previous-wheel /srv/retained/serve_runner-0.1.0-py3-none-any.whl \
  --candidate-wheel dist/serve_runner-1.0.0-py3-none-any.whl \
  --output reports/restoration.json
```

The script installs both explicit wheels without runtime dependencies into fresh environments. Separate processes seed jobs/schedules, commit application data, die inside a candidate migration, reopen live state with the prior wheel and restore coordinated snapshots into a clean directory using the candidate. It verifies terminal/cancelled/exhausted states, checkpoint retry, destination idempotency, preserved schedule cursors and refusal of an unsupported committed schema. The receipt records platform, Python/SQLite versions, source, artifact hashes, counts and elapsed time; assertions or failed child processes fail the gate.

Linux/macOS CI builds a retained baseline from `2019b17` (RUN-10/RUN-11) and the candidate wheel, then retains the receipt. The retained baseline carries the unpublished scaffold version `0.1.0`, while the release candidate carries `1.0.0`; hashes identify the exact artifacts independently of their versions. This rehearsal covers the declared queue schema and a stopped application fixture. Actual application/ingress rollback is separately covered by the [Pretty Notebook topology profile](prettynb-staging.md); production migration, host failure and storage guarantees require deployment-specific evidence.
