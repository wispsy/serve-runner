# Durable single-host jobs

`JobQueue` is a replaceable, blocking persistence protocol. `SQLiteJobQueue` implements it using short `BEGIN IMMEDIATE` transactions, WAL and `synchronous=FULL`. Handler code runs outside transactions. There are no runtime Python dependencies, imported job functions, pickle payloads or implicit worker loops. Applications select a trusted handler registry by `Job.kind`; payload, result and checkpoint are bounded opaque bytes. Scheduled/queue/process worker adapters remain a separate task.

```python
import asyncio
from serve_runner import SQLiteJobQueue, execute_job

async def handle(context):
    context.check_cancelled()
    # Resume application-owned progress from context.job.checkpoint when present.
    context.checkpoint(b"prepared")
    context.heartbeat(lease_seconds=30)
    # Apply effects idempotently using context.job.id as a stable operation key.
    return b"done"

with SQLiteJobQueue("state/jobs.sqlite3") as queue:
    queue.submit("example", b"input", idempotency_key="application-operation-123")
    lease = queue.claim("worker-1", kinds=("example",), lease_seconds=30)
    if lease is not None:
        job = asyncio.run(execute_job(queue, lease, handle))
```

Create a private parent directory (0700); the queue creates its immediate missing parent with that mode. The file must be owned, regular and private (0600), without a symlink. Keep directory ancestry trusted. The database is plaintext; directory isolation and redacted representations do not encrypt data or protect against the same user/root. Names, worker identifiers and fixed `error_code` values are visible metadata and must not contain secrets. Payload, checkpoint, result, submission key and lease token are omitted from representations. `execute_job` stores fixed failure codes, excluding handler exception text.

## Claim, retry and cancellation contract

| State/action | Result |
| --- | --- |
| Submit | Queued, optional absolute `not_before`, attempts zero |
| Claim ready job | Running, increment attempt, random 256-bit token and finite expiry |
| Renew current lease | Same token, expiry set to current time + selected duration |
| Checkpoint | Replace opaque bytes under the current live lease |
| Complete | Succeeded with optional bounded bytes; clear lease |
| Fail | Queue at current time + retry delay, or failed at maximum attempts |
| Expired lease reconciliation | Same retry rule; retain checkpoint and record `lease_expired` |
| Cancel queued job | Cancelled immediately |
| Cancel running job | Request flag; successful writes/renewal are refused |
| Acknowledge cancellation / expiry of cancelled worker | Cancelled, without retry |

Every lease mutation checks the stored token, worker, running state, expiry and cancellation inside the same write transaction. Time is read **after** acquiring the write lock. A token from an expired/replaced/completed attempt cannot renew, checkpoint or acknowledge the current attempt. Reads through `get()` are observational; expired running rows stay visible until explicit `reconcile()` or the next `claim()`. Claims reconcile expired rows before choosing a ready job in available/created/ID order. An optional finite tuple of kinds restricts claims to registered handlers. Retry delay applies after both handler failure and observed lease expiry. Maximum attempts includes the initial claim; exhausted jobs remain terminal until explicitly pruned.

`execute_job` executes exactly one supplied claim. It exposes `JobContext.check_cancelled()`, `checkpoint()` and `heartbeat()`. No automatic lease-renewal task is started. Choose a lease budget for each operation, renew/check cooperatively and stop using a context after `LeaseLost`. Task cancellation releases a still-owned attempt for retry with `worker_stopped`; a persisted job-cancel request wins that release. Hard process death relies on lease expiry. Cancellation cannot undo an external effect or preempt uncooperative application code; the process owner controls termination.

Execution is **at least once within the configured attempt budget**, not exactly once. Death after a remote side effect but before completion can repeat the effect. Lease tokens fence queue mutations; they do not fence an external database/API. Put an application idempotency key and effect in the destination's own transaction, or use its conditional/fencing operation. An opaque checkpoint is progress, not proof that an external action did or did not occur. The real crash fixture deliberately demonstrates duplicate effects in this uncertainty window.

Submission `idempotency_key` is a unique deduplication key for kind/payload/attempt/retry/schedule parameters. Repeating the same request returns its original job, including terminal jobs. A changed request with the same key raises `IdempotencyConflict`. Omitting `not_before` retains ordinary submit-now deduplication across different submission times. These records remain until explicit `prune(before=..., limit=...)`, which deletes only terminal rows and **forgets their keys**, allowing later resubmission. Nothing prunes automatically.

## Capacity and clock boundaries

Defaults: 10,000 retained rows, 64 KiB payload, 4 MiB checkpoint, 64 KiB result, five-second SQLite busy timeout and maximum one-hour lease. Each submission selects 1–1,000 attempts and a retry delay of 0–86,400 seconds. `JobLimits` validates finite ranges and rejects booleans. All clients of one queue must use consistent limits. Capacity counts terminal rows too; `QueueFull` preserves existing jobs. Row/value bounds do not cap database/WAL allocation, free pages or filesystem usage; apply OS/storage quotas and retention operations separately.

Persisted timestamps use Unix wall-clock seconds (`time.time` by default); tests can inject a clock. Clock rollback can delay availability/expiry; a jump forward can expire work early and cause duplicate attempts. Keep the host clock disciplined. No hard real-time guarantee or cross-host clock protocol is provided. A stale token remains invalid after replacement regardless of clock changes. Lease duration and database busy deadlines are distinct.

Use one queue connection per owning thread/process, constructed after process creation; never share a live SQLite connection across a fork. The protocol is synchronous and may wait up to the busy timeout. Run a dedicated job process/thread or account for this blocking in the caller's event loop. Retry transient `QueueError` at an explicit outer boundary. A replaceable backend must preserve atomic claim/fencing, cancellation, retry, checkpoint and idempotency semantics; it is responsible for its own concurrency and persistence.

SQLite WAL supports one writer on a **single host and local filesystem**. Do not put the queue on NFS/SMB, share it across hosts or disable durability to improve a benchmark. Schema version/application ID are checked before accepting an existing file; unrelated/unknown schemas are rejected. There is no automatic schema upgrade or downgrade in this version. See [SQLite transactions](https://www.sqlite.org/lang_transaction.html), [WAL constraints](https://www.sqlite.org/wal.html), and [Python transaction control](https://docs.python.org/3.14/library/sqlite3.html#transaction-control-via-the-autocommit-attribute).

## Backup and recovery

`queue.backup(new_path)` uses the [SQLite backup API](https://www.sqlite.org/backup.html), checks integrity, closes/fsyncs the copy and publishes a complete new path without replacing an existing destination. It uses a private same-directory temporary file and atomic exclusive hard link. The default 30-second cooperative copy deadline is checked between page batches; ordinary failure removes the temporary copy. Hard death can leave a dot-prefixed temporary file, which is never treated as the requested completed backup. Busy/kernel calls still depend on OS scheduling. Do not copy a live database file alone: WAL may contain committed state.

Stop old workers before restoring or replacing a queue; never execute both the live database and a restored copy. Restored snapshots include submission keys, results, checkpoints and outstanding leases. At a chosen recovery time, call `reconcile()` and inspect expired/retried/cancelled jobs. A restored snapshot may predate an external side effect, so destination idempotency remains essential. Coordinate snapshots of application data and caller-owned workflow progress separately. Queue backup alone is not a transaction across those stores. The [restoration guide](restoration.md) covers interrupted upgrades and coordinated recovery from installed artifacts.

## Optional Function Sequence composition

`FunctionSequenceHandler` accepts an injected `function_sequence.application.execute`, `prepare(context)` and `encode(outcome)` callback. The application prepares trusted workflow/resolver/inputs, an explicit checkpoint path, and explicit resume/retry/restart choices. Only completed outcomes become successful jobs; paused/failed/refused outcomes consume the queue's configured retry budget. The adapter never imports code named in a payload, infers workflow definitions, removes stale workflow locks, or changes uncertainty policy.

Function Sequence owns its checkpoint file, step results, lock and completed-prefix semantics. Queue checkpoints may retain application references/metadata, but the queue never interprets or copies engine files. A process crash may leave a Function Sequence lock or uncertain active step: independently confirm the old owner is stopped, inspect the engine state and make an explicit application/operator recovery choice. Automatic queue retries must not silently set `retry=True` for an uncertain action.

The development-only `workflow-qualification` group pins Function Sequence 0.2.0; the base wheel still has no dependencies. Reproduce the actual composition exercise with:

```sh
uv run --locked --group workflow-qualification python -W error scripts/qualify_jobs.py --output reports/jobs.json
```

It pauses after a completed step and resumes without repeating it, then verifies an uncertain effect is refused on the next queued attempt until the fixture explicitly opts into retry. Linux/macOS CI retains the sanitized receipt. Unit/installed tests also exercise competing connections, write-lock timing, stale leases, cancellation, exhaustion, restart/backup and real process death before claim, before claim commit, after claim, after effect and after acknowledgement.
