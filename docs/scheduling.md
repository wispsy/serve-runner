# Scheduled and queue workers

Schedules enqueue ordinary durable jobs; they do not define workflows. Async handlers receive the existing `JobContext` cancellation/checkpoint/heartbeat API. A `ProcessJobHandler` runs a fixed trusted command with payload bytes on stdin and bounded result bytes on stdout, without interpreting job data as code or a command. Application checkpoints and side-effect idempotency remain application-owned.

```python
import asyncio
from serve_runner import (
    JobWorkerLimits, QueueWorker, Schedule, ScheduledWorker,
    SQLiteJobQueue, SQLiteScheduler,
)

async def handle(context):
    context.check_cancelled()
    # Coordinate application-owned idempotency and checkpoint persistence here.
    return b"done"

async def main():
    with SQLiteJobQueue("/private/runtime/jobs.db") as queue:
        scheduler = SQLiteScheduler(queue)
        scheduler.register(Schedule(
            "refresh-v1", "refresh", b"", start_at=1800000000,
            interval_seconds=60, missed="coalesce", overlap="skip",
        ))
        timer = ScheduledWorker(scheduler, poll_interval=1)
        worker = QueueWorker(queue, {"refresh": handle}, limits=JobWorkerLimits(concurrency=2))
        try:
            await timer.start(())
            await worker.start(())
            await asyncio.sleep(2)
        finally:
            await timer.stop()
            await worker.stop()

asyncio.run(main())
```

The runtime directory must be private and owned (0700), as with [durable jobs](jobs.md). Queue, scheduler and async handlers use the same owning thread/loop; each other process/thread opens its own connection. Database operations are short, synchronous and bounded by the queue's database deadline. Choose conservative concurrency and database timeouts for the event-loop latency budget. No SQLite connection is moved implicitly to a thread.

## Calendar and clock contract

Choose exactly one `interval_seconds` or daily `hour` (plus `minute`). `start_at` is an absolute UTC Unix timestamp. Intervals are anchored to `start_at` on the UTC wall clock, never to the previous handler's completion. Daily schedules use an explicit IANA `timezone` (default UTC); unavailable zones fail validation. The platform owns timezone data, so record its version when reproducibility across timezone-rule updates matters.

For a daily schedule, spring-forward nonexistent civil times are skipped. On a fall-back ambiguous time, `fold="first"` selects the earlier instant and `fold="second"` the later; only one occurrence is generated that civil day. Subsequent occurrences are calculated in civil dates rather than by adding 24 hours. Daily searches inspect at most 370 civil dates. Intervals accept 1 second through 365 days; scheduling timestamps are bounded to the supported datetime range.

Forward wall-clock changes follow the declared missed-run policy. Backward changes never rewind the persisted cursor or repeat an already materialized occurrence; scheduling waits until the next UTC due time. Lease expiry still uses the queue's wall-clock contract, so synchronize hosts conservatively. Async polling, handler deadlines and stop deadlines use the event loop's monotonic clock.

## Missed runs and overlap

| Policy | Behavior at each tick |
| --- | --- |
| `missed="coalesce"` | Submit only the latest due occurrence, advance past now and intentionally omit older due times. Default. |
| `missed="skip"` | Consider only the latest due occurrence; submit it only within `misfire_grace` seconds, otherwise advance without submission. |
| `missed="catch_up"` | Materialize earliest due times, at most `max_catch_up` (1-256) per schedule/tick; retain backlog for later ticks. |
| `overlap="skip"` | Suppress an occurrence if any earlier job for this schedule is queued or running, including retries. Default. |
| `overlap="allow"` | Materialize independently; actual concurrent execution remains bounded by queue-worker limits. |

`SQLiteScheduler` defaults to 128 registered schedules (configurable 1-1024). A tick examines at most that many schedules; a catch-up batch is finite. `ScheduleReport` lists submitted redacted `Job` values, overlap/grace suppression decisions and remaining backlog; it does not count every coalesced historical occurrence. A full queue fails the affected schedule transaction without advancing its cursor or discarding its due work. The scheduler worker fails visibly; prune retained terminal jobs or change reviewed capacity before restarting it.

## Persistence and recovery

The optional `runner_schedules` table lives in the same private SQLite database as jobs. Job insertion/idempotency and the schedule cursor advance commit in one transaction per schedule, serialized across scheduler connections. An interrupted transaction retries the same occurrence after restart. A stable hashed schedule/UTC-occurrence key prevents duplicate materialization; execution remains at-least-once. The queue backup API includes both jobs and schedule cursors. The existing job schema identity remains unchanged; schedule definitions carry their own version.

Registering an identical definition is idempotent, including after restart. Changing a name's definition is rejected. Use a new versioned schedule name and explicitly remove the old schedule after deciding how to handle outstanding jobs. `remove()` stops future materialization without cancelling existing jobs or forgetting their idempotency keys. Do not recreate a removed schedule under a changed definition using the same name. Restoring an older backup can replay materialized work; application side effects must remain idempotent beyond queue retention.

## Worker adapters and deadlines

`ScheduledWorker` materializes schedules; `QueueWorker` claims only explicitly registered handler kinds, with 1-64 concurrent attempts and 1-64 handlers per instance. Both implement the existing `Worker` lifecycle and may be injected into `WorkerPool` with no network listeners. Multiple workers multiply the declared per-worker concurrency. `AsyncWorker` and `CommandWorker` remain available for non-job workloads.

`JobWorkerLimits` declares polling, lease duration, renewal interval, per-attempt deadline and stop grace. Renewal must precede expiry and fit the queue's lease ceiling. Workers renew automatically while a cooperative async handler runs; losing ownership cancels local execution without completing a stale lease. Queue cancellation is observed during renewal and at context calls. Stop finishes admitted work within its grace, then cancels it; interrupted attempts are requeued or exhausted through the existing fenced queue API. Heartbeat/storage failures stop an unhealthy worker visibly.

`execute_job(..., timeout=...)` records `handler_timeout` and obeys the existing retry/exhaustion policy. Exceptions and child stderr are not recorded as application data. `worker.status` exposes only readiness, active attempts and cumulative outcome counters. An async handler must cooperate with cancellation and avoid blocking the event loop; use an isolated process for uncooperative work.

`ProcessJobHandler(command_tuple, max_output_bytes=..., timeout_run=..., timeout_stop=...)` has a finite execution deadline and output cap. It starts a POSIX process group and terminates the group on failure, cancellation or completion, escalating after the stop grace. Stdin payload and stdout result belong to the application; this adapter does not add a child checkpoint protocol. Environment overrides are explicit; tokens do not belong in command arguments. Linux/macOS process semantics are qualified; OS isolation and service resource policy remain separate controls.

Virtual-clock tests cover DST folds/gaps, catch-up, clock shifts, overlap, transaction interruption and persisted backup cursors. Real async/process tests cover concurrency, automatic renewal, checkpoints, cancellation, timeout exhaustion, output bounds and child cleanup. The [restoration guide](restoration.md) covers coordinated recovery and interrupted artifact upgrades with persisted schedule cursors.
