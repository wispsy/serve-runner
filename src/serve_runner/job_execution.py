"""Explicit single-attempt execution; scheduling and workflow semantics stay external."""

import asyncio
from dataclasses import replace
from typing import Protocol

from .jobs import Job, JobCancelled, JobLease, JobQueue, LeaseLost, QueueError, _number


class JobContext:
    def __init__(self, queue: JobQueue, lease: JobLease):
        self.queue, self.lease = queue, lease

    @property
    def job(self) -> Job:
        return self.lease.job

    def check_cancelled(self):
        self.lease = replace(self.lease, job=self.queue.check(self.lease))

    def checkpoint(self, data: bytes):
        self.lease = replace(self.lease, job=self.queue.checkpoint(self.lease, data))

    def heartbeat(self, *, lease_seconds=30):
        self.lease = self.queue.renew(self.lease, lease_seconds=lease_seconds)


class JobHandler(Protocol):
    async def __call__(self, context: JobContext) -> bytes | None: ...


async def execute_job(queue: JobQueue, lease: JobLease, handler: JobHandler, *, timeout: float | None = None) -> Job:
    """Execute one explicitly claimed attempt; no background renewal or hidden loop."""
    if timeout is not None:
        _number(timeout, 0.001, 86400)
    context = JobContext(queue, lease)
    try:
        context.check_cancelled()
        async with asyncio.timeout(timeout):
            result = await handler(context)
        return queue.complete(context.lease, result)
    except JobCancelled:
        return queue.acknowledge_cancel(context.lease)
    except LeaseLost:
        raise
    except asyncio.CancelledError:
        try:
            try:
                queue.fail(context.lease, error_code="worker_stopped", retry_delay=0)
            except JobCancelled:
                queue.acknowledge_cancel(context.lease)
        except QueueError:
            # Preserve cancellation when persistence is unavailable; expiry recovers.
            pass
        raise
    except TimeoutError:
        try:
            return queue.fail(context.lease, error_code="handler_timeout")
        except JobCancelled:
            return queue.acknowledge_cancel(context.lease)
    except Exception:
        try:
            return queue.fail(context.lease, error_code="handler_failed")
        except JobCancelled:
            return queue.acknowledge_cancel(context.lease)


class FunctionSequenceHandler:
    """Inject function_sequence.application.execute and caller-owned execution options.

    prepare(context) supplies trusted workflow/resolver/inputs/checkpoint/recovery
    choices. encode(outcome) supplies bounded bytes. No import, retry choice,
    checkpoint-file ownership or workflow definition is inferred from job data.
    """

    def __init__(self, execute, *, prepare, encode):
        if not all(callable(value) for value in (execute, prepare, encode)):
            raise ValueError("workflow execution, preparation and encoding callbacks are required")
        self.execute, self.prepare, self.encode = execute, prepare, encode

    async def __call__(self, context):
        context.check_cancelled()
        outcome = await self.execute(**self.prepare(context))
        if outcome.get("status") != "completed":
            raise RuntimeError("workflow_not_completed")
        context.check_cancelled()
        return self.encode(outcome)
