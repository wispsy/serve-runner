"""Bounded queue and scheduler lifecycles plus explicit async/process handlers."""

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
import os
import signal
from types import MappingProxyType

from .job_execution import execute_job
from .jobs import JobCancelled, JobState, LeaseLost, QueueError, _identifier, _number
from .workers import AsyncWorker, WorkerError


@dataclass(frozen=True, slots=True)
class JobWorkerLimits:
    concurrency: int = 1
    poll_interval: float = 0.1
    lease_seconds: float = 30.0
    renew_interval: float = 10.0
    timeout_job: float = 300.0
    timeout_stop: float = 5.0

    def __post_init__(self):
        if type(self.concurrency) is not int or not 1 <= self.concurrency <= 64:
            raise ValueError('job concurrency must be 1-64')
        for name in ('poll_interval', 'lease_seconds', 'renew_interval', 'timeout_job', 'timeout_stop'):
            _number(getattr(self, name), 0.001, 86400)
        if self.renew_interval >= self.lease_seconds:
            raise ValueError('renewal must precede lease expiry')


@dataclass(frozen=True, slots=True)
class JobWorkerStatus:
    ready: bool
    active: int
    succeeded: int
    failed: int
    cancelled: int
    lost: int


class QueueWorker(AsyncWorker):
    """Explicit handlers on one event loop; database operations remain short and blocking."""

    def __init__(self, queue, handlers: Mapping, *, worker_id='jobs', limits=None):
        self.queue, self.limits = queue, limits or JobWorkerLimits()
        if not isinstance(self.limits, JobWorkerLimits) or not isinstance(handlers, Mapping) or not 1 <= len(handlers) <= 64:
            raise ValueError('typed job limits and 1-64 handlers are required')
        _identifier(worker_id)
        if len(worker_id) > 120:
            raise ValueError('worker identifier must leave room for a slot suffix')
        for kind, handler in handlers.items():
            _identifier(kind)
            if not callable(handler):
                raise ValueError('handlers must be explicit asynchronous callables')
        if hasattr(queue, "limits") and self.limits.lease_seconds > queue.limits.max_lease_seconds:
            raise ValueError("worker lease exceeds queue capacity")
        self.handlers = MappingProxyType(dict(handlers))
        self.worker_id = worker_id
        self._active = self._succeeded = self._failed = self._cancelled = self._lost = 0
        async def workload(listeners, ready, stopped):
            if listeners:
                raise WorkerError('queue_workers_do_not_own_listeners')
            queue.reconcile()
            tasks = [asyncio.create_task(self._slot(index, stopped)) for index in range(self.limits.concurrency)]
            stop = asyncio.create_task(stopped.wait())
            ready.set()
            try:
                done, _ = await asyncio.wait([stop, *tasks], return_when=asyncio.FIRST_COMPLETED)
                if stop not in done:
                    for task in done:
                        await task
                    raise WorkerError('queue_worker_exited')
                # Let admitted work finish until AsyncWorker's outer stop deadline.
                await asyncio.gather(*tasks)
            finally:
                stop.cancel()
                for task in tasks:
                    task.cancel()
                await asyncio.gather(stop, *tasks, return_exceptions=True)
        super().__init__(workload, timeout_stop=self.limits.timeout_stop)

    @property
    def status(self):
        return JobWorkerStatus(self.ready, self._active, self._succeeded, self._failed,
                               self._cancelled, self._lost)

    async def _slot(self, index, stopped):
        while not stopped.is_set():
            lease = self.queue.claim(f'{self.worker_id}.{index}', lease_seconds=self.limits.lease_seconds,
                                     kinds=tuple(self.handlers))
            if lease is None:
                try:
                    async with asyncio.timeout(self.limits.poll_interval):
                        await stopped.wait()
                except TimeoutError:
                    pass
                continue
            self._active += 1
            try:
                await self._attempt(lease)
            finally:
                self._active -= 1

    async def _attempt(self, lease):
        work = asyncio.create_task(execute_job(self.queue, lease, self.handlers[lease.job.kind], timeout=self.limits.timeout_job))
        async def renew():
            while True:
                await asyncio.sleep(self.limits.renew_interval)
                self.queue.renew(lease, lease_seconds=self.limits.lease_seconds)
        keeper = asyncio.create_task(renew())
        try:
            done, _ = await asyncio.wait((work, keeper), return_when=asyncio.FIRST_COMPLETED)
            if work in done:
                result = await work
                if result.state == JobState.SUCCEEDED:
                    self._succeeded += 1
                elif result.state == JobState.CANCELLED:
                    self._cancelled += 1
                else:
                    self._failed += 1
            else:
                await keeper
        except JobCancelled:
            self._cancelled += 1
        except LeaseLost:
            self._lost += 1
        except QueueError:
            raise WorkerError('job_storage_unavailable') from None
        finally:
            work.cancel()
            keeper.cancel()
            await asyncio.gather(work, keeper, return_exceptions=True)


class ScheduledWorker(AsyncWorker):
    """Materialize durable schedules only; queue workers execute the resulting jobs."""

    def __init__(self, scheduler, *, poll_interval=1.0, timeout_stop=5.0):
        _number(poll_interval, 0.001, 86400)
        self.scheduler = scheduler
        async def workload(listeners, ready, stopped):
            if listeners:
                raise WorkerError('scheduled_workers_do_not_own_listeners')
            scheduler.tick()
            ready.set()
            while not stopped.is_set():
                try:
                    async with asyncio.timeout(poll_interval):
                        await stopped.wait()
                except TimeoutError:
                    scheduler.tick()
        super().__init__(workload, timeout_stop=timeout_stop)


class ProcessJobHandler:
    """Trusted fixed command; payload via stdin, bounded stdout result, discarded stderr.

    No shell, job-selected imports or workflow protocol. Checkpoints remain caller-owned.
    """

    def __init__(self, command, *, max_output_bytes=65536, timeout_stop=1.0, timeout_run=300.0, cwd=None, env=None):
        if os.name != 'posix':
            raise NotImplementedError('process job handlers require POSIX process groups')
        if not isinstance(command, tuple) or not 1 <= len(command) <= 128 or any(not isinstance(c, str) or not c or '\x00' in c for c in command):
            raise ValueError('command must be a bounded tuple of arguments')
        if type(max_output_bytes) is not int or not 1 <= max_output_bytes <= 2**31 - 1:
            raise ValueError('process output requires a finite positive byte budget')
        _number(timeout_stop, 0.001, 300)
        _number(timeout_run, 0.001, 86400)
        self.timeout_run = timeout_run
        if env is not None and (not isinstance(env, Mapping) or any(not isinstance(k, str) or not k or '=' in k or '\x00' in k or not isinstance(v, str) or '\x00' in v for k,v in env.items())):
            raise ValueError('invalid process environment')
        self.command, self.max_output_bytes, self.timeout_stop = command, max_output_bytes, timeout_stop
        self.cwd, self.env = cwd, None if env is None else dict(env)

    async def __call__(self, context):
        async with asyncio.timeout(self.timeout_run):
            return await self._run(context)

    async def _run(self, context):
        context.check_cancelled()
        creation = asyncio.create_task(asyncio.create_subprocess_exec(*self.command, cwd=self.cwd, env=self.env,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
            start_new_session=True, limit=min(self.max_output_bytes, 65536)))
        try:
            process = await asyncio.shield(creation)
        except asyncio.CancelledError:
            process = await creation
            await self._terminate(process)
            raise
        async def feed():
            try:
                process.stdin.write(context.job.payload)
                await process.stdin.drain()
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                process.stdin.close()
                try:
                    await process.stdin.wait_closed()
                except (BrokenPipeError, ConnectionResetError):
                    pass
        feeder = asyncio.create_task(feed())
        try:
            output = bytearray()
            while chunk := await process.stdout.read(min(65536, self.max_output_bytes + 1 - len(output))):
                output.extend(chunk)
                if len(output) > self.max_output_bytes:
                    raise WorkerError('process_result_limit')
            await feeder
            if await process.wait() != 0:
                raise WorkerError('process_job_failed')
            context.check_cancelled()
            return bytes(output)
        finally:
            await self._terminate(process)
            feeder.cancel()
            await asyncio.gather(feeder, return_exceptions=True)

    async def _terminate(self, process):
        # Discard pending output so a full pipe cannot prevent process reaping.
        async def discard():
            while await process.stdout.read(65536):
                pass
        drainer = asyncio.create_task(discard())
        try:
            process.stdin.close()
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                async with asyncio.timeout(self.timeout_stop):
                    await process.wait()
            except TimeoutError:
                pass
        finally:
            # Also terminate descendants whose leader has already exited.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            # asyncio Process has no public pipe-close API. Closing the owned
            # transport releases paused readers and inherited pipe descriptors.
            process._transport.close()
            await process.wait()
            drainer.cancel()
            await asyncio.gather(drainer, return_exceptions=True)
