"""Bounded worker scaling and warm-before-retire rolling replacements."""

import asyncio
from dataclasses import dataclass
import math
from types import MappingProxyType
from uuid import uuid4

from .workers import WorkerError


@dataclass(frozen=True, slots=True)
class PoolLimits:
    max_workers: int = 32
    timeout_start: float = 10.0

    def __post_init__(self):
        if type(self.max_workers) is not int or not 1 <= self.max_workers <= 256:
            raise ValueError("max_workers must be between 1 and 256")
        if type(self.timeout_start) not in (int, float) or not math.isfinite(self.timeout_start) or self.timeout_start <= 0:
            raise ValueError("timeout_start must be finite and positive")


class WorkerPool:
    """Own selected listeners and at most max_workers plus one rolling candidate.

    factory(worker_id) supplies a new Worker. start/scale/roll are serialized;
    failures retain healthy workers and close all provisional candidates.
    """

    def __init__(self, factory, listeners=(), *, size=1, limits=None, owns_listeners=True, notifier=None):
        self.limits = limits or PoolLimits()
        self._validate_size(size)
        if not callable(factory) or not isinstance(listeners, (tuple, list)) or len(listeners) > 128:
            raise ValueError("factory and a bounded listener list are required")
        if len({listener.socket.fileno() for listener in listeners}) != len(listeners):
            raise ValueError("listeners must be unique")
        self.factory, self.listeners, self.notifier = factory, tuple(listeners), notifier
        self._target, self._owns_listeners = size, owns_listeners
        self._workers, self._owned, self._monitors = {}, {}, {}
        self._operations = set()
        self._closing_operations = set()
        self._lock = asyncio.Lock()
        self._used = self._closing = False
        self._close_task = self._watchdog_task = None
        self._notified = False
        self._stop = asyncio.Event()
        self.started = asyncio.Event()
        self.failure = None

    def _validate_size(self, size):
        if type(size) is not int or not 0 <= size <= self.limits.max_workers:
            raise ValueError("size must fit the finite worker budget")

    @property
    def workers(self):
        return MappingProxyType(self._workers)

    @property
    def ready(self):
        return not self._closing and not self._stop.is_set() and self.failure is None and bool(self._workers) and len(self._workers) == self._target and all(worker.ready for worker in self._workers.values())

    def stop(self):
        self._stop.set()

    async def _launch(self, factory):
        if self._closing or self._stop.is_set():
            raise WorkerError("pool_stopping")
        name = "worker-" + uuid4().hex
        worker = factory(name)
        self._owned[name] = worker
        try:
            async with asyncio.timeout(self.limits.timeout_start):
                await worker.start(self.listeners)
            if not worker.ready or self._closing or self._stop.is_set():
                raise WorkerError("worker_not_ready")
            return name, worker
        except BaseException:
            await worker.stop()
            self._owned.pop(name, None)
            raise

    def _commit(self, name, worker):
        self._workers[name] = worker
        self._monitors[name] = asyncio.create_task(self._watch(name, worker))

    async def _watch(self, name, worker):
        try:
            await worker.wait()
        except asyncio.CancelledError:
            return
        except Exception:
            pass
        if not self._closing and name in self._workers:
            self.failure = "worker_exited"
            self._stop.set()

    async def start(self):
        if self._used:
            raise WorkerError("pool_single_use")
        self._used = True
        try:
            await self.scale(self._target)
            await self._notify_ready()
            self.started.set()
            return self
        except BaseException:
            if not self._closing:
                await self.close()
            raise

    async def scale(self, size):
        self._validate_size(size)
        if not self._used or self._closing or self._stop.is_set():
            raise WorkerError("pool_unavailable")
        if self._lock.locked():
            raise WorkerError("pool_operation_in_progress")
        operation = asyncio.current_task()
        self._operations.add(operation)
        candidates = []
        try:
            async with self._lock:
                try:
                    async with asyncio.timeout(self.limits.timeout_start):
                        for _ in range(max(0, size - len(self._workers))):
                            candidates.append(await self._launch(self.factory))
                    for name, worker in candidates:
                        self._commit(name, worker)
                    candidates.clear()
                    self._target = size
                    for name in tuple(self._workers)[size:]:
                        await self._retire(name)
                    await self._notify_ready()
                finally:
                    for name, worker in candidates:
                        await worker.stop()
                        self._owned.pop(name, None)
        finally:
            self._operations.discard(operation)

    async def _retire(self, name):
        monitor = self._monitors.pop(name)
        monitor.cancel()
        await asyncio.gather(monitor, return_exceptions=True)
        worker = self._workers[name]
        await worker.stop()
        self._workers.pop(name)
        self._owned.pop(name, None)

    async def roll(self, factory=None):
        if not self.ready or self._stop.is_set():
            raise WorkerError("pool_not_ready")
        if self._lock.locked():
            raise WorkerError("pool_operation_in_progress")
        replacement = self.factory if factory is None else factory
        operation = asyncio.current_task()
        self._operations.add(operation)
        try:
            async with self._lock:
                for old in tuple(self._workers):
                    name, worker = await self._launch(replacement)
                    self._commit(name, worker)
                    await self._retire(old)
                self.factory = replacement
        finally:
            self._operations.discard(operation)

    async def _watchdog(self):
        try:
            while not self._stop.is_set():
                await asyncio.sleep(self.notifier.watchdog_interval)
                if self.ready:
                    await self.notifier.send("WATCHDOG=1")
        except asyncio.CancelledError:
            pass
        except Exception:
            self.failure = "watchdog_failed"
            self._stop.set()

    async def _notify_ready(self):
        if self.notifier is not None and self.ready and not self._notified:
            await self.notifier.send("READY=1")
            self._notified = True
            if self.notifier.watchdog_interval is not None:
                self._watchdog_task = asyncio.create_task(self._watchdog())

    async def run(self):
        try:
            await self.start()
            await self._stop.wait()
            return int(self.failure is not None)
        finally:
            await self.close()

    async def close(self):
        if self._close_task is None:
            self._closing = True
            self._stop.set()
            self._closing_operations = self._operations - {asyncio.current_task()}
            self._close_task = asyncio.create_task(self._close(asyncio.current_task()))
        elif asyncio.current_task() in self._closing_operations:
            # External cleanup is waiting for this cancelled operation to unwind.
            return
        try:
            await asyncio.shield(self._close_task)
        except asyncio.CancelledError:
            await self._close_task
            raise

    async def _close(self, caller):
        operations = tuple(task for task in self._operations if task is not caller)
        monitors = tuple(self._monitors.values()) + ((self._watchdog_task,) if self._watchdog_task else ())
        try:
            for task in operations + monitors:
                task.cancel()
            await asyncio.gather(*operations, *monitors, return_exceptions=True)
            results = await asyncio.gather(*(worker.stop() for worker in self._owned.values()), return_exceptions=True)
            if any(isinstance(result, BaseException) for result in results):
                self.failure = "worker_cleanup_failed"
                raise WorkerError("worker_cleanup_failed")
            if self.notifier is not None:
                await self.notifier.send("STOPPING=1")
        finally:
            self._workers.clear()
            self._owned.clear()
            self._monitors.clear()
            if self._owns_listeners:
                for listener in self.listeners:
                    listener.close()

    async def __aenter__(self):
        return await self.start()

    async def __aexit__(self, *exc):
        await self.close()
