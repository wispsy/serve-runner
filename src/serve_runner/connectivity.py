"""Optional capability checks and workers with independently owned endpoints."""

import asyncio
from dataclasses import dataclass, field
import math

from .listeners import ListeningSocket
from .models import _name
from .workers import WorkerError


@dataclass(frozen=True, slots=True)
class CapabilityResult:
    name: str
    available: bool
    reason: str


@dataclass(frozen=True, slots=True)
class CapabilityProbe:
    name: str
    check: object = field(default=None, repr=False)
    enabled: bool = False
    timeout: float = 2.0

    def __post_init__(self):
        _name(self.name)
        if type(self.enabled) is not bool or self.check is not None and not callable(self.check):
            raise ValueError("capability requires an explicit opt-in and callable check")
        if self.enabled and self.check is None:
            raise ValueError("enabled capability requires an explicit check")
        if type(self.timeout) not in (int, float) or not math.isfinite(self.timeout) or not 0 < self.timeout <= 300:
            raise ValueError("capability timeout must be finite and positive")

    async def __call__(self):
        if not self.enabled:
            return CapabilityResult(self.name, False, "disabled")
        try:
            async with asyncio.timeout(self.timeout):
                available = await self.check() is True
            return CapabilityResult(self.name, available, "available" if available else "unavailable")
        except TimeoutError:
            return CapabilityResult(self.name, False, "timeout")
        except Exception:
            return CapabilityResult(self.name, False, "check_failed")


class EndpointWorker:
    """Wrap an injected Worker with one private endpoint per worker/affinity group.

    The factory receives the owned ListeningSocket, then its Worker receives that
    same listener through start(). Protocols, health and recovery stay injected.
    """

    def __init__(self, factory, *, listener_factory=ListeningSocket.tcp):
        if not callable(factory) or not callable(listener_factory):
            raise ValueError("worker and listener factories are required")
        self.factory, self.listener_factory = factory, listener_factory
        self._listener = self._worker = self._cleanup = None
        self._used = self._closing = self._closed = False

    @property
    def ready(self):
        return not self._closing and self._worker is not None and self._worker.ready is True

    @property
    def address(self):
        return self._listener.address if self._listener is not None and not self._closed else None

    async def start(self, listeners):
        if self._used or self._closing:
            raise WorkerError("endpoint_worker_single_use")
        if listeners:
            raise ValueError("endpoint_worker_owns_its_listener")
        self._used = True
        try:
            listener = self.listener_factory()
            if not isinstance(listener, ListeningSocket):
                raise ValueError("listener factory must return a ListeningSocket")
            self._listener = listener
            worker = self.factory(self._listener)
            if any(not callable(getattr(worker, name, None)) for name in ("start", "stop", "wait")):
                raise ValueError("factory must return a Worker")
            self._worker = worker
            await self._worker.start((self._listener,))
            if not self._worker.ready:
                raise WorkerError("endpoint_worker_not_ready")
        except BaseException:
            await self.stop()
            raise

    async def _stop(self):
        try:
            if self._worker is not None:
                await self._worker.stop()
        finally:
            try:
                if self._listener is not None:
                    self._listener.close()
            finally:
                self._closed = True

    async def stop(self):
        self._closing = True
        if self._cleanup is None:
            self._cleanup = asyncio.create_task(self._stop())
        try:
            await asyncio.shield(self._cleanup)
        except asyncio.CancelledError:
            await self._cleanup
            raise

    async def wait(self):
        if self._worker is None:
            raise WorkerError("endpoint_worker_not_started")
        return await asyncio.shield(self._worker.wait())


__all__ = ["CapabilityProbe", "CapabilityResult", "EndpointWorker"]
