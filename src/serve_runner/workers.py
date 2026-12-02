"""Replaceable worker lifecycles for commands, async tasks and injected ASGI."""

import asyncio
from dataclasses import replace
import time
from typing import Protocol

from .models import Manager
from .health import HealthResult, builtin_check
from .supervisor import Supervisor


class WorkerError(RuntimeError):
    """A worker exited or failed to satisfy its readiness contract."""


class Worker(Protocol):
    @property
    def ready(self) -> bool: ...
    async def start(self, listeners) -> None: ...
    async def stop(self) -> None: ...
    async def wait(self) -> int: ...


class CommandWorker:
    """Reuse service health/recovery and process-group cleanup for one worker.

    Readiness requires an explicit per-worker health policy. Children receive
    SERVE_LISTEN_FDS and SERVE_WORKER_ID; the parent retains the listener sockets.
    """

    def __init__(self, service, *, health_check=None):
        if service.health is None:
            raise ValueError("command workers require explicit application health")
        self.service, self.health_check = service, health_check
        self._supervisor = self._task = None

    @property
    def ready(self):
        return self._task is not None and not self._task.done() and self._supervisor.ready

    async def start(self, listeners):
        if self._task is not None:
            raise WorkerError("worker_single_use")
        descriptors = tuple(listener.socket.fileno() for listener in listeners)
        if self.service.health.kind == "tcp" and any(isinstance(listener.address, tuple) and listener.address[1] == self.service.health.port for listener in listeners):
            raise ValueError("a shared listener cannot establish per-worker readiness")
        inherited = tuple(dict.fromkeys(self.service.pass_fds + descriptors))
        reserved = ("LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES", "LISTEN_PIDFDID", "NOTIFY_SOCKET", "WATCHDOG_PID", "WATCHDOG_USEC")
        environment = {key: value for key, value in self.service.env.items() if key not in reserved}
        environment.update(SERVE_LISTEN_FDS=",".join(map(str, descriptors)), SERVE_WORKER_ID=self.service.name)
        service = replace(self.service, pass_fds=inherited, env=environment,
                          env_files={key: path for key,path in self.service.env_files.items() if key not in reserved},
                          unset_env=tuple(dict.fromkeys(self.service.unset_env + reserved)))
        checks = {service.name: self.health_check} if self.health_check is not None else None
        if service.health.kind == "heartbeat" and self.health_check is None:
            current_pid, observed_at = None, 0
            async def fresh_heartbeat(definition, process):
                nonlocal current_pid, observed_at
                if current_pid != process.pid:
                    current_pid, observed_at = process.pid, time.monotonic()
                result = await builtin_check(definition, process)
                if result.heartbeat_at is not None and result.heartbeat_at < observed_at:
                    return HealthResult(True, False, reason="waiting for current worker heartbeat")
                return result
            checks = {service.name: fresh_heartbeat}
        self._supervisor = Supervisor(Manager([service]), health_checks=checks)
        self._task = asyncio.create_task(self._supervisor.run())
        try:
            async with asyncio.timeout(service.timeout_start):
                while not self.ready:
                    if self._task.done():
                        await self._task
                        raise WorkerError("worker_exited_before_ready")
                    await asyncio.sleep(0.01)
        except BaseException:
            await self.stop()
            raise

    async def stop(self):
        if self._task is not None:
            self._supervisor.stop()
            await asyncio.gather(self._task, return_exceptions=True)

    async def wait(self):
        if self._task is None:
            raise WorkerError("worker_not_started")
        return await asyncio.shield(self._task)


class AsyncWorker:
    """Run workload(listeners, ready_event, stop_event) in the current event loop."""

    def __init__(self, workload, *, timeout_stop=5.0):
        import math
        if not callable(workload) or type(timeout_stop) not in (int, float) or not math.isfinite(timeout_stop) or timeout_stop <= 0:
            raise ValueError("workload and finite positive stop timeout are required")
        self.workload, self.timeout_stop = workload, timeout_stop
        self._task = None
        self._ready, self._stop = asyncio.Event(), asyncio.Event()

    @property
    def ready(self):
        return self._ready.is_set() and not self._stop.is_set() and self._task is not None and not self._task.done()

    async def start(self, listeners):
        if self._task is not None:
            raise WorkerError("worker_single_use")
        self._task = asyncio.create_task(self.workload(listeners, self._ready, self._stop))
        readiness = asyncio.create_task(self._ready.wait())
        try:
            done, _ = await asyncio.wait((self._task, readiness), return_when=asyncio.FIRST_COMPLETED)
            if self._task in done:
                await self._task
                raise WorkerError("worker_exited_before_ready")
        except BaseException:
            await self.stop()
            raise
        finally:
            readiness.cancel()
            await asyncio.gather(readiness, return_exceptions=True)

    async def stop(self):
        self._stop.set()
        if self._task is not None:
            _, pending = await asyncio.wait((self._task,), timeout=self.timeout_stop)
            if pending:
                self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def wait(self):
        if self._task is None:
            raise WorkerError("worker_not_started")
        await asyncio.shield(self._task)
        return 0


class ASGIWorker(AsyncWorker):
    """Inject server_factory(fd) with started/serve/shutdown; no server import."""

    def __init__(self, server_factory, *, timeout_stop=5.0):
        async def workload(listeners, ready, stopped):
            if not listeners:
                raise WorkerError("ASGI workers require an injected listener")
            servers, tasks, gates = [], [], []
            try:
                for listener in listeners:
                    server = server_factory(listener.socket.fileno())
                    servers.append(server)
                    tasks.append(asyncio.create_task(server.serve()))
                    gates.append(asyncio.create_task(server.started.wait()))
                for gate in gates:
                    done, _ = await asyncio.wait([gate, *tasks], return_when=asyncio.FIRST_COMPLETED)
                    for task in tasks:
                        if task in done:
                            await task
                            raise WorkerError("server_exited_before_ready")
                ready.set()
                stop = asyncio.create_task(stopped.wait())
                gates.append(stop)
                done, _ = await asyncio.wait([stop, *tasks], return_when=asyncio.FIRST_COMPLETED)
                if stop not in done:
                    for task in done:
                        await task
                    raise WorkerError("server_exited")
            finally:
                for server in servers:
                    server.shutdown()
                for gate in gates:
                    gate.cancel()
                await asyncio.gather(*gates, return_exceptions=True)
                await asyncio.gather(*tasks, return_exceptions=True)
        super().__init__(workload, timeout_stop=timeout_stop)
