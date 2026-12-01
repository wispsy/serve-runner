"""Finite subprocess supervision; health-based readiness is a separate layer."""

import asyncio
from dataclasses import dataclass, replace
import os
import signal
from types import MappingProxyType

from .models import Manager, RestartPolicy, Service, ServiceState, transition


@dataclass(frozen=True, slots=True)
class ServiceStatus:
    state: ServiceState = ServiceState.PENDING
    pid: int | None = None
    returncode: int | None = None
    restarts: int = 0
    failure_reason: str | None = None


class Supervisor:
    """One run of a validated topology, with inherited output and no shell."""

    def __init__(self, manager: Manager) -> None:
        self.manager = manager
        self.started = asyncio.Event()
        self._stop = asyncio.Event()
        self._statuses = {name: ServiceStatus() for name in manager.services}
        self._processes: dict[str, asyncio.subprocess.Process] = {}
        self._monitors: dict[str, asyncio.Task] = {}
        self._used = False
        self._failed = False

    @property
    def statuses(self):
        return MappingProxyType(self._statuses)

    @property
    def processes(self):
        return MappingProxyType(self._processes)

    def stop(self) -> None:
        """Request reverse-order termination from this run's event loop."""
        self._stop.set()

    def _state(self, name: str, target: ServiceState, **changes) -> None:
        status = self._statuses[name]
        self._statuses[name] = replace(status, state=transition(status.state, target), **changes)

    async def _spawn(self, service: Service) -> asyncio.subprocess.Process:
        self._state(service.name, ServiceState.STARTING, failure_reason=None)
        creation = asyncio.create_task(asyncio.create_subprocess_exec(
            *service.command, cwd=service.cwd, env=os.environ | dict(service.env),
            stdin=asyncio.subprocess.DEVNULL, start_new_session=os.name == "posix",
        ))
        try:
            try:
                process = await asyncio.shield(creation)
            except asyncio.CancelledError:
                # Retain ownership even when cancellation races process creation.
                process = await creation
                self._processes[service.name] = process
                self._state(service.name, ServiceState.RUNNING, pid=process.pid, returncode=None)
                raise
            self._processes[service.name] = process
            self._state(service.name, ServiceState.RUNNING, pid=process.pid, returncode=None)
            return process
        except BaseException as exc:
            if self._statuses[service.name].state == ServiceState.STARTING:
                self._state(service.name, ServiceState.FAILED, failure_reason=type(exc).__name__)
            raise

    @staticmethod
    def _group_alive(pid: int) -> bool:
        try:
            os.killpg(pid, 0)
        except ProcessLookupError:
            return False
        return True

    @staticmethod
    def _signal_group(pid: int, sig: int) -> None:
        try:
            os.killpg(pid, sig)
        except ProcessLookupError:
            pass

    async def _terminate(self, service: Service, process: asyncio.subprocess.Process) -> None:
        if os.name == "posix":
            self._signal_group(process.pid, signal.SIGTERM)
        elif process.returncode is None:
            try:
                process.terminate()
            except ProcessLookupError:
                pass
        try:
            async with asyncio.timeout(service.timeout_stop):
                await process.wait()
                if os.name == "posix":
                    while self._group_alive(process.pid):
                        await asyncio.sleep(0.01)
        except TimeoutError:
            if os.name == "posix":
                self._signal_group(process.pid, signal.SIGKILL)
            elif process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
            await process.wait()

    async def _watch(self, service: Service, process: asyncio.subprocess.Process) -> None:
        delay = service.backoff_initial
        while True:
            returncode = await process.wait()
            self._state(service.name, ServiceState.EXITED if returncode == 0 else ServiceState.FAILED, returncode=returncode)
            # A leader may exit while descendants remain in its process group.
            await self._terminate(service, process)
            if self._stop.is_set():
                return
            retry = service.restart == RestartPolicy.ALWAYS or service.restart == RestartPolicy.ON_FAILURE and returncode != 0
            status = self._statuses[service.name]
            if not retry or status.restarts >= service.max_restarts:
                if returncode != 0 or retry:
                    reason = "restart budget exhausted" if retry else "service exited with a nonzero status"
                    self._statuses[service.name] = replace(status, failure_reason=reason)
                    self._failed = True
                    self._stop.set()
                return
            try:
                await asyncio.wait_for(self._stop.wait(), delay)
                return
            except TimeoutError:
                pass
            self._statuses[service.name] = replace(status, restarts=status.restarts + 1)
            process = await self._spawn(service)
            delay = min(service.backoff_max, delay * 2)

    async def run(self) -> int:
        """Return zero for clean completion/stop, one for a terminal service failure."""
        if self._used:
            raise RuntimeError("Supervisor instances can only run once")
        self._used = True
        stop_waiter = None
        workers = None
        try:
            for service in self.manager.start_order:
                if self._stop.is_set():
                    break
                process = await self._spawn(service)
                self._monitors[service.name] = asyncio.create_task(self._watch(service, process))
            if not self._stop.is_set():
                self.started.set()
            workers = asyncio.gather(*self._monitors.values())
            stop_waiter = asyncio.create_task(self._stop.wait())
            done, _ = await asyncio.wait((workers, stop_waiter), return_when=asyncio.FIRST_COMPLETED)
            if workers in done:
                await workers
            return int(self._failed)
        finally:
            self._stop.set()
            if stop_waiter is not None:
                stop_waiter.cancel()
                await asyncio.gather(stop_waiter, return_exceptions=True)
            for task in self._monitors.values():
                task.cancel()
            await asyncio.gather(*self._monitors.values(), return_exceptions=True)
            if workers is not None:
                await asyncio.gather(workers, return_exceptions=True)
            for service in reversed(self.manager.start_order):
                status = self._statuses[service.name]
                active = status.state in (ServiceState.STARTING, ServiceState.RUNNING)
                if active:
                    self._state(service.name, ServiceState.STOPPING)
                process = self._processes.get(service.name)
                if process is not None:
                    await self._terminate(service, process)
                if active:
                    self._state(service.name, ServiceState.STOPPED, returncode=process.returncode if process is not None else None)
                elif status.state == ServiceState.PENDING:
                    self._state(service.name, ServiceState.STOPPED)

    def run_sync(self) -> int:
        async def run_with_signals() -> int:
            loop = asyncio.get_running_loop()
            previous = {}
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    handler = signal.getsignal(sig)
                    loop.add_signal_handler(sig, self.stop)
                    previous[sig] = handler
                except (NotImplementedError, ValueError):
                    pass
            try:
                return await self.run()
            finally:
                for sig, handler in previous.items():
                    loop.remove_signal_handler(sig)
                    signal.signal(sig, handler)

        return asyncio.run(run_with_signals())
