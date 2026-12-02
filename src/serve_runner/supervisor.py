"""Finite subprocess supervision; health-based readiness is a separate layer."""

import asyncio
from dataclasses import asdict, dataclass, replace
import json
import os
import signal
import random
import time
import sys
from types import MappingProxyType

from .models import Manager, RestartPolicy, Service, ServiceState, transition
from .health import HealthResult, builtin_check
from .resources import resource_snapshot
from .secret_files import secret_environment


@dataclass(frozen=True, slots=True)
class ServiceStatus:
    state: ServiceState = ServiceState.PENDING
    pid: int | None = None
    returncode: int | None = None
    restarts: int = 0
    failure_reason: str | None = None
    alive: bool = False
    live: bool | None = None
    ready: bool | None = None
    progress: int | None = None
    restart_budget_used: int = 0


class ReadinessError(RuntimeError):
    """A declared application-readiness prerequisite could not be satisfied."""


class Supervisor:
    """One run of a validated topology, with inherited output and no shell."""

    def __init__(self, manager: Manager, *, health_checks=None, clock=time.monotonic, random_source=random.random) -> None:
        self.manager = manager
        self.started = asyncio.Event()
        self._stop = asyncio.Event()
        self._statuses = {name: ServiceStatus() for name in manager.services}
        self._processes: dict[str, asyncio.subprocess.Process] = {}
        self._monitors: dict[str, asyncio.Task] = {}
        self._used = False
        self._failed = False
        self._checks = dict(health_checks or {})
        self._clock, self._random = clock, random_source
        self._ready = {name: asyncio.Event() for name in manager.services}
        self._budget = {name: 0 for name in manager.services}
        for service in manager.services.values():
            if service.health is not None and service.health.kind == "custom" and service.name not in self._checks:
                raise ValueError(f"custom health check required for {service.name}")

    @property
    def statuses(self):
        return MappingProxyType(self._statuses)

    @property
    def processes(self):
        return MappingProxyType(self._processes)

    @property
    def resource_usage(self):
        return resource_snapshot()

    def stop(self) -> None:
        """Request reverse-order termination from this run's event loop."""
        self._stop.set()

    def _state(self, name: str, target: ServiceState, **changes) -> None:
        status = self._statuses[name]
        self._statuses[name] = replace(status, state=transition(status.state, target), **changes)

    @property
    def ready(self):
        return all(s.ready is True for s in self._statuses.values())

    async def _spawn(self, service: Service) -> asyncio.subprocess.Process:
        if service.pass_fds and os.name != "posix":
            raise NotImplementedError("descriptor handoff requires POSIX")
        command = service.command
        if service.resources is not None:
            service.resources.validate_platform()
            command = (sys.executable, "-I", "-m", "serve_runner._exec", json.dumps(asdict(service.resources)), *command)
        self._state(service.name, ServiceState.STARTING, failure_reason=None)
        self._ready[service.name].clear()
        creation = asyncio.create_task(asyncio.create_subprocess_exec(
            *command, cwd=service.cwd, env={key: value for key, value in os.environ.items() if key not in service.unset_env} | dict(service.env) | secret_environment(service),
            stdin=asyncio.subprocess.DEVNULL, start_new_session=os.name == "posix",
            **({"pass_fds": service.pass_fds} if os.name == "posix" else {}),
        ))
        try:
            try:
                process = await asyncio.shield(creation)
            except asyncio.CancelledError:
                # Retain ownership even when cancellation races process creation.
                process = await creation
                self._processes[service.name] = process
                self._state(service.name, ServiceState.RUNNING, pid=process.pid, returncode=None, alive=True, live=None, ready=False if service.health else None, progress=None)
                raise
            self._processes[service.name] = process
            self._state(service.name, ServiceState.RUNNING, pid=process.pid, returncode=None, alive=True, live=None, ready=False if service.health else None, progress=None)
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

    async def _health(self, service, process):
        policy = service.health
        started = self._clock()
        ever_ready, healthy_since, failures = False, None, 0
        check = self._checks.get(service.name, builtin_check)
        while True:
            try:
                async with asyncio.timeout(policy.timeout):
                    result = await check(service, process)
                if not isinstance(result, HealthResult):
                    raise TypeError("probe must return HealthResult")
            except TimeoutError:
                result = HealthResult(False, False, reason="probe timed out")
            except Exception as exc:
                result = HealthResult(False, False, reason="probe raised " + type(exc).__name__)
            now = self._clock()
            if result.heartbeat_at is not None and (now - result.heartbeat_at > policy.heartbeat_timeout or result.heartbeat_at > now + 0.1):
                result = HealthResult(False, False, result.progress, result.heartbeat_at, "heartbeat expired or invalid")
            ready = result.ready and all(self._statuses[name].ready is True for name in service.requires_ready)
            self._statuses[service.name] = replace(self._statuses[service.name], live=result.live, ready=ready, progress=result.progress, failure_reason=result.reason)
            if ready:
                self._ready[service.name].set()
                ever_ready = True
            else:
                self._ready[service.name].clear()
            if ready and result.live:
                healthy_since = now if healthy_since is None else healthy_since
                if service.restart_stability > 0 and now - healthy_since >= service.restart_stability:
                    self._budget[service.name] = 0
                    self._statuses[service.name] = replace(self._statuses[service.name], restart_budget_used=0)
            else:
                healthy_since = None
            failures = 0 if result.live else failures + 1
            if now - started >= policy.startup_grace:
                if not ever_ready:
                    return result.reason or "startup readiness deadline exceeded"
                if failures >= policy.failure_threshold:
                    return result.reason or "liveness check failed"
            await asyncio.sleep(policy.interval)

    async def _wait_ready(self, service):
        try:
            async with asyncio.timeout(service.timeout_start):
                for name in service.requires_ready:
                    while self._statuses[name].ready is not True:
                        gate = asyncio.create_task(self._ready[name].wait())
                        stopped = asyncio.create_task(self._stop.wait())
                        try:
                            done, _ = await asyncio.wait((gate, stopped), return_when=asyncio.FIRST_COMPLETED)
                            if stopped in done:
                                raise ReadinessError(f"dependency {name} failed before readiness")
                        finally:
                            gate.cancel()
                            stopped.cancel()
                            await asyncio.gather(gate, stopped, return_exceptions=True)
        except TimeoutError as exc:
            raise ReadinessError(f"readiness prerequisites timed out for {service.name}") from exc

    def _restart_delay(self, service, delay):
        return min(service.backoff_max, delay * (1 + service.backoff_jitter * (2 * self._random() - 1)))

    async def _watch(self, service: Service, process: asyncio.subprocess.Process) -> None:
        delay = service.backoff_initial
        while True:
            exit_wait = asyncio.create_task(process.wait())
            health = asyncio.create_task(self._health(service, process)) if service.health else None
            reason = None
            try:
                if health is not None:
                    done, _ = await asyncio.wait((exit_wait, health), return_when=asyncio.FIRST_COMPLETED)
                    if health in done and exit_wait not in done:
                        reason = health.result()
                        await self._terminate(service, process)
                returncode = await exit_wait
            finally:
                exit_wait.cancel()
                if health is not None:
                    health.cancel()
                await asyncio.gather(*(t for t in (exit_wait, health) if t is not None), return_exceptions=True)
            failed = returncode != 0 or reason is not None
            self._ready[service.name].clear()
            self._state(service.name, ServiceState.FAILED if failed else ServiceState.EXITED, returncode=returncode, alive=False, live=False, ready=False, failure_reason=reason)
            await self._terminate(service, process)
            if self._stop.is_set():
                return
            retry = service.restart == RestartPolicy.ALWAYS or service.restart == RestartPolicy.ON_FAILURE and failed
            status = self._statuses[service.name]
            if not retry or self._budget[service.name] >= service.max_restarts:
                if failed or retry:
                    failure = "restart budget exhausted" if retry else "service exited with a failure"
                    self._statuses[service.name] = replace(status, failure_reason=failure + (": " + reason if reason else ""))
                    self._failed = True
                    self._stop.set()
                return
            try:
                await asyncio.wait_for(self._stop.wait(), self._restart_delay(service, delay))
                return
            except TimeoutError:
                pass
            self._budget[service.name] += 1
            self._statuses[service.name] = replace(status, restarts=status.restarts + 1, restart_budget_used=self._budget[service.name])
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
                await self._wait_ready(service)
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
                    self._ready[service.name].clear()
                    self._state(service.name, ServiceState.STOPPED, returncode=process.returncode if process is not None else None, alive=False, live=False, ready=False)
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
