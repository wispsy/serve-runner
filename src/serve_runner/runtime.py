"""Compose validated topology/pool profiles, local controls and POSIX signals."""

import asyncio
from dataclasses import replace
import os
from pathlib import Path
import signal
import stat

from .control import ControlServer
from .pool import PoolLimits, WorkerPool
from .supervisor import Supervisor
from .systemd import SystemdNotifier
from .workers import CommandWorker, WorkerError


class RuntimeTarget:
    """Sanitized control facade; process internals and arbitrary failure text stay private."""

    def __init__(self, runtime):
        if not isinstance(runtime, (Supervisor, WorkerPool)):
            raise ValueError('control_target_requires_a_supervisor_or_pool')
        self.runtime = runtime
        self.stopping = False

    def snapshot(self, *, details=False):
        runtime = self.runtime
        pool = isinstance(runtime, WorkerPool)
        result = {'kind': 'pool' if pool else 'services', 'live': not self.stopping,
                  'ready': runtime.ready and not self.stopping,
                  'workers': len(runtime.workers) if pool else len(runtime.statuses)}
        if details:
            if pool:
                result['items'] = [{'name': name, 'ready': worker.ready} for name,worker in runtime.workers.items()]
                result['failed'] = runtime.failure is not None
            else:
                result['items'] = [{'name': name, 'state': status.state.value, 'pid': status.pid,
                    'returncode': status.returncode, 'restarts': status.restarts,
                    'live': status.live, 'ready': status.ready, 'failed': status.failure_reason is not None}
                    for name,status in runtime.statuses.items()]
        return result

    async def scale(self, size):
        if not isinstance(self.runtime, WorkerPool) or self.stopping:
            raise WorkerError('scaling_requires_an_active_pool')
        await self.runtime.scale(size)

    async def reload(self):
        if not isinstance(self.runtime, WorkerPool) or self.stopping:
            raise WorkerError('rolling_reload_requires_an_active_pool')
        await self.runtime.roll()

    def stop(self):
        self.stopping = True
        self.runtime.stop()


class _HeartbeatWorker(CommandWorker):
    async def stop(self):
        try:
            await super().stop()
        finally:
            path = Path(self.service.health.path)
            try:
                info = path.lstat()
                if stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid():
                    path.unlink()
            except FileNotFoundError:
                pass


def build_runtime(profile, *, listeners=(), notifier=None):
    if profile.pool is None:
        if listeners:
            raise ValueError('socket_activation_requires_a_pool_profile')
        return Supervisor(profile.manager)
    base = profile.manager.services[profile.pool.service]
    def factory(worker_id):
        path = base.health.path.replace('{worker_id}', worker_id)
        service = replace(base, name=worker_id, health=replace(base.health, path=path),
                          env=dict(base.env) | {'SERVE_HEARTBEAT_PATH': path})
        return _HeartbeatWorker(service)
    return WorkerPool(factory, listeners, size=profile.pool.size,
                      limits=PoolLimits(profile.pool.max_workers, profile.pool.timeout_start), notifier=notifier)


async def run_profile(profile, *, listeners=()):
    notifier = SystemdNotifier.from_environment() if profile.pool else None
    runtime = build_runtime(profile, listeners=listeners, notifier=notifier)
    target = RuntimeTarget(runtime)
    control = ControlServer(target, profile.runtime) if profile.runtime.directory is not None else None
    loop = asyncio.get_running_loop()
    previous = {}
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            handler = signal.getsignal(sig)
            loop.add_signal_handler(sig, target.stop)
            previous[sig] = handler
        except (NotImplementedError, ValueError):
            pass
    task = None
    try:
        # Authorization/configuration failures must not launch any subprocesses.
        if control:
            await control.start()
        task = asyncio.create_task(runtime.run())
        return await task
    finally:
        target.stop()
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if control:
            await control.close()
        for listener in listeners:
            listener.close()
        for sig, handler in previous.items():
            loop.remove_signal_handler(sig)
            signal.signal(sig, handler)
