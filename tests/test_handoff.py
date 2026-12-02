import asyncio
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import time
import unittest

from serve_runner import (AsyncWorker, CommandWorker, HealthPolicy, HealthResult, ListeningSocket,
                          Service, SystemdNotifier, WorkerError, WorkerPool, listeners_from_systemd, load_config)


COMMAND = '''import asyncio,json,os,signal,socket
from pathlib import Path
async def main():
    fd=int(os.environ['SERVE_LISTEN_FDS'].split(',')[0])
    stopped=asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stopped.set)
    async def handle(reader,writer):
        await reader.read(1)
        writer.write(str(os.getpid()).encode())
        await writer.drain()
        writer.close()
        await writer.wait_closed()
    server=await asyncio.start_server(handle,sock=socket.socket(fileno=os.dup(fd)))
    Path(os.environ['READY_DIR'],os.environ['SERVE_WORKER_ID']).write_text(json.dumps({'pid':os.getpid(),'notify':os.environ.get('NOTIFY_SOCKET')}))
    try:
        await stopped.wait()
    finally:
        server.close()
        await server.wait_closed()
asyncio.run(main())
'''


class HandoffTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="pool-", dir="/tmp")
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name)

    async def test_actual_process_handoff_scaling_and_failed_roll(self):
        async def health(service, process):
            path = self.path / service.name
            value = json.loads(path.read_text()) if path.exists() else {}
            return HealthResult(True, value.get("pid") == process.pid)
        def factory(name):
            return CommandWorker(Service(name, (sys.executable, "-I", "-c", COMMAND),
                env={"READY_DIR": str(self.path), "NOTIFY_SOCKET": "/must-not-inherit"},
                health=HealthPolicy(interval=0.01, timeout=0.1, startup_grace=1),
                timeout_start=2, timeout_stop=0.1), health_check=health)
        listener = ListeningSocket.tcp()
        address, descriptor = listener.address, listener.socket.fileno()
        pool = WorkerPool(factory, [listener])
        self.addAsyncCleanup(pool.close)
        await pool.start()
        await pool.scale(2)
        async def request():
            reader, writer = await asyncio.open_connection(*address)
            writer.write(b"x")
            await writer.drain()
            result = int(await asyncio.wait_for(reader.read(), 1))
            writer.close()
            await writer.wait_closed()
            return result
        pids = {worker._supervisor.statuses[name].pid for name, worker in pool.workers.items()}
        self.assertIn(await request(), pids)
        for name in pool.workers:
            self.assertIsNone(json.loads((self.path / name).read_text())["notify"])
        old = tuple(pool.workers)
        def failing(name):
            return CommandWorker(Service(name, (sys.executable, "-c", "raise SystemExit(2)"),
                health=HealthPolicy(), timeout_stop=0.05), health_check=health)
        with self.assertRaises(WorkerError):
            await pool.roll(failing)
        self.assertEqual(tuple(pool.workers), old)
        self.assertIn(await request(), pids)
        await pool.roll()
        replacements = {worker._supervisor.statuses[name].pid for name, worker in pool.workers.items()}
        self.assertFalse(pids & replacements)
        self.assertIn(await request(), replacements)
        self.assertEqual(listener.socket.fileno(), descriptor)
        for pid in pids:
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)
        await pool.close()
        for pid in replacements:
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)
        self.assertEqual(listener.socket.fileno(), -1)

    async def test_unix_ownership_and_replacement(self):
        path = self.path / "server.sock"
        listener = ListeningSocket.unix(path)
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        duplicate = ListeningSocket.duplicate(listener.socket)
        duplicate.close()
        self.assertTrue(path.exists())
        path.unlink()
        path.write_text("replacement")
        listener.close()
        self.assertEqual(path.read_text(), "replacement")
        with self.assertRaises(OSError):
            ListeningSocket.unix(path)
        self.assertEqual(path.read_text(), "replacement")

    async def test_systemd_activation_adopts_only_matching_process(self):
        environment = {"LISTEN_PID": "0", "LISTEN_FDS": "1", "LISTEN_FDNAMES": "http"}
        self.assertEqual(listeners_from_systemd(environment=environment), ())
        self.assertEqual(environment, {})
        with self.assertRaises(ValueError):
            listeners_from_systemd(environment={"LISTEN_PID": str(os.getpid()), "LISTEN_FDS": "129"})
        listener = ListeningSocket.tcp()
        self.addCleanup(listener.close)
        code = '''import os,socket,sys
from serve_runner import listeners_from_systemd
fd=int(sys.argv[1])
if fd != 3:
    os.dup2(fd,3)
    os.close(fd)
os.environ.update(LISTEN_PID=str(os.getpid()),LISTEN_FDS='1')
listeners=listeners_from_systemd()
assert len(listeners)==1 and not os.get_inheritable(3)
assert 'LISTEN_PID' not in os.environ
listeners[0].close()
try:
    os.fstat(3)
except OSError:
    pass
else:
    raise AssertionError('descriptor leaked')
'''
        child = await asyncio.create_subprocess_exec(sys.executable, "-I", "-c", code, str(listener.socket.fileno()),
                                                     pass_fds=(listener.socket.fileno(),), stderr=asyncio.subprocess.PIPE)
        _, errors = await asyncio.wait_for(child.communicate(), 3)
        self.assertEqual(child.returncode, 0, errors)
        self.assertGreaterEqual(listener.socket.fileno(), 0)

    async def test_readiness_watchdog_and_stopping_datagrams(self):
        async def workload(listeners, ready, stopped):
            ready.set()
            await stopped.wait()
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sink:
            path = self.path / "notify.sock"
            sink.bind(str(path))
            sink.setblocking(False)
            notifier = SystemdNotifier(str(path), watchdog_interval=0.01)
            pool = WorkerPool(lambda name: AsyncWorker(workload), notifier=notifier, size=0)
            self.addAsyncCleanup(pool.close)
            await pool.start()
            self.assertFalse(pool.ready)
            await pool.scale(1)
            loop = asyncio.get_running_loop()
            self.assertEqual(await loop.sock_recv(sink, 128), b"READY=1")
            self.assertEqual(await asyncio.wait_for(loop.sock_recv(sink, 128), 0.5), b"WATCHDOG=1")
            await pool.scale(0)
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(loop.sock_recv(sink, 128), 0.03)
            await pool.close()
            self.assertEqual(await loop.sock_recv(sink, 128), b"STOPPING=1")
        notifier = SystemdNotifier.from_environment({"WATCHDOG_USEC": "20000", "WATCHDOG_PID": str(os.getpid())})
        self.assertEqual(notifier.watchdog_interval, 0.01)
        self.assertIsNone(SystemdNotifier.from_environment({"WATCHDOG_USEC": "20000", "WATCHDOG_PID": "0"}).watchdog_interval)

    async def test_descriptor_toml_validation(self):
        path = self.path / "serve.toml"
        path.write_text('[services.test]\ncommand=["true"]\npass_fds=[3]\nunset_env=["NOTIFY_SOCKET"]\n')
        service = load_config(path).services["test"]
        self.assertEqual(service.pass_fds, (3,))
        self.assertEqual(service.unset_env, ("NOTIFY_SOCKET",))
        path.write_text('[services.test]\ncommand=["true"]\npass_fds=[true]\n')
        with self.assertRaises(ValueError):
            load_config(path)

    async def test_shared_listener_probe_cannot_claim_worker_readiness(self):
        listener = ListeningSocket.tcp()
        self.addCleanup(listener.close)
        worker = CommandWorker(Service("test", (sys.executable, "-c", "pass"),
            health=HealthPolicy(kind="tcp", port=listener.address[1])))
        with self.assertRaisesRegex(ValueError, "shared listener"):
            await worker.start((listener,))
        self.assertIsNone(worker._task)

    async def test_old_heartbeat_cannot_warm_a_new_process(self):
        path = self.path / "heartbeat.json"
        path.write_text(json.dumps({"timestamp": time.monotonic(), "ready": True}))
        worker = CommandWorker(Service("test", (sys.executable, "-c", "import time; time.sleep(10)"),
            health=HealthPolicy(kind="heartbeat", path=str(path), interval=0.01, startup_grace=0.04),
            timeout_start=0.5, timeout_stop=0.03))
        self.addAsyncCleanup(worker.stop)
        with self.assertRaises(WorkerError):
            await worker.start(())
        self.assertFalse(worker.ready)
