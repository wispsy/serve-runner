import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import unittest

from serve_runner import HealthPolicy, HealthResult, Manager, ReadinessError, RestartPolicy, Service, Supervisor, load_config


def service(name, code="import time; time.sleep(60)", **kwargs):
    return Service(name, (sys.executable, "-c", code), timeout_stop=0.05, **kwargs)


def policy(**kwargs):
    return HealthPolicy(**({"interval": 0.01, "timeout": 0.05, "startup_grace": 0.03} | kwargs))


class HealthTests(unittest.IsolatedAsyncioTestCase):
    async def until(self, predicate):
        async with asyncio.timeout(3):
            while not predicate():
                await asyncio.sleep(0.005)

    async def start(self, supervisor):
        task = asyncio.create_task(supervisor.run())
        async def cleanup():
            supervisor.stop()
            if not task.done():
                await asyncio.wait_for(task, 3)
        self.addAsyncCleanup(cleanup)
        return task

    async def test_unmeasured_health_is_not_application_readiness(self):
        supervisor = Supervisor(Manager([service("worker")]))
        task = await self.start(supervisor)
        await supervisor.started.wait()
        state = supervisor.statuses["worker"]
        self.assertTrue(state.alive)
        self.assertIsNone(state.ready)
        self.assertIsNone(state.live)
        self.assertFalse(supervisor.ready)
        supervisor.stop()
        self.assertEqual(await task, 0)

    async def test_dependency_waits_for_health_evidence(self):
        released = asyncio.Event()
        async def probe(s, process):
            return HealthResult(True, released.is_set() if s.name == "db" else True, progress=1)
        supervisor = Supervisor(Manager([
            service("web", health=policy(), depends_on=("db",), requires_ready=("db",)),
            service("db", health=policy()),
        ]), health_checks={"web": probe, "db": probe})
        task = await self.start(supervisor)
        await self.until(lambda: supervisor.statuses["db"].alive)
        self.assertNotIn("web", supervisor.processes)
        released.set()
        await asyncio.wait_for(supervisor.started.wait(), 2)
        await self.until(lambda: supervisor.ready)
        self.assertEqual(supervisor.statuses["web"].progress, 1)
        supervisor.stop()
        self.assertEqual(await task, 0)

    async def test_healthy_unready_is_not_a_restart_after_initial_readiness(self):
        ready = True
        async def probe(s, process):
            return HealthResult(True, ready)
        supervisor = Supervisor(Manager([service("worker", health=policy())]), health_checks={"worker": probe})
        task = await self.start(supervisor)
        await self.until(lambda: supervisor.ready)
        pid = supervisor.processes["worker"].pid
        ready = False
        await self.until(lambda: supervisor.statuses["worker"].ready is False)
        await asyncio.sleep(0.05)
        self.assertTrue(supervisor.statuses["worker"].alive)
        self.assertTrue(supervisor.statuses["worker"].live)
        self.assertEqual(supervisor.processes["worker"].pid, pid)
        self.assertEqual(supervisor.statuses["worker"].restarts, 0)
        supervisor.stop()
        await task

    async def test_liveness_failure_is_fatal_even_if_term_handler_exits_zero(self):
        reject = asyncio.Event()
        observed_alive = []
        async def probe(s, process):
            if reject.is_set():
                observed_alive.append(process.returncode is None)
                return HealthResult(False, False, reason="fixture liveness failure")
            return HealthResult(True, True)
        code = "import signal,sys,time; signal.signal(signal.SIGTERM, lambda *_: sys.exit(0)); time.sleep(60)"
        supervisor = Supervisor(Manager([service("worker", code, health=policy(), restart=RestartPolicy.ON_FAILURE, max_restarts=0)]), health_checks={"worker": probe})
        task = await self.start(supervisor)
        await self.until(lambda: supervisor.ready)
        await asyncio.sleep(0.03)
        reject.set()
        self.assertEqual(await asyncio.wait_for(task, 3), 1)
        self.assertTrue(all(observed_alive))
        self.assertIn("liveness", supervisor.statuses["worker"].failure_reason)
        self.assertFalse(supervisor.statuses["worker"].alive)

    async def test_stale_worker_heartbeat_is_detected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "heartbeat.json"
            code = f"import json,time; from pathlib import Path; Path({str(path)!r}).write_text(json.dumps({{'timestamp':time.monotonic(),'ready':True,'progress':7}})); time.sleep(60)"
            supervisor = Supervisor(Manager([service("worker", code, health=policy(kind="heartbeat", path=str(path), startup_grace=0.2, heartbeat_timeout=0.05), restart=RestartPolicy.ON_FAILURE, max_restarts=0)]))
            task = await self.start(supervisor)
            await self.until(lambda: supervisor.ready)
            self.assertEqual(supervisor.statuses["worker"].progress, 7)
            self.assertEqual(await asyncio.wait_for(task, 3), 1)
            self.assertIn("heartbeat", supervisor.statuses["worker"].failure_reason)

    async def test_probe_and_dependency_deadlines_cleanup_started_workers(self):
        async def hanging(s, process):
            await asyncio.Event().wait()
        supervisor = Supervisor(Manager([service("worker", health=policy(timeout=0.01, startup_grace=0.01))]), health_checks={"worker": hanging})
        self.assertEqual(await asyncio.wait_for(supervisor.run(), 3), 1)
        self.assertIn("probe timed out", supervisor.statuses["worker"].failure_reason)

        async def unready(s, process):
            return HealthResult(True, False)
        supervisor = Supervisor(Manager([
            service("db", health=policy(startup_grace=1)),
            service("web", depends_on=("db",), requires_ready=("db",), timeout_start=0.03),
        ]), health_checks={"db": unready})
        with self.assertRaises(ReadinessError):
            await supervisor.run()
        self.assertNotIn("web", supervisor.processes)
        self.assertIsNotNone(supervisor.processes["db"].returncode)

    async def test_stability_resets_unstable_budget_without_erasing_total_restarts(self):
        with tempfile.TemporaryDirectory() as directory:
            count = Path(directory) / "count"
            code = f"import time,sys; from pathlib import Path; p=Path({str(count)!r}); n=int(p.read_text())+1 if p.exists() else 1; p.write_text(str(n)); time.sleep(0.06 if n<3 else 60); sys.exit(1)"
            clock = [100.0]
            async def probe(s, process):
                clock[0] += 0.01
                return HealthResult(True, True)
            item = service("worker", code, health=policy(), restart=RestartPolicy.ON_FAILURE, max_restarts=1, restart_stability=0.015, backoff_initial=0.01, backoff_max=0.01, backoff_jitter=0.5)
            supervisor = Supervisor(Manager([item]), health_checks={"worker": probe}, clock=lambda: clock[0], random_source=lambda: 1.0)
            task = await self.start(supervisor)
            await self.until(lambda: count.exists() and count.read_text() == "3")
            self.assertEqual(supervisor.statuses["worker"].restarts, 2)
            self.assertLessEqual(supervisor._restart_delay(item, 0.01), 0.01)
            supervisor.stop()
            self.assertEqual(await task, 0)

    async def test_tcp_probe_reports_readiness_and_loss_separately(self):
        listener = await asyncio.start_server(lambda r, w: w.close(), "127.0.0.1", 0)
        port = listener.sockets[0].getsockname()[1]
        supervisor = Supervisor(Manager([service("worker", health=policy(kind="tcp", port=port))]))
        task = await self.start(supervisor)
        try:
            await self.until(lambda: supervisor.ready)
            listener.close()
            await listener.wait_closed()
            await self.until(lambda: supervisor.statuses["worker"].ready is False)
            self.assertTrue(supervisor.statuses["worker"].live)
            self.assertTrue(supervisor.statuses["worker"].alive)
        finally:
            listener.close()
            await listener.wait_closed()
            supervisor.stop()
            await task

    async def test_strict_health_configuration(self):
        with self.assertRaises(ValueError):
            HealthResult(False, True)
        for kwargs in ({"timeout": float("nan")}, {"kind": "tcp", "port": True}, {"kind": "heartbeat"}, {"failure_threshold": False}):
            with self.assertRaises(ValueError):
                HealthPolicy(**kwargs)
        with self.assertRaises(ValueError):
            Manager([service("db"), service("web", depends_on=("db",), requires_ready=("db",))])
        with self.assertRaises(ValueError):
            Supervisor(Manager([service("custom", health=policy())]))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "serve.toml"
            path.write_text('[services.worker]\ncommand = ["python", "-c", "pass"]\n[services.worker.health]\nkind = "tcp"\nport = 1234\n')
            self.assertEqual(load_config(path).services["worker"].health.kind, "tcp")
            path.write_text(path.read_text()+'unknown = true\n')
            with self.assertRaises((TypeError, ValueError)):
                load_config(path)
