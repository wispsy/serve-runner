import asyncio
from pathlib import Path
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from serve_runner import Manager, RestartPolicy, Service, ServiceState, Supervisor


def python_service(name, code, **kwargs):
    return Service(name, (sys.executable, "-c", code), **kwargs)


class SupervisorTests(unittest.IsolatedAsyncioTestCase):
    async def wait_until(self, predicate):
        async with asyncio.timeout(5):
            while not predicate():
                await asyncio.sleep(0.01)

    async def test_one_shots_spawn_in_dependency_order_and_are_reaped(self):
        supervisor = Supervisor(Manager([
            python_service("web", "pass", depends_on=("db",)), python_service("db", "pass")
        ]))
        self.assertEqual(await asyncio.wait_for(supervisor.run(), 5), 0)
        self.assertEqual(list(supervisor.processes), ["db", "web"])
        self.assertTrue(all(p.returncode == 0 for p in supervisor.processes.values()))
        self.assertTrue(all(s.state == ServiceState.EXITED for s in supervisor.statuses.values()))
        with self.assertRaises(RuntimeError):
            await supervisor.run()

    async def test_on_failure_restarts_until_success(self):
        with tempfile.TemporaryDirectory() as directory:
            counter = Path(directory) / "attempts"
            code = f"from pathlib import Path; import sys; p=Path({str(counter)!r}); n=int(p.read_text())+1 if p.exists() else 1; p.write_text(str(n)); sys.exit(0 if n==3 else 7)"
            service = python_service("worker", code, restart=RestartPolicy.ON_FAILURE, max_restarts=2, backoff_initial=0.01, backoff_max=0.02)
            supervisor = Supervisor(Manager([service]))
            self.assertEqual(await asyncio.wait_for(supervisor.run(), 5), 0)
            self.assertEqual(counter.read_text(), "3")
            self.assertEqual(supervisor.statuses["worker"].restarts, 2)
            self.assertEqual(supervisor.statuses["worker"].returncode, 0)

    async def test_failure_and_always_restart_exhaustion_are_nonzero(self):
        for policy, code, restarts in [(RestartPolicy.NEVER, "raise SystemExit(7)", 0),
                                        (RestartPolicy.ON_FAILURE, "raise SystemExit(7)", 1),
                                        (RestartPolicy.ALWAYS, "pass", 1)]:
            service = python_service("worker", code, restart=policy, max_restarts=1, backoff_initial=0.01)
            supervisor = Supervisor(Manager([service]))
            self.assertEqual(await asyncio.wait_for(supervisor.run(), 5), 1)
            self.assertEqual(supervisor.statuses["worker"].restarts, restarts)
            self.assertIsNotNone(supervisor.statuses["worker"].failure_reason)

    async def test_clean_exit_is_not_restarted_on_failure_policy(self):
        supervisor = Supervisor(Manager([python_service("once", "pass", restart=RestartPolicy.ON_FAILURE)]))
        self.assertEqual(await supervisor.run(), 0)
        self.assertEqual(supervisor.statuses["once"].restarts, 0)

    async def test_partial_start_failure_cleans_existing_process(self):
        supervisor = Supervisor(Manager([
            python_service("first", "import time; time.sleep(60)", timeout_stop=0.05),
            Service("missing", ("/missing/serve-runtime-executable",), depends_on=("first",)),
        ]))
        with self.assertRaises(FileNotFoundError):
            await asyncio.wait_for(supervisor.run(), 5)
        self.assertIsNotNone(supervisor.processes["first"].returncode)
        self.assertEqual(supervisor.statuses["first"].state, ServiceState.STOPPED)
        self.assertEqual(supervisor.statuses["missing"].state, ServiceState.FAILED)

    async def test_cancellation_reaps_the_running_child(self):
        supervisor = Supervisor(Manager([python_service("worker", "import time; time.sleep(60)", timeout_stop=0.05)]))
        task = asyncio.create_task(supervisor.run())
        await asyncio.wait_for(supervisor.started.wait(), 5)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, 5)
        self.assertIsNotNone(supervisor.processes["worker"].returncode)
        self.assertEqual(supervisor.statuses["worker"].state, ServiceState.STOPPED)

    async def test_cancellation_during_process_creation_retains_ownership(self):
        created, release = asyncio.Event(), asyncio.Event()
        original = asyncio.create_subprocess_exec

        async def delayed_creation(*args, **kwargs):
            process = await original(*args, **kwargs)
            created.set()
            await release.wait()
            return process

        supervisor = Supervisor(Manager([python_service("worker", "import time; time.sleep(60)", timeout_stop=0.05)]))
        with patch("serve_runner.supervisor.asyncio.create_subprocess_exec", delayed_creation):
            task = asyncio.create_task(supervisor.run())
            await asyncio.wait_for(created.wait(), 5)
            task.cancel()
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(task, 5)
        self.assertIsNotNone(supervisor.processes["worker"].returncode)

    async def test_stop_interrupts_restart_backoff(self):
        supervisor = Supervisor(Manager([python_service("worker", "raise SystemExit(1)", restart=RestartPolicy.ALWAYS, backoff_initial=5, backoff_max=5)]))
        task = asyncio.create_task(supervisor.run())
        await self.wait_until(lambda: supervisor.statuses["worker"].state == ServiceState.FAILED)
        supervisor.stop()
        self.assertEqual(await asyncio.wait_for(task, 1), 0)
        self.assertEqual(supervisor.statuses["worker"].restarts, 0)

    async def test_environment_cwd_and_arguments_are_literal(self):
        with tempfile.TemporaryDirectory() as directory:
            literal = "$HOME; touch unexpected"
            code = "import os,sys; from pathlib import Path; Path('result').write_text(os.environ['SERVE_EXAMPLE']+'\\n'+sys.argv[1])"
            service = Service("once", (sys.executable, "-c", code, literal), env={"SERVE_EXAMPLE": "inherited-override"}, cwd=directory)
            self.assertEqual(await Supervisor(Manager([service])).run(), 0)
            self.assertEqual((Path(directory) / "result").read_text(), "inherited-override\n" + literal)
            self.assertFalse((Path(directory) / "unexpected").exists())

    @unittest.skipUnless(os.name == "posix", "POSIX process groups and signals")
    async def test_ignored_termination_escalates_to_kill(self):
        with tempfile.TemporaryDirectory() as directory:
            ready = Path(directory) / "ready"
            code = f"import signal,time; from pathlib import Path; signal.signal(signal.SIGTERM, signal.SIG_IGN); Path({str(ready)!r}).touch(); time.sleep(60)"
            supervisor = Supervisor(Manager([python_service("worker", code, timeout_stop=0.05)]))
            task = asyncio.create_task(supervisor.run())
            await self.wait_until(ready.exists)
            start = time.monotonic()
            supervisor.stop()
            self.assertEqual(await asyncio.wait_for(task, 2), 0)
            self.assertLess(time.monotonic() - start, 1)
            self.assertEqual(supervisor.processes["worker"].returncode, -signal.SIGKILL)

    @unittest.skipUnless(os.name == "posix", "POSIX process groups")
    async def test_leader_exit_terminates_remaining_descendant(self):
        with tempfile.TemporaryDirectory() as directory:
            ready, stopped = Path(directory) / "ready", Path(directory) / "stopped"
            child = f"import signal,time,sys; from pathlib import Path; signal.signal(signal.SIGTERM, lambda *_: (Path({str(stopped)!r}).touch(), sys.exit(0))); Path({str(ready)!r}).touch(); time.sleep(60)"
            leader = f"import subprocess,sys,time; from pathlib import Path; subprocess.Popen([sys.executable,'-c',{child!r}]); p=Path({str(ready)!r}); exec('while not p.exists(): time.sleep(0.01)')"
            supervisor = Supervisor(Manager([python_service("leader", leader, timeout_stop=0.1)]))
            self.assertEqual(await asyncio.wait_for(supervisor.run(), 5), 0)
            self.assertTrue(stopped.exists(), "descendant did not receive group termination")

    @unittest.skipUnless(os.name == "posix", "POSIX signal delivery")
    async def test_shutdown_is_reverse_dependency_order(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            def command(name):
                return f"import signal,time; from pathlib import Path; signal.signal(signal.SIGTERM, lambda *_: (Path({str(base / 'order')!r}).open('a').write({name!r}+'\\n'), exit(0))); Path({str(base / name)!r}).touch(); time.sleep(60)"
            supervisor = Supervisor(Manager([python_service("web", command("web"), depends_on=("db",), timeout_stop=0.2), python_service("db", command("db"), timeout_stop=0.2)]))
            task = asyncio.create_task(supervisor.run())
            await self.wait_until(lambda: (base / "web").exists() and (base / "db").exists())
            supervisor.stop()
            self.assertEqual(await asyncio.wait_for(task, 3), 0)
            self.assertEqual((base / "order").read_text(), "web\ndb\n")

    def test_cli_runs_a_one_shot_topology(self):
        with tempfile.TemporaryDirectory() as directory:
            import json
            path = Path(directory) / "serve.toml"
            path.write_text('[services.once]\ncommand = ' + json.dumps([sys.executable, "-c", "pass"]))
            result = subprocess.run([sys.executable, "-m", "serve_runner", "start", str(path)], capture_output=True, timeout=5)
            self.assertEqual(result.returncode, 0, result.stderr)
