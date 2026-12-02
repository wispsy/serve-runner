import sys
import asyncio
import serve_runner
assert "site-packages" in serve_runner.__file__
manager = serve_runner.Manager([serve_runner.Service("once", (sys.executable, "-c", "pass"))])
assert [service.name for service in manager.start_order] == ["once"]
supervisor = serve_runner.Supervisor(manager)
assert asyncio.run(supervisor.run()) == 0
assert supervisor.processes["once"].returncode == 0

import subprocess
import sys
result = subprocess.run([sys.executable, "-I", "-m", 'serve_runner', *['validate', '/missing/serve.toml']], capture_output=True)
assert result.returncode == 2

import json
import os
from pathlib import Path
import signal
import tempfile

async def cli_profile():
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        config = root / "serve.toml"
        config.write_text('[services.once]\ncommand = ' + json.dumps([sys.executable, "-c", "raise SystemExit(7)"]))
        result = await asyncio.create_subprocess_exec(sys.executable, "-I", "-m", "serve_runner", "start", str(config))
        assert await asyncio.wait_for(result.wait(), 5) == 1
        ready, stopped = root / "ready", root / "stopped"
        command = f"import os,signal,sys,time; from pathlib import Path; signal.signal(signal.SIGTERM, lambda *_: (Path({str(stopped)!r}).touch(), sys.exit(0))); Path({str(ready)!r}).write_text(str(os.getpid())); time.sleep(60)"
        config.write_text('[services.once]\ncommand = ' + json.dumps([sys.executable, "-c", command]) + '\ntimeout_stop = 0.2\n')
        process = await asyncio.create_subprocess_exec(sys.executable, "-I", "-m", "serve_runner", "start", str(config))
        try:
            async with asyncio.timeout(5):
                while not ready.exists():
                    await asyncio.sleep(0.01)
            process.send_signal(signal.SIGTERM)
            assert await asyncio.wait_for(process.wait(), 5) == 0
            assert stopped.exists()
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
                if ready.exists():
                    try:
                        os.kill(int(ready.read_text()), signal.SIGKILL)
                    except ProcessLookupError:
                        pass
asyncio.run(cli_profile())

async def health_profile():
    from serve_runner import HealthPolicy, HealthResult
    async def probe(service, process):
        return HealthResult(True, True, progress=1)
    item = serve_runner.Service("healthy", (sys.executable, "-c", "import time; time.sleep(60)"), health=HealthPolicy(interval=0.01), timeout_stop=0.1)
    runtime = serve_runner.Supervisor(serve_runner.Manager([item]), health_checks={"healthy": probe})
    task = asyncio.create_task(runtime.run())
    try:
        async with asyncio.timeout(5):
            while not runtime.ready:
                await asyncio.sleep(0.01)
        assert runtime.statuses["healthy"].progress == 1
    finally:
        runtime.stop()
        assert await asyncio.wait_for(task, 5) == 0
asyncio.run(health_profile())

async def ipc_profile():
    from serve_runner import IPCClient, IPCServer
    with tempfile.TemporaryDirectory(prefix="ipc-") as directory:
        path = Path(directory) / "events.sock"
        credentials = {"one": b"a" * 32, "two": b"b" * 32}
        async with IPCServer(path, credentials):
            async with await IPCClient.connect(path, "one", credentials["one"]) as first:
                async with await IPCClient.connect(path, "two", credentials["two"]) as second:
                    await first.subscribe("events")
                    report = await second.publish("events", b"installed")
                    assert report.accepted == 1
                    assert (await first.receive()).payload == b"installed"
        assert not path.exists()
asyncio.run(ipc_profile())

with tempfile.TemporaryDirectory() as root:
    from serve_runner import SQLiteJobQueue, SQLiteScheduler, Schedule
    with SQLiteJobQueue(Path(root) / "scheduled.db", clock=lambda: 100) as queue:
        scheduler = SQLiteScheduler(queue)
        scheduler.register(Schedule("installed", "example", b"", 100, interval_seconds=60))
        assert len(scheduler.tick().submitted) == 1
        assert not scheduler.tick().submitted

from serve_runner import generate_nginx
assert "proxy_http_version 1.1" in generate_nginx()
result = subprocess.run([sys.executable, "-I", "-m", "serve_runner", "generate", "nginx"], capture_output=True)
assert result.returncode == 0 and b"X-Forwarded-For $remote_addr" in result.stdout
