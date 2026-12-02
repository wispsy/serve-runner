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
