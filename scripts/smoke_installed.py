import sys
import asyncio
import serve_runner
assert "site-packages" in serve_runner.__file__
manager = serve_runner.Manager([serve_runner.Service("once", (sys.executable, "-c", "pass"))])
assert [service.name for service in manager.start_order] == ["once"]
supervisor = serve_runner.Supervisor(manager)
assert asyncio.run(supervisor.run()) == 0
assert supervisor.processes["once"].returncode == 0
