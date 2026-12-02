"""Installed optional signaling services, independent recovery and real browsers."""

import argparse
import asyncio
from dataclasses import asdict
import hashlib
import importlib.util
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import signal
import subprocess
import sys
import tempfile
import time
import traceback

from serve_runner import CommandWorker, HealthPolicy, HealthResult, PoolLimits, Service, WorkerPool
from serve_runner.connectivity import CapabilityProbe, EndpointWorker


def load_browser_profile(source):
    path = source / "scripts" / "qualify_signaling.py"
    spec = importlib.util.spec_from_file_location("signaling_browser_profile", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


async def run(report, source):
    import serve_gateway
    import serve_runner
    assert all("site-packages" in package.__file__ for package in (serve_gateway, serve_runner)), "normal installed packages required"
    profile = load_browser_profile(source)
    report["gateway_source"] = subprocess.check_output(["git", "-C", str(source), "rev-parse", "HEAD"], text=True).strip()
    with tempfile.TemporaryDirectory(prefix="connectivity-topology-", dir="/tmp") as temporary:
        root = Path(temporary)
        manifest = profile.fixture_manifest()
        credentials = root / "manifest.json"
        credentials.write_text(json.dumps(manifest))
        credentials.chmod(0o600)
        entries, pids = {}, set()

        async def health(origin):
            return await asyncio.to_thread(profile.http, origin, "/health")

        def factory(name):
            def command(listener):
                origin = "http://127.0.0.1:" + str(listener.address[1])
                async def check(service, process):
                    value = await health(origin)
                    ready = value["pid"] == process.pid and value["ready"] is True
                    ready = ready and {"discovery", "browser-signaling"} <= set(value["capabilities"])
                    return HealthResult(value["live"] is True, ready)
                worker = CommandWorker(Service(name,
                    (sys.executable, "-I", "-m", "serve_gateway.signaling_demo", "--manifest", str(credentials),
                     "--inherited", "--ready", str(root / (name + ".ready")),
                     "--heartbeat", str(root / (name + ".heartbeat")),
                     "--negotiation-timeout", "5", "--qualification-controls"),
                    health=HealthPolicy(kind="custom", interval=0.05, timeout=1, startup_grace=5, failure_threshold=3),
                    restart="on-failure", max_restarts=2, backoff_initial=0.05, backoff_max=0.1,
                    timeout_start=10, timeout_stop=2), health_check=check)
                entries[name] = {"origin": origin, "command": worker}
                return worker
            return EndpointWorker(command)

        async def capability(origin):
            async def check():
                value = await health(origin)
                return value["ready"] is True and "browser-signaling" in value["capabilities"]
            return await CapabilityProbe("browser-signaling", check, enabled=True, timeout=2)()

        pool = WorkerPool(factory, size=1, limits=PoolLimits(max_workers=2, timeout_start=15))
        async with pool:
            primary_name, primary = next(iter(pool.workers.items()))
            origin = entries[primary_name]["origin"]
            primary_pid = (await health(origin))["pid"]
            pids.add(primary_pid)
            report["signaling_capability"] = asdict(await capability(origin))
            assert report["signaling_capability"]["available"]
            # No provider, command, package or infrastructure is selected by this probe.
            report["relay_capability"] = asdict(await CapabilityProbe("relay")())

            async def interruption():
                address = primary.address
                await pool.scale(2)
                second_name, second = list(pool.workers.items())[1]
                second_origin = entries[second_name]["origin"]
                assert primary.address == address and second.address != address
                assert (await capability(second_origin)).available
                command = entries[second_name]["command"]
                process = command._supervisor.processes[second_name]
                old_pid = process.pid
                pids.add(old_pid)
                process.send_signal(signal.SIGKILL)
                async with asyncio.timeout(10):
                    while True:
                        status = command._supervisor.statuses[second_name]
                        if status.restarts == 1 and status.pid != old_pid and second.ready:
                            break
                        await asyncio.sleep(0.02)
                pids.add(status.pid)
                assert (await capability(second_origin)).available
                healthy = await health(origin)
                assert healthy["pid"] == primary_pid and healthy["ready"] and healthy["peers"] == 3
                assert pool.ready and primary.address == address
                await pool.scale(1)
                assert second.address is None and primary.address == address and pool.ready
                return {"scale_up": 2, "scale_down": 1, "secondary_crashes": 1,
                        "secondary_restarts": status.restarts, "primary_pid_unchanged": True,
                        "primary_browser_sessions_retained": 3, "distinct_affinity_endpoints": True}

            report["browsers"] = {}
            async with asyncio.timeout(90):
                await profile.exercise_browsers(origin, manifest, report=report["browsers"], interruption=interruption)
            # An idle owner can be rolled; active signaling sessions are not migrated.
            await pool.roll()
            replacement_name, replacement = next(iter(pool.workers.items()))
            replacement_origin = entries[replacement_name]["origin"]
            assert replacement is not primary and primary.address is None
            assert (await capability(replacement_origin)).available
            pids.add((await health(replacement_origin))["pid"])
            report["idle_owner_replacement"] = "ready on a fresh affinity endpoint"
        for pid in pids:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                continue
            raise AssertionError("owned process was not reaped")
        assert not list(root.glob("*.ready")) and not list(root.glob("*.heartbeat"))
        report["cleanup"] = {"reaped_processes": len(pids), "owned_receipts_removed": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gateway-source", type=Path, required=True, help="explicit checked-out development browser profile")
    parser.add_argument("--output", type=Path, default=Path("reports/connectivity.json"))
    args = parser.parse_args()
    report = {"passed": False, "python": platform.python_version(), "platform": platform.platform(),
              "playwright": version("playwright"),
              "source": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()}
    with Path(__file__).open("rb") as profile:
        report["profile_sha256"] = hashlib.file_digest(profile, "sha256").hexdigest()
    start = time.monotonic()
    try:
        asyncio.run(run(report, args.gateway_source.resolve()))
        report["passed"] = True
    except Exception as exc:
        report["failure"] = type(exc).__name__
        report["failure_location"] = [{"function": frame.name, "line": frame.lineno}
            for frame in traceback.extract_tb(exc.__traceback__)
            if frame.filename.endswith(("qualify_connectivity.py", "qualify_signaling.py"))]
    finally:
        report["elapsed_seconds"] = round(time.monotonic() - start, 3)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report))
    if not report["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
