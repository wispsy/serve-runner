"""Bounded worker/supervisor death, OS-owner cleanup and resource trend profile."""

import argparse
import asyncio
from dataclasses import asdict
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile

from serve_runner import (HealthPolicy, HealthResult, ListeningSocket, Manager, ResourcePolicy,
                          RestartPolicy, Service, Supervisor, resource_capabilities, resource_snapshot)

ECHO = '''import asyncio,json,os,resource,socket,sys
from pathlib import Path
async def main():
    async def echo(reader,writer):
        data=await reader.read(16)
        writer.write(data)
        await writer.drain()
        writer.close()
        await writer.wait_closed()
    server=await asyncio.start_server(echo,sock=socket.socket(fileno=os.dup(int(sys.argv[1]))))
    target=Path(sys.argv[2]); temporary=target.with_suffix('.tmp')
    temporary.write_text(json.dumps({'pid':os.getpid(),'open_limit':resource.getrlimit(resource.RLIMIT_NOFILE)[0]}))
    temporary.replace(target)
    async with server: await server.serve_forever()
asyncio.run(main())
'''

TREE = '''import json,os,signal,socket,subprocess,sys,time
from pathlib import Path
listener=socket.socket(); listener.bind(('127.0.0.1',0)); listener.listen(4)
grandchild=subprocess.Popen([sys.executable,'-I','-c','import time; time.sleep(60)'])
def stop(*args):
    grandchild.wait(timeout=2)
    listener.close()
    raise SystemExit(0)
signal.signal(signal.SIGTERM,stop)
target=Path(sys.argv[1]); temporary=target.with_suffix('.tmp')
temporary.write_text(json.dumps({'worker':os.getpid(),'descendant':grandchild.pid,'port':listener.getsockname()[1]})); temporary.replace(target)
while True: time.sleep(0.1)
'''

OWNER = '''import sys
from serve_runner import Manager,ResourcePolicy,Service,Supervisor
service=Service('tree',(sys.executable,'-I','-c',sys.argv[2],sys.argv[1]),timeout_stop=0.5,resources=ResourcePolicy(max_open_files=64))
raise SystemExit(Supervisor(Manager([service])).run_sync())
'''


async def wait(predicate, timeout=8):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.01)


def running(pid):
    try:
        if sys.platform.startswith("linux"):
            state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
            return state != "Z"
        os.kill(pid, 0)
        status = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], text=True, capture_output=True, check=False)
        return status.returncode == 0 and not status.stdout.strip().startswith("Z")
    except (ProcessLookupError, FileNotFoundError):
        return False


def signal_owned_group(receipt, sig):
    group = receipt["worker"]
    if type(group) is not int or group <= 1:
        raise ValueError("invalid fixture process group")
    # Confirm a recorded fixture member still belongs to this owned group.
    for member in (receipt["worker"], receipt["descendant"]):
        try:
            if os.getpgid(member) == group:
                os.killpg(group, sig)
                return
        except ProcessLookupError:
            pass


async def supervisor_death(directory, *, abrupt):
    path = directory / ("abrupt.json" if abrupt else "graceful.json")
    receipt = None
    with (directory / "fixture.log").open("a") as log:
        process = await asyncio.create_subprocess_exec(sys.executable, "-I", "-c", OWNER, str(path), TREE,
                                                      stdout=log, stderr=log, start_new_session=True)
        try:
            await wait(path.exists)
            receipt = json.loads(path.read_text())
            process.kill() if abrupt else process.terminate()
            await asyncio.wait_for(process.wait(), 5)
            if abrupt:
                assert running(receipt["worker"])
                with socket.create_connection(("127.0.0.1", receipt["port"]), timeout=1):
                    pass
                # Emulate the enclosing OS/systemd owner, not a surviving supervisor.
                signal_owned_group(receipt, signal.SIGTERM)
            await wait(lambda: not running(receipt["worker"]) and not running(receipt["descendant"]))
        finally:
            if process.returncode is None:
                process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), 3)
                except TimeoutError:
                    process.kill()
                    await process.wait()
            if receipt is not None:
                signal_owned_group(receipt, signal.SIGKILL)
    return "enclosing_owner_cleanup_passed" if abrupt else "supervisor_group_cleanup_passed"


async def echo(address):
    reader, writer = await asyncio.open_connection(*address)
    try:
        writer.write(b"probe")
        await writer.drain()
        assert await asyncio.wait_for(reader.read(), 2) == b"probe"
    finally:
        writer.close()
        await writer.wait_closed()


async def recovery(directory, cycles, seconds):
    before, baseline_tasks = resource_snapshot(), len(asyncio.all_tasks())
    listener, ready = ListeningSocket.tcp(), directory / "worker.json"
    async def health(service, process):
        value = json.loads(ready.read_text()) if ready.exists() else {}
        return HealthResult(True, value.get("pid") == process.pid)
    service = Service("echo", (sys.executable, "-I", "-c", ECHO, str(listener.socket.fileno()), str(ready)),
        pass_fds=(listener.socket.fileno(),), resources=ResourcePolicy(max_open_files=64),
        restart=RestartPolicy.ON_FAILURE, max_restarts=cycles, backoff_initial=0.005, backoff_max=0.01, backoff_jitter=0,
        health=HealthPolicy(interval=0.02, timeout=0.1, startup_grace=2), timeout_stop=0.1)
    supervisor = Supervisor(Manager([service]), health_checks={"echo": health})
    task = asyncio.create_task(supervisor.run())
    generations, requests = set(), 0
    try:
        await wait(lambda: supervisor.ready)
        assert json.loads(ready.read_text())["open_limit"] == 64
        for index in range(cycles):
            await echo(listener.address)
            requests += 1
            process = supervisor.processes["echo"]
            generations.add(process.pid)
            process.kill()
            await wait(lambda: supervisor.ready and supervisor.statuses["echo"].restarts >= index + 1 and supervisor.processes["echo"].pid != process.pid)
        generations.add(supervisor.processes["echo"].pid)
        deadline = asyncio.get_running_loop().time() + seconds
        while asyncio.get_running_loop().time() < deadline:
            await echo(listener.address)
            requests += 1
            await asyncio.sleep(0.01)
    finally:
        supervisor.stop()
        await asyncio.wait_for(task, 5)
        listener.close()
    await asyncio.sleep(0.02)
    after = resource_snapshot()
    assert len(asyncio.all_tasks()) <= baseline_tasks + 2
    if before.open_descriptors is not None and after.open_descriptors is not None:
        assert after.open_descriptors <= before.open_descriptors + 8
    assert after.self_peak_rss_bytes <= before.self_peak_rss_bytes + 32 * 1024 * 1024
    assert all(not running(pid) for pid in generations)
    return {"cycles": cycles, "seconds": seconds, "requests": requests, "generations": len(generations),
            "before": asdict(before), "after": asdict(after), "descriptor_growth_budget": 8,
            "self_peak_rss_growth_budget_bytes": 32 * 1024 * 1024, "task_growth_budget": 2}


async def cpu_ceiling():
    supervisor = Supervisor(Manager([Service("cpu", (sys.executable, "-I", "-c", "while True: pass"),
        resources=ResourcePolicy(max_cpu_seconds=1, max_open_files=64), timeout_stop=0.1)]))
    assert await asyncio.wait_for(supervisor.run(), 8) == 1
    assert supervisor.statuses["cpu"].returncode != 0
    return "enforced"


async def memory_ceiling(directory):
    if not resource_capabilities()["address_space"]:
        return "not_qualified_on_this_platform"
    path = directory / "memory.json"
    code = '''import json,sys
from pathlib import Path
try:
    value=bytearray(256*1024*1024)
except MemoryError:
    Path(sys.argv[1]).write_text(json.dumps({'bounded':True}))
else:
    raise AssertionError('address space ceiling was not enforced')
'''
    supervisor = Supervisor(Manager([Service("memory", (sys.executable, "-I", "-c", code, str(path)),
        resources=ResourcePolicy(max_address_space_bytes=128 * 1024 * 1024), timeout_stop=0.1)]))
    assert await asyncio.wait_for(supervisor.run(), 5) == 0
    assert json.loads(path.read_text())["bounded"]
    return "enforced"


async def run(cycles, seconds):
    with tempfile.TemporaryDirectory(prefix="runner-crash-", dir="/tmp") as temporary:
        directory = Path(temporary)
        result = {"capabilities": resource_capabilities(), "recovery": await recovery(directory, cycles, seconds),
                  "supervisor_term": await supervisor_death(directory, abrupt=False),
                  "supervisor_kill": await supervisor_death(directory, abrupt=True),
                  "cpu_ceiling": await cpu_ceiling(), "address_space_ceiling": await memory_ceiling(directory)}
        try:
            result["source_commit"] = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, stderr=subprocess.DEVNULL).strip()
        except (OSError, subprocess.CalledProcessError):
            result["source_commit"] = None
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--cycles", type=int, default=5)
    parser.add_argument("--seconds", type=float, default=2)
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    if not 1 <= arguments.cycles <= 200 or not 0 < arguments.seconds <= 600:
        parser.error("cycles must fit 1-200 and seconds must fit (0,600]")
    arguments.output.parent.mkdir(parents=True, exist_ok=True)
    try:
        result = asyncio.run(run(arguments.cycles, arguments.seconds))
    except Exception as error:
        arguments.output.write_text(json.dumps({"cycles": arguments.cycles, "seconds": arguments.seconds,
                                               "failure_type": type(error).__name__}) + "\n")
        raise
    arguments.output.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({"cycles": arguments.cycles, "seconds": arguments.seconds, "status": "passed",
                      "cpu_ceiling": result["cpu_ceiling"], "address_space_ceiling": result["address_space_ceiling"]}))
