"""Real ASGI worker composition and continuous traffic through pool mutations."""

import asyncio
import json
import os
from pathlib import Path
import signal
import sys
import tempfile

from serve_asgi import Config, LifespanError, Listener, Server
from serve_runner import ASGIWorker, CommandWorker, HealthPolicy, ListeningSocket, Service, WorkerPool


def application(name, *, fail=False):
    async def app(scope, receive, send):
        if scope["type"] == "lifespan":
            await receive()
            if fail:
                await send({"type": "lifespan.startup.failed", "message": "warmup refused"})
                return
            await send({"type": "lifespan.startup.complete"})
            await receive()
            await send({"type": "lifespan.shutdown.complete"})
        else:
            await send({"type": "http.response.start", "status": 200})
            await send({"type": "http.response.body", "body": name.encode()})
    return app


async def process_worker():
    server = Server(application(os.environ["SERVE_WORKER_ID"]), Config(lifespan="on", timeout_shutdown=0.1),
                    listener=Listener(fd=int(os.environ["SERVE_LISTEN_FDS"])))
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, server.shutdown)
    task = asyncio.create_task(server.serve())
    ready = asyncio.create_task(server.started.wait())
    path = Path(os.environ["SERVE_HEARTBEAT"])
    try:
        done, _ = await asyncio.wait((task, ready), return_when=asyncio.FIRST_COMPLETED)
        if task in done:
            await task
            raise RuntimeError("worker failed before listening")
        while not task.done():
            temporary = path.with_suffix(".tmp")
            temporary.write_text(json.dumps({"timestamp": loop.time(), "ready": server.status.ready}))
            temporary.replace(path)
            await asyncio.sleep(0.02)
        await task
    finally:
        ready.cancel()
        await asyncio.gather(ready, return_exceptions=True)
        server.shutdown()
        await task


async def request(address):
    reader, writer = await asyncio.open_connection(*address)
    try:
        writer.write(b"GET / HTTP/1.1\r\nHost: fixture\r\nConnection: close\r\n\r\n")
        await writer.drain()
        response = await asyncio.wait_for(reader.read(), 2)
        assert response.startswith(b"HTTP/1.1 200"), response[:64]
        return response.partition(b"\r\n\r\n")[2].decode()
    finally:
        writer.close()
        await writer.wait_closed()


async def traffic(address):
    names = []
    for _ in range(100):
        names.append(await request(address))
        await asyncio.sleep(0.002)
    return names


async def exercise():
    def async_factory(name, *, fail=False):
        return ASGIWorker(lambda fd: Server(application(name, fail=fail), Config(lifespan="on", timeout_shutdown=0.1), listener=Listener(fd=fd)))
    listener = ListeningSocket.tcp()
    pool = WorkerPool(async_factory, [listener], size=2)
    async with pool:
        address, descriptor = listener.address, listener.socket.fileno()
        requests = asyncio.create_task(traffic(address))
        try:
            await pool.scale(3)
            await pool.roll()
            await pool.scale(1)
            old = tuple(pool.workers)
            failed = False
            try:
                await pool.roll(lambda name: async_factory(name, fail=True))
            except LifespanError:
                failed = True
            assert failed and tuple(pool.workers) == old and pool.ready
            assert listener.socket.fileno() == descriptor
            assert len(await requests) == 100
        finally:
            requests.cancel()
            await asyncio.gather(requests, return_exceptions=True)
    assert listener.socket.fileno() == -1
    with tempfile.TemporaryDirectory(prefix="asgi-workers-", dir="/tmp") as temporary:
        directory = Path(temporary)
        def command_factory(name):
            heartbeat = directory / name
            return CommandWorker(Service(name, (sys.executable, "-I", str(Path(__file__).resolve()), "--worker"),
                env={"SERVE_HEARTBEAT": str(heartbeat)},
                health=HealthPolicy(kind="heartbeat", path=str(heartbeat), startup_grace=2, interval=0.02),
                timeout_start=3, timeout_stop=0.3))
        listener = ListeningSocket.tcp()
        pool = WorkerPool(command_factory, [listener], size=2)
        pids = set()
        async with pool:
            requests = asyncio.create_task(traffic(listener.address))
            try:
                pids.update(worker._supervisor.statuses[name].pid for name, worker in pool.workers.items())
                await pool.roll()
                await pool.scale(1)
                pids.update(worker._supervisor.statuses[name].pid for name, worker in pool.workers.items())
                assert len(await requests) == 100
                assert pool.ready
            finally:
                requests.cancel()
                await asyncio.gather(requests, return_exceptions=True)
        assert listener.socket.fileno() == -1
        for pid in pids:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                pass
            else:
                raise AssertionError("worker was not reaped")
    print(json.dumps({"async_asgi_requests": 100, "process_asgi_requests": 100,
                      "scaling": "passed", "rolling": "passed", "warmup_rollback": "passed", "reaping": "passed"}))


if __name__ == "__main__":
    asyncio.run(process_worker() if sys.argv[1:] == ["--worker"] else exercise())
