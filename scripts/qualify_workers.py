"""Real ASGI worker composition and continuous traffic through pool mutations."""

import asyncio
from contextlib import suppress
import json
import os
from pathlib import Path
import signal
import sys
import tempfile

from serve_runner import ASGIWorker, CommandWorker, HealthPolicy, ListeningSocket, Service, WorkerPool

REQUEST_TIMEOUT = 2.0
MAX_ATTEMPTS = 3
MAX_RETRIES = 10


class BeforeResponseClosed(ConnectionError):
    """A read-only probe's transport closed before any response was observed."""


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
            body = name.encode()
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"content-length", str(len(body)).encode())]})
            await send({"type": "http.response.body", "body": body})
    return app


async def process_worker():
    from serve_asgi import Config, Listener, Server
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
    writer = None
    try:
        async with asyncio.timeout(REQUEST_TIMEOUT):
            try:
                reader, writer = await asyncio.open_connection(*address)
                writer.write(b"GET / HTTP/1.1\r\nHost: fixture\r\nConnection: close\r\n\r\n")
                await writer.drain()
                first = await reader.read(1)
            except ConnectionError:
                raise BeforeResponseClosed("connection closed before response") from None
            if not first:
                raise BeforeResponseClosed("connection closed before response")
            # After the first byte, every read/framing/status/body failure is final.
            response = first + await reader.read()
            head, separator, body = response.partition(b"\r\n\r\n")
            lines = head.split(b"\r\n")
            assert separator and lines[0].split(b" ", 2)[:2] == [b"HTTP/1.1", b"200"], "invalid probe response"
            headers = dict(line.lower().split(b": ", 1) for line in lines[1:])
            length = headers.get(b"content-length", b"")
            assert length.isdigit() and len(body) == int(length) <= 1024, "incomplete probe response"
            return body.decode("ascii")
    finally:
        if writer is not None:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()


async def traffic(address, known_workers, *, count=100, operation=None):
    operation = request if operation is None else operation
    names = []
    attempts = retries = 0
    for _ in range(count):
        for attempt in range(MAX_ATTEMPTS):
            attempts += 1
            try:
                name = await operation(address)
            except BeforeResponseClosed:
                if attempt + 1 == MAX_ATTEMPTS:
                    raise AssertionError("transport attempt budget exhausted") from None
                retries += 1
                assert retries <= MAX_RETRIES, "retirement retry budget exhausted"
                await asyncio.sleep(0.002)
            else:
                assert name in known_workers, "unexpected probe worker identity"
                names.append(name)
                break
        await asyncio.sleep(0.002)
    return {"workers": names, "transport_attempts": attempts, "connection_retries": retries}


async def exercise():
    from serve_asgi import Config, LifespanError, Listener, Server
    async_workers = set()
    def async_factory(name, *, fail=False):
        if not fail:
            async_workers.add(name)
        return ASGIWorker(lambda fd: Server(application(name, fail=fail), Config(lifespan="on", timeout_shutdown=0.1), listener=Listener(fd=fd)))
    listener = ListeningSocket.tcp()
    pool = WorkerPool(async_factory, [listener], size=2)
    async with pool:
        address, descriptor = listener.address, listener.socket.fileno()
        requests = asyncio.create_task(traffic(address, async_workers))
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
            async_report = await requests
            assert len(async_report["workers"]) == 100
        finally:
            requests.cancel()
            await asyncio.gather(requests, return_exceptions=True)
    assert listener.socket.fileno() == -1
    with tempfile.TemporaryDirectory(prefix="asgi-workers-", dir="/tmp") as temporary:
        directory = Path(temporary)
        process_workers = set()
        def command_factory(name):
            process_workers.add(name)
            heartbeat = directory / name
            return CommandWorker(Service(name, (sys.executable, "-I", str(Path(__file__).resolve()), "--worker"),
                env={"SERVE_HEARTBEAT": str(heartbeat)},
                health=HealthPolicy(kind="heartbeat", path=str(heartbeat), startup_grace=2, interval=0.02),
                timeout_start=3, timeout_stop=0.3))
        listener = ListeningSocket.tcp()
        pool = WorkerPool(command_factory, [listener], size=2)
        pids = set()
        async with pool:
            requests = asyncio.create_task(traffic(listener.address, process_workers))
            try:
                pids.update(worker._supervisor.statuses[name].pid for name, worker in pool.workers.items())
                await pool.roll()
                await pool.scale(1)
                pids.update(worker._supervisor.statuses[name].pid for name, worker in pool.workers.items())
                process_report = await requests
                assert len(process_report["workers"]) == 100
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
                      "async_transport_attempts": async_report["transport_attempts"],
                      "async_connection_retries": async_report["connection_retries"],
                      "process_transport_attempts": process_report["transport_attempts"],
                      "process_connection_retries": process_report["connection_retries"],
                      "max_attempts_per_request": MAX_ATTEMPTS, "max_retries_per_topology": MAX_RETRIES,
                      "scaling": "passed", "rolling": "passed", "warmup_rollback": "passed", "reaping": "passed"}))


if __name__ == "__main__":
    asyncio.run(process_worker() if sys.argv[1:] == ["--worker"] else exercise())
