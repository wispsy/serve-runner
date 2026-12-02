import asyncio
import contextlib
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import unittest

from serve_runner import (ASGIWorker, AsyncWorker, CommandWorker, HealthPolicy, HealthResult,
                          ListeningSocket, PoolLimits, Service, SystemdNotifier, WorkerError,
                          WorkerPool, listeners_from_systemd)


async def idle(listeners, ready, stopped):
    ready.set()
    await stopped.wait()


def echo_worker(name):
    async def run(listeners, ready, stopped):
        tasks = set()
        async def handle(reader, writer):
            tasks.add(asyncio.current_task())
            try:
                await reader.read(1)
                writer.write(name.encode())
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()
                tasks.discard(asyncio.current_task())
        server = await asyncio.start_server(handle, sock=listeners[0].socket.dup())
        try:
            ready.set()
            await stopped.wait()
        finally:
            server.close()
            server.close_clients()
            for task in tuple(tasks):
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            server.abort_clients()
            await server.wait_closed()
    return AsyncWorker(run, timeout_stop=0.1)


class PoolTests(unittest.IsolatedAsyncioTestCase):
    async def pool(self, factory=echo_worker, **options):
        listener = ListeningSocket.tcp()
        pool = WorkerPool(factory, [listener], **options)
        self.addAsyncCleanup(pool.close)
        await pool.start()
        return pool, listener

    async def request(self, address):
        reader, writer = await asyncio.open_connection(*address[:2])
        try:
            writer.write(b"x")
            await writer.drain()
            return (await asyncio.wait_for(reader.read(), 1)).decode()
        finally:
            writer.close()
            await writer.wait_closed()

    async def test_scale_and_roll_keep_listener_and_serve_actual_traffic(self):
        pool, listener = await self.pool(size=2, limits=PoolLimits(max_workers=3))
        descriptor, address = listener.socket.fileno(), listener.address
        self.assertIn(await self.request(address), pool.workers)
        await pool.scale(3)
        self.assertEqual(len(pool.workers), 3)
        await pool.scale(1)
        old = tuple(pool.workers)
        await pool.roll()
        self.assertNotEqual(tuple(pool.workers), old)
        self.assertEqual((listener.socket.fileno(), listener.address), (descriptor, address))
        self.assertIn(await self.request(address), pool.workers)
        self.assertTrue(pool.ready)
        await pool.close()
        self.assertEqual(listener.socket.fileno(), -1)

    async def test_failed_warmup_keeps_existing_workers(self):
        pool, listener = await self.pool(limits=PoolLimits(timeout_start=0.03))
        old = tuple(pool.workers)
        cancelled = asyncio.Event()
        async def never_ready(listeners, ready, stopped):
            try:
                await stopped.wait()
            finally:
                cancelled.set()
        with self.assertRaises(TimeoutError):
            await pool.roll(lambda name: AsyncWorker(never_ready, timeout_stop=0.03))
        self.assertEqual(tuple(pool.workers), old)
        self.assertTrue(pool.ready)
        self.assertTrue(cancelled.is_set())
        self.assertIn(await self.request(listener.address), old)

    async def test_partial_growth_rolls_back_all_candidates(self):
        created = []
        def factory(name):
            worker = echo_worker(name)
            created.append(worker)
            if len(created) == 3:
                async def fail(*args):
                    raise WorkerError("warmup_failed")
                return AsyncWorker(fail)
            return worker
        pool, _ = await self.pool(factory)
        old = tuple(pool.workers)
        with self.assertRaises(WorkerError):
            await pool.scale(3)
        self.assertEqual(tuple(pool.workers), old)
        self.assertEqual(len(pool._owned), 1)
        self.assertTrue(pool.ready)

    async def test_close_cancels_warmup_without_deadlock(self):
        entered, stopped = asyncio.Event(), asyncio.Event()
        async def warming(listeners, ready, stop):
            entered.set()
            await stop.wait()
            stopped.set()
        listener = ListeningSocket.tcp()
        pool = WorkerPool(lambda name: AsyncWorker(warming), [listener])
        starting = asyncio.create_task(pool.start())
        await entered.wait()
        await asyncio.wait_for(pool.close(), 0.5)
        await asyncio.gather(starting, return_exceptions=True)
        self.assertTrue(stopped.is_set())
        self.assertEqual(listener.socket.fileno(), -1)

    async def test_close_cancels_run_during_warmup(self):
        entered = asyncio.Event()
        async def warming(listeners, ready, stopped):
            entered.set()
            await stopped.wait()
        listener = ListeningSocket.tcp()
        pool = WorkerPool(lambda name: AsyncWorker(warming), [listener])
        task = asyncio.create_task(pool.run())
        await entered.wait()
        await asyncio.wait_for(pool.close(), 0.5)
        await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(listener.socket.fileno(), -1)

    async def test_worker_exit_stops_run_and_reclaims_listener(self):
        stopped = asyncio.Event()
        async def workload(listeners, ready, stop):
            ready.set()
            await stopped.wait()
            raise WorkerError("failed")
        listener = ListeningSocket.tcp()
        pool = WorkerPool(lambda name: AsyncWorker(workload), [listener])
        task = asyncio.create_task(pool.run())
        await pool.started.wait()
        stopped.set()
        self.assertEqual(await asyncio.wait_for(task, 1), 1)
        self.assertEqual(pool.failure, "worker_exited")
        self.assertEqual(listener.socket.fileno(), -1)

    async def test_zero_scale_and_borrowed_listener(self):
        listener = ListeningSocket.tcp()
        pool = WorkerPool(lambda name: AsyncWorker(idle), [listener], owns_listeners=False)
        self.addCleanup(listener.close)
        self.addAsyncCleanup(pool.close)
        await pool.start()
        await pool.scale(0)
        self.assertFalse(pool.ready)
        await pool.scale(2)
        self.assertTrue(pool.ready)
        await pool.close()
        self.assertGreaterEqual(listener.socket.fileno(), 0)

    async def test_async_and_asgi_startup_failure_cleanup(self):
        async def fails(*args):
            raise WorkerError("application_failed")
        worker = AsyncWorker(fails)
        with self.assertRaises(WorkerError):
            await worker.start(())
        self.assertTrue(worker._task.done())
        class Server:
            def __init__(self):
                self.started = asyncio.Event()
            async def serve(self):
                raise WorkerError("lifespan_failed")
            def shutdown(self):
                pass
        listener = ListeningSocket.tcp()
        self.addCleanup(listener.close)
        asgi = ASGIWorker(lambda fd: Server())
        with self.assertRaises(WorkerError):
            await asgi.start((listener,))
        await asgi.stop()

    async def test_validate_finite_pool_and_descriptor_configuration(self):
        for value in (True, 0, 257):
            with self.assertRaises(ValueError):
                PoolLimits(max_workers=value)
        with self.assertRaises(ValueError):
            PoolLimits(timeout_start=float("inf"))
        for value in ((True,), (-1,), (3, 3), ([3],)):
            with self.assertRaises(ValueError):
                Service("test", ("true",), pass_fds=value)
        with self.assertRaises(ValueError):
            CommandWorker(Service("test", ("true",)))
