"""Independent endpoint ownership, explicit opt-ins and bounded capability failures."""

import asyncio
from dataclasses import asdict
import unittest

from serve_runner import AsyncWorker, ListeningSocket, PoolLimits, WorkerError, WorkerPool
from serve_runner.connectivity import CapabilityProbe, EndpointWorker


class CapabilityTests(unittest.IsolatedAsyncioTestCase):
    async def test_explicit_opt_in_and_fixed_diagnostics(self):
        calls = []
        async def check():
            calls.append(True)
            return True
        result = await CapabilityProbe("relay", check)()
        self.assertEqual(asdict(result), {"name": "relay", "available": False, "reason": "disabled"})
        self.assertEqual(calls, [])
        self.assertTrue((await CapabilityProbe("signaling", check, enabled=True)()).available)
        async def failed():
            raise RuntimeError("private-provider-detail")
        result = await CapabilityProbe("relay", failed, enabled=True)()
        self.assertEqual(result.reason, "check_failed")
        self.assertNotIn("private", repr(result))

    async def test_deadline_types_and_cancellation(self):
        async def slow():
            await asyncio.sleep(1)
            return True
        self.assertEqual((await CapabilityProbe("signaling", slow, enabled=True, timeout=0.01)()).reason, "timeout")
        task = asyncio.create_task(CapabilityProbe("signaling", slow, enabled=True)())
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        for values in ({"enabled": 1}, {"enabled": True}, {"timeout": float("nan")}, {"timeout": -1}):
            with self.assertRaises(ValueError):
                CapabilityProbe("signaling", **values)


class EndpointTests(unittest.IsolatedAsyncioTestCase):
    def worker(self, *, stopped=None):
        async def workload(listeners, ready, stop):
            async def handle(reader, writer):
                try:
                    writer.write(await reader.read(16))
                    await writer.drain()
                finally:
                    writer.close()
                    await writer.wait_closed()
            server = await asyncio.start_server(handle, sock=listeners[0].socket.dup())
            try:
                ready.set()
                await stop.wait()
                if stopped:
                    stopped.set()
                    await asyncio.sleep(0.02)
            finally:
                server.close()
                await server.wait_closed()
        return EndpointWorker(lambda listener: AsyncWorker(workload))

    async def echo(self, address):
        reader, writer = await asyncio.open_connection(*address)
        try:
            writer.write(b"probe")
            await writer.drain()
            self.assertEqual(await asyncio.wait_for(reader.readexactly(5), 1), b"probe")
        finally:
            writer.close()
            await writer.wait_closed()

    async def test_independent_scaling_preserves_the_existing_affinity_owner(self):
        pool = WorkerPool(lambda name: self.worker(), size=1)
        async with pool:
            first = next(iter(pool.workers.values()))
            original = first.address
            await self.echo(original)
            await pool.scale(2)
            addresses = [worker.address for worker in pool.workers.values()]
            self.assertEqual(len(set(addresses)), 2)
            self.assertEqual(first.address, original)
            for address in addresses:
                await self.echo(address)
            await pool.scale(1)
            self.assertEqual(next(iter(pool.workers.values())), first)
            await self.echo(original)
        self.assertFalse(first.ready)
        self.assertIsNone(first.address)
        with self.assertRaises(OSError):
            await asyncio.open_connection(*original)

    async def test_stop_cancellation_finishes_owned_cleanup(self):
        stopped = asyncio.Event()
        worker = self.worker(stopped=stopped)
        await worker.start(())
        task = asyncio.create_task(worker.stop())
        await stopped.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertIsNone(worker.address)
        self.assertFalse(worker.ready)
        await worker.stop()
        with self.assertRaises(WorkerError):
            await worker.start(())

    async def test_failed_warmup_closes_the_owned_endpoint(self):
        created = []
        async def cold(listeners, ready, stop):
            await stop.wait()
        def factory(name):
            worker = EndpointWorker(lambda listener: AsyncWorker(cold))
            created.append(worker)
            return worker
        pool = WorkerPool(factory, size=1, limits=PoolLimits(timeout_start=0.01))
        with self.assertRaises(TimeoutError):
            await pool.start()
        self.assertIsNone(created[0].address)
        self.assertFalse(created[0].ready)

    async def test_borrowed_shared_listener_is_not_consumed(self):
        listener = ListeningSocket.tcp()
        self.addCleanup(listener.close)
        worker = self.worker()
        with self.assertRaisesRegex(ValueError, "owns_its_listener"):
            await worker.start((listener,))
        self.assertGreaterEqual(listener.socket.fileno(), 0)
        await worker.stop()

    async def test_invalid_provider_closes_a_new_listener_without_masking_the_error(self):
        listener = ListeningSocket.tcp()
        worker = EndpointWorker(lambda owned: object(), listener_factory=lambda: listener)
        with self.assertRaisesRegex(ValueError, "factory must return a Worker"):
            await worker.start(())
        self.assertEqual(listener.socket.fileno(), -1)
        self.assertIsNone(worker.address)
        await worker.stop()
