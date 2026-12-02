import asyncio
from contextlib import suppress
import importlib.util
from pathlib import Path
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("worker_profile", Path(__file__).parents[1] / "scripts/qualify_workers.py")
profile = importlib.util.module_from_spec(spec)
spec.loader.exec_module(profile)
OK = b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nworker"


class WorkerProbeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.calls = 0
        self.tasks = set()
        self.servers = []

    async def asyncTearDown(self):
        for server in self.servers:
            server.close()
            await server.wait_closed()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def target(self, actions):
        async def handle(reader, writer):
            number = self.calls
            self.calls += 1
            action = actions[min(number, len(actions) - 1)]
            try:
                if action == "empty":
                    return
                await reader.readuntil(b"\r\n\r\n")
                if action == "stall":
                    await asyncio.sleep(0.1)
                else:
                    writer.write(action)
                    await writer.drain()
            finally:
                writer.close()
                with suppress(OSError):
                    await writer.wait_closed()
        def accept(reader, writer):
            task = asyncio.create_task(handle(reader, writer))
            self.tasks.add(task)
            task.add_done_callback(self.tasks.discard)
        server = await asyncio.start_server(accept, "127.0.0.1", 0)
        self.servers.append(server)
        return server.sockets[0].getsockname()[:2]

    async def test_empty_response_retries_and_counts_actual_attempts(self):
        address = await self.target(["empty", OK])
        result = await profile.traffic(address, {"worker"}, count=1)
        self.assertEqual(result, {"workers": ["worker"], "transport_attempts": 2, "connection_retries": 1})
        self.assertEqual(self.calls, 2)

    async def test_error_partial_and_wrong_worker_responses_are_not_retried(self):
        for response in (OK.replace(b"200 OK", b"503 Unavailable"), b"H", OK[:-1],
                         OK.replace(b"worker", b"forged")):
            with self.subTest(response=response):
                before = self.calls
                address = await self.target([response])
                with self.assertRaises(AssertionError):
                    await profile.traffic(address, {"worker"}, count=1)
                self.assertEqual(self.calls, before + 1)

    async def test_persistent_closure_hits_per_request_budget(self):
        address = await self.target(["empty"])
        with self.assertRaisesRegex(AssertionError, "transport attempt budget"):
            await profile.traffic(address, {"worker"}, count=1)
        self.assertEqual(self.calls, profile.MAX_ATTEMPTS)

    async def test_many_intermittent_closures_hit_total_budget(self):
        calls = 0
        async def operation(address):
            nonlocal calls
            calls += 1
            if calls % 2:
                raise profile.BeforeResponseClosed()
            return "worker"
        with self.assertRaisesRegex(AssertionError, "retirement retry budget"):
            await profile.traffic(None, {"worker"}, count=profile.MAX_RETRIES + 1, operation=operation)
        self.assertEqual(calls, profile.MAX_RETRIES * 2 + 1)

    async def test_stalled_response_times_out_without_retry(self):
        address = await self.target(["stall"])
        with patch.object(profile, "REQUEST_TIMEOUT", 0.01):
            with self.assertRaises(TimeoutError):
                await profile.traffic(address, {"worker"}, count=1)
        self.assertEqual(self.calls, 1)
