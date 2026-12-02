import asyncio
import base64
from dataclasses import dataclass
import json
import os
from pathlib import Path
import stat
import struct
import sys
import tempfile
import unittest

from serve_runner import IPCClient, IPCError, IPCLimits, IPCServer


def wire(value):
    raw = json.dumps(value).encode()
    return struct.pack("!I", len(raw)) + raw


async def packet(reader):
    size = struct.unpack("!I", await reader.readexactly(4))[0]
    return json.loads(await reader.readexactly(size))


@unittest.skipUnless(os.name == "posix", "private Unix IPC")
class IPCTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="ipc-")
        self.path = Path(self.directory.name) / "events.sock"
        self.credentials = {"one": b"a" * 32, "two": b"b" * 32, "worker": b"c" * 32}
        self.server = IPCServer(self.path, self.credentials)
        self.clients = []
        await self.server.start()

    async def asyncTearDown(self):
        for client in self.clients:
            await client.close()
        await self.server.close()
        self.assertFalse(self.path.exists())
        self.directory.cleanup()

    async def client(self, peer="one", **kwargs):
        client = await IPCClient.connect(self.path, peer, self.credentials[peer], **kwargs)
        self.clients.append(client)
        return client

    async def test_authenticated_delivery_and_transport_adapter(self):
        first, second = await self.client(), await self.client("two")
        await first.subscribe("events")
        await second.subscribe("elsewhere")
        @dataclass
        class Message:
            channel: str
            payload: bytes
        self.assertIsNone(await second.send(Message("events", b"binary\0\xff")))
        message = await first.receive()
        self.assertEqual((message.channel, message.payload, message.peer_id), ("events", b"binary\0\xff", "two"))
        self.assertTrue(message.id)
        await first.unsubscribe("events")
        self.assertEqual((await second.publish("events", b"none")).accepted, 0)
        await first.ping()

    async def test_credentials_identity_and_duplicate_connections(self):
        for peer, token in (("one", b"wrong" * 8), ("unknown", b"a" * 32)):
            with self.assertRaisesRegex(IPCError, "unauthorized"):
                await IPCClient.connect(self.path, peer, token)
        await self.client()
        with self.assertRaisesRegex(IPCError, "peer_already_connected"):
            await IPCClient.connect(self.path, "one", self.credentials["one"])
        self.assertEqual(stat.S_IMODE(self.path.stat().st_mode), 0o600)

    async def test_invalid_versions_oversize_and_duplicate_fields(self):
        payloads = [wire({"v": True}), struct.pack("!I", self.server.limits.max_frame_bytes + 1),
                    struct.pack("!I", 13) + b'{"v":1,"v":1}']
        for payload in payloads:
            reader, writer = await asyncio.open_unix_connection(self.path)
            writer.write(payload)
            result = await asyncio.wait_for(packet(reader), 2)
            self.assertEqual(result["op"], "error")
            self.assertEqual(await reader.read(), b"")
            writer.close()
            await writer.wait_closed()

    async def test_subscription_limits_authorization_and_cleanup(self):
        await self.server.close()
        self.server = IPCServer(self.path, self.credentials, limits=IPCLimits(max_channels=1, max_subscriptions=1), authorize=lambda peer, op, channel: channel != "private")
        await self.server.start()
        first, second = await self.client(), await self.client("two")
        with self.assertRaisesRegex(IPCError, "forbidden"):
            await first.subscribe("private")
        await first.subscribe("one")
        with self.assertRaisesRegex(IPCError, "subscription_limit"):
            await second.subscribe("two")
        await first.close()
        async with asyncio.timeout(2):
            while "one" in self.server._peers:
                await asyncio.sleep(0.01)
        await second.subscribe("two")

    async def test_cancelled_receive_and_server_restart(self):
        first, second = await self.client(), await self.client("two")
        await first.subscribe("events")
        waiting = asyncio.create_task(first.receive())
        await asyncio.sleep(0)
        waiting.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiting
        await second.publish("events", b"next")
        self.assertEqual((await first.receive()).payload, b"next")
        waiting = asyncio.create_task(first.receive())
        await self.server.close()
        with self.assertRaises(IPCError):
            await waiting
        self.server = IPCServer(self.path, self.credentials)
        await self.server.start()
        replacement = await self.client()
        await replacement.ping()

    async def test_client_queue_overflow_is_explicit(self):
        first = await self.client(limits=IPCLimits(max_queue=1))
        second = await self.client("two")
        await first.subscribe("events")
        await second.publish("events", b"one")
        await second.publish("events", b"two")
        await asyncio.wait_for(first._closed.wait(), 2)
        with self.assertRaisesRegex(IPCError, "receive_queue_limit"):
            await first.receive()

    async def test_slow_peer_produces_bounded_rejection_report(self):
        await self.server.close()
        self.server = IPCServer(self.path, self.credentials, limits=IPCLimits(max_queue=1))
        await self.server.start()
        reader, writer = await asyncio.open_unix_connection(self.path)
        writer.write(wire({"v": 1, "op": "hello", "peer": "one", "token": base64.b64encode(self.credentials["one"]).decode()}))
        await packet(reader)
        writer.write(wire({"v": 1, "op": "subscribe", "channel": "events", "request_id": "subscribe"}))
        await packet(reader)
        second = await self.client("two")
        rejected = False
        try:
            for _ in range(100):
                if (await second.publish("events", b"x" * 65536)).rejected:
                    rejected = True
                    break
            self.assertTrue(rejected)
        finally:
            writer.close()
            await writer.wait_closed()

    async def test_multi_process_delivery(self):
        ready, result = self.path.parent / "ready", self.path.parent / "result"
        code = '''import asyncio,base64,os
from pathlib import Path
from serve_runner import IPCClient
async def main():
    client=await IPCClient.connect(os.environ['SERVE_IPC_PATH'],'worker',base64.b64decode(os.environ['SERVE_IPC_TOKEN']))
    try:
        await client.subscribe('events')
        Path(os.environ['SERVE_READY']).touch()
        message=await client.receive()
        Path(os.environ['SERVE_RESULT']).write_bytes(message.payload)
    finally:
        await client.close()
asyncio.run(main())
'''
        env = os.environ | {"SERVE_IPC_PATH": str(self.path), "SERVE_IPC_TOKEN": base64.b64encode(self.credentials["worker"]).decode(), "SERVE_READY": str(ready), "SERVE_RESULT": str(result)}
        child = await asyncio.create_subprocess_exec(sys.executable, "-I", "-c", code, env=env)
        try:
            async with asyncio.timeout(5):
                while not ready.exists():
                    await asyncio.sleep(0.01)
            publisher = await self.client()
            self.assertEqual((await publisher.publish("events", b"cross-process\xff")).accepted, 1)
            self.assertEqual(await asyncio.wait_for(child.wait(), 5), 0)
            self.assertEqual(result.read_bytes(), b"cross-process\xff")
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()

    async def test_socket_ownership_and_runtime_permissions(self):
        self.path.unlink()
        self.path.write_text("replacement")
        await self.server.close()
        self.assertEqual(self.path.read_text(), "replacement")
        self.path.unlink()
        os.chmod(self.path.parent, 0o755)
        with self.assertRaises(IPCError):
            await IPCServer(self.path, self.credentials).start()
        os.chmod(self.path.parent, 0o700)
