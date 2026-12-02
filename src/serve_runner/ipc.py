"""Authenticated, bounded single-host pub/sub over a private Unix socket."""

import asyncio
import base64
from dataclasses import dataclass, fields
import hmac
import json
import os
from pathlib import Path
import re
import socket
import stat
import struct
from uuid import uuid4


class IPCError(ConnectionError):
    """IPC failed without exposing credential or payload contents."""


@dataclass(frozen=True, slots=True)
class IPCLimits:
    max_frame_bytes: int = 131072
    max_message_bytes: int = 65536
    max_connections: int = 128
    max_channels: int = 128
    max_subscriptions: int = 1024
    max_queue: int = 16
    max_pending: int = 16
    timeout_handshake: float = 2.0
    timeout_io: float = 5.0
    timeout_idle: float = 300.0

    def __post_init__(self):
        import math
        for item in fields(self):
            value = getattr(self, item.name)
            if item.name.startswith("timeout_"):
                if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                    raise ValueError("IPC deadlines must be finite and positive")
            elif type(value) is not int or value <= 0:
                raise ValueError("IPC capacities must be positive integers")
        if self.max_frame_bytes < 4 * ((self.max_message_bytes + 2) // 3) + 4096:
            raise ValueError("frame budget must include encoded payload and bounded metadata")


@dataclass(frozen=True, slots=True)
class IPCMessage:
    channel: str
    payload: bytes
    peer_id: str
    id: str


@dataclass(frozen=True, slots=True)
class IPCDelivery:
    accepted: int
    rejected: int


def _identifier(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 128 or any(ord(c) < 33 or ord(c) == 127 for c in value):
        raise IPCError("invalid_identifier")


def _secret(value):
    if not isinstance(value, bytes) or not 32 <= len(value) <= 256:
        raise ValueError("IPC credentials must contain 32-256 secret bytes")


def _directory(path):
    metadata = path.stat()
    if not stat.S_ISDIR(metadata.st_mode) or metadata.st_mode & 0o077 or metadata.st_uid != os.getuid():
        raise IPCError("runtime_directory_must_be_private_and_owned")


def _pairs(items):
    value = {}
    for key, item in items:
        if key in value:
            raise IPCError("duplicate_field")
        value[key] = item
    return value


def _constant(value):
    raise IPCError("invalid_json_number")


async def _read(reader, limits, *, idle=None):
    async with asyncio.timeout(idle or limits.timeout_io):
        size = struct.unpack("!I", await reader.readexactly(4))[0]
    if not 1 <= size <= limits.max_frame_bytes:
        raise IPCError("frame_limit")
    async with asyncio.timeout(limits.timeout_io):
        raw = await reader.readexactly(size)
    try:
        value = json.loads(raw, object_pairs_hook=_pairs, parse_constant=_constant)
    except (ValueError, UnicodeDecodeError, RecursionError) as exc:
        raise IPCError("invalid_envelope") from exc
    if not isinstance(value, dict) or type(value.get("v")) is not int or value["v"] != 1:
        raise IPCError("unsupported_version")
    return value


async def _write(writer, value, limits):
    raw = json.dumps(value, separators=(",", ":"), allow_nan=False).encode()
    if len(raw) > limits.max_frame_bytes:
        raise IPCError("frame_limit")
    async with asyncio.timeout(limits.timeout_io):
        writer.write(struct.pack("!I", len(raw)) + raw)
        await writer.drain()


class IPCServer:
    def __init__(self, path, credentials, *, limits=None, authorize=None):
        self.path = Path(path).absolute()
        self.limits = limits or IPCLimits()
        if not credentials or len(credentials) > self.limits.max_connections:
            raise ValueError("credentials require a finite nonempty peer registry")
        self._credentials = dict(credentials)
        for peer, token in self._credentials.items():
            _identifier(peer)
            _secret(token)
        self._authorize = authorize or (lambda peer, operation, channel: True)
        self._peers, self._channels = {}, {}
        self._subscriptions = 0
        self._tasks = set()
        self._listener = self._identity = None
        self._closing = False

    async def start(self):
        if self._listener is not None:
            raise IPCError("server_already_started")
        if os.name != "posix":
            raise NotImplementedError("private Unix IPC is qualified on Linux and macOS")
        self.path.parent.mkdir(mode=0o700, exist_ok=True)
        _directory(self.path.parent)
        if self.path.exists() or self.path.is_symlink():
            raise FileExistsError(self.path)
        self._listener = await asyncio.start_unix_server(self._accept, path=self.path, limit=self.limits.max_frame_bytes, start_serving=False, cleanup_socket=False)
        metadata = self.path.stat()
        self._identity = (metadata.st_dev, metadata.st_ino)
        os.chmod(self.path, 0o600)
        await self._listener.start_serving()
        return self

    def _accept(self, reader, writer):
        if self._closing or len(self._tasks) >= self.limits.max_connections:
            writer.close()
            return
        task = asyncio.create_task(self._handle(reader, writer))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _unsubscribe(self, peer, channel):
        members = self._channels.get(channel)
        if members is not None and peer in members:
            members.remove(peer)
            self._subscriptions -= 1
            if not members:
                del self._channels[channel]

    async def _handle(self, reader, writer):
        peer = None
        output = None
        try:
            sock = writer.get_extra_info("socket")
            if hasattr(socket, "SO_PEERCRED"):
                _, uid, _ = struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i")))
                if uid != os.getuid():
                    raise IPCError("unauthorized")
            async with asyncio.timeout(self.limits.timeout_handshake):
                hello = await _read(reader, self.limits)
            if set(hello) != {"v", "op", "peer", "token"} or hello["op"] != "hello":
                raise IPCError("unauthorized")
            candidate = hello["peer"]
            _identifier(candidate)
            try:
                supplied = base64.b64decode(hello["token"], validate=True)
            except (ValueError, TypeError) as exc:
                raise IPCError("unauthorized") from exc
            expected = self._credentials.get(candidate, b"\0" * 32)
            if candidate not in self._credentials or not hmac.compare_digest(expected, supplied):
                raise IPCError("unauthorized")
            if candidate in self._peers:
                raise IPCError("peer_already_connected")
            peer = candidate
            queue = asyncio.Queue(maxsize=self.limits.max_queue + 1)
            self._peers[peer] = queue
            await _write(writer, {"v": 1, "op": "ready", "peer": peer}, self.limits)
            async def send_pending():
                while True:
                    await _write(writer, await queue.get(), self.limits)
            output = asyncio.create_task(send_pending())
            while True:
                incoming = asyncio.create_task(_read(reader, self.limits, idle=self.limits.timeout_idle))
                try:
                    done, _ = await asyncio.wait((incoming, output), return_when=asyncio.FIRST_COMPLETED)
                    if output in done:
                        await output
                        raise IPCError("output_closed")
                    value = incoming.result()
                finally:
                    incoming.cancel()
                    await asyncio.gather(incoming, return_exceptions=True)
                operation, request_id = value.get("op"), value.get("request_id")
                _identifier(request_id)
                allowed = {"v", "op", "request_id"} | ({"channel"} if operation in ("subscribe", "unsubscribe", "publish") else set()) | ({"data"} if operation == "publish" else set())
                if set(value) != allowed or operation not in ("subscribe", "unsubscribe", "publish", "ping"):
                    raise IPCError("invalid_operation")
                reply = {"v": 1, "op": "ack", "request_id": request_id}
                if operation != "ping":
                    channel = value["channel"]
                    _identifier(channel)
                    try:
                        authorized = self._authorize(peer, operation, channel)
                    except Exception as exc:
                        raise IPCError("authorization_failed") from exc
                    if authorized is not True:
                        reply["error"] = "forbidden"
                    elif operation == "subscribe":
                        members = self._channels.get(channel, set())
                        if peer not in members:
                            if self._subscriptions >= self.limits.max_subscriptions or channel not in self._channels and len(self._channels) >= self.limits.max_channels:
                                reply["error"] = "subscription_limit"
                            else:
                                self._channels.setdefault(channel, set()).add(peer)
                                self._subscriptions += 1
                    elif operation == "unsubscribe":
                        self._unsubscribe(peer, channel)
                    else:
                        try:
                            data = base64.b64decode(value["data"], validate=True)
                        except (ValueError, TypeError) as exc:
                            raise IPCError("invalid_payload") from exc
                        if len(data) > self.limits.max_message_bytes:
                            raise IPCError("message_limit")
                        message = {"v": 1, "op": "message", "id": uuid4().hex, "channel": channel, "data": value["data"], "peer": peer}
                        accepted = rejected = 0
                        for member in sorted(self._channels.get(channel, ())):
                            destination = self._peers[member]
                            if destination.qsize() >= self.limits.max_queue:
                                rejected += 1
                            else:
                                destination.put_nowait(message)
                                accepted += 1
                        reply.update(accepted=accepted, rejected=rejected)
                if queue.full():
                    raise IPCError("output_queue_limit")
                queue.put_nowait(reply)
        except IPCError as exc:
            if peer is None:
                try:
                    await _write(writer, {"v": 1, "op": "error", "code": str(exc)}, self.limits)
                except (OSError, TimeoutError):
                    pass
        except (asyncio.IncompleteReadError, OSError, TimeoutError):
            pass
        finally:
            writer.close()
            if peer is not None:
                for channel in tuple(self._channels):
                    self._unsubscribe(peer, channel)
                self._peers.pop(peer, None)
            if output is not None:
                output.cancel()
                await asyncio.gather(output, return_exceptions=True)
            try:
                async with asyncio.timeout(self.limits.timeout_io):
                    await writer.wait_closed()
            except (OSError, TimeoutError):
                pass

    async def close(self):
        self._closing = True
        if self._listener is not None:
            self._listener.close()
            self._listener.close_clients()
            for task in tuple(self._tasks):
                task.cancel()
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._listener.abort_clients()
            await self._listener.wait_closed()
        try:
            metadata = self.path.lstat()
            if stat.S_ISSOCK(metadata.st_mode) and (metadata.st_dev, metadata.st_ino) == self._identity:
                self.path.unlink()
        except FileNotFoundError:
            pass

    async def __aenter__(self):
        return await self.start()

    async def __aexit__(self, *exc):
        await self.close()


class IPCClient:
    def __init__(self, reader, writer, peer, limits):
        self.reader, self.writer, self.peer_id, self.limits = reader, writer, peer, limits
        self._events = asyncio.Queue(maxsize=limits.max_queue)
        self._pending = {}
        self._closed = asyncio.Event()
        self._lock = asyncio.Lock()
        self._error = "connection_closed"
        self._task = asyncio.create_task(self._listen())

    @classmethod
    async def connect(cls, path, peer, token, *, limits=None):
        _identifier(peer)
        _secret(token)
        limits = limits or IPCLimits()
        path = Path(path).absolute()
        _directory(path.parent)
        metadata = path.lstat()
        if not stat.S_ISSOCK(metadata.st_mode) or metadata.st_mode & 0o077 or metadata.st_uid != os.getuid():
            raise IPCError("endpoint_must_be_private_and_owned")
        reader, writer = await asyncio.wait_for(asyncio.open_unix_connection(path, limit=limits.max_frame_bytes), limits.timeout_handshake)
        try:
            async with asyncio.timeout(limits.timeout_handshake):
                await _write(writer, {"v": 1, "op": "hello", "peer": peer, "token": base64.b64encode(token).decode()}, limits)
                result = await _read(reader, limits)
            if result.get("op") != "ready" or result.get("peer") != peer:
                raise IPCError(result.get("code", "unauthorized"))
        except BaseException:
            writer.close()
            await writer.wait_closed()
            raise
        return cls(reader, writer, peer, limits)

    async def _listen(self):
        try:
            while True:
                value = await _read(self.reader, self.limits, idle=self.limits.timeout_idle)
                if value.get("op") == "message":
                    if set(value) != {"v", "op", "id", "channel", "data", "peer"}:
                        raise IPCError("invalid_message")
                    for field in ("id", "channel", "peer"):
                        _identifier(value[field])
                    try:
                        payload = base64.b64decode(value["data"], validate=True)
                    except (ValueError, TypeError) as exc:
                        raise IPCError("invalid_payload") from exc
                    if len(payload) > self.limits.max_message_bytes or self._events.full():
                        raise IPCError("receive_queue_limit")
                    self._events.put_nowait(IPCMessage(value["channel"], payload, value["peer"], value["id"]))
                elif value.get("op") == "ack":
                    _identifier(value.get("request_id"))
                    future = self._pending.get(value.get("request_id"))
                    if future is not None and not future.done():
                        future.set_result(value)
                else:
                    raise IPCError("invalid_response")
        except (asyncio.IncompleteReadError, OSError, TimeoutError) as exc:
            self._error = str(exc) if isinstance(exc, IPCError) else "connection_closed"
        finally:
            self._closed.set()
            self.writer.close()
            for future in self._pending.values():
                if not future.done():
                    future.set_exception(IPCError(self._error))

    async def _request(self, operation, **fields):
        if self._closed.is_set():
            raise IPCError(self._error)
        if len(self._pending) >= self.limits.max_pending:
            raise IPCError("pending_request_limit")
        request_id = uuid4().hex
        future = asyncio.get_running_loop().create_future()
        self._pending[request_id] = future
        try:
            async with asyncio.timeout(self.limits.timeout_io):
                async with self._lock:
                    await _write(self.writer, {"v": 1, "op": operation, "request_id": request_id, **fields}, self.limits)
                result = await future
            if "error" in result:
                raise IPCError(result["error"])
            return result
        finally:
            self._pending.pop(request_id, None)
            if not future.done():
                future.cancel()
            elif not future.cancelled():
                future.exception()

    async def subscribe(self, channel):
        _identifier(channel)
        await self._request("subscribe", channel=channel)

    async def unsubscribe(self, channel):
        _identifier(channel)
        await self._request("unsubscribe", channel=channel)

    async def publish(self, channel, payload):
        _identifier(channel)
        if not isinstance(payload, bytes) or len(payload) > self.limits.max_message_bytes:
            raise IPCError("message_limit")
        result = await self._request("publish", channel=channel, data=base64.b64encode(payload).decode())
        if any(type(result.get(field)) is not int or result[field] < 0 for field in ("accepted", "rejected")):
            raise IPCError("invalid_delivery_report")
        return IPCDelivery(result["accepted"], result["rejected"])

    async def send(self, message):
        """Structural gateway Transport adapter; no gateway import is required."""
        result = await self.publish(message.channel, message.payload)
        if result.rejected:
            raise IPCError("partial_delivery_rejected")

    async def ping(self):
        await self._request("ping")

    async def receive(self):
        if self._closed.is_set():
            raise IPCError(self._error)
        event = asyncio.create_task(self._events.get())
        closed = asyncio.create_task(self._closed.wait())
        try:
            await asyncio.wait((event, closed), return_when=asyncio.FIRST_COMPLETED)
            if self._closed.is_set():
                raise IPCError(self._error)
            return event.result()
        finally:
            event.cancel()
            closed.cancel()
            await asyncio.gather(event, closed, return_exceptions=True)

    async def close(self):
        self._closed.set()
        self.writer.close()
        for future in self._pending.values():
            if not future.done():
                future.set_exception(IPCError("connection_closed"))
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)
        self.writer.close()
        try:
            async with asyncio.timeout(self.limits.timeout_io):
                await self.writer.wait_closed()
        except (OSError, TimeoutError):
            self.writer.transport.abort()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        await self.close()
