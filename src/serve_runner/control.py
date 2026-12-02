"""Authenticated bounded local control, independent of application pub/sub."""

import asyncio
import base64
from collections import deque
import hmac
import logging
import os
import socket
import struct
from uuid import uuid4

from .ipc import _read, _write
from .listeners import ListeningSocket
from .operations import RuntimeConfig
from .secret_files import private_directory, read_secret

logger = logging.getLogger(__name__)
_COMMANDS = frozenset(('status', 'inspect', 'scale', 'reload', 'logs', 'stop'))


class ControlError(ConnectionError):
    pass


class ControlServer:
    def __init__(self, target, config: RuntimeConfig):
        if not isinstance(config, RuntimeConfig) or config.directory is None:
            raise ValueError('control_requires_an_explicit_runtime_directory')
        self.target, self.config = target, config
        self._tasks, self._writers = set(), set()
        self._lock = asyncio.Lock()
        self._events = deque(maxlen=config.log_capacity)
        self._server = self._identity = self._token = None
        self._used = self._closing = False

    async def start(self):
        if self._used:
            raise ControlError('control_single_use')
        self._used = True
        private_directory(self.config.directory, create=True)
        self._token = read_secret(self.config.credential_path, minimum=32, maximum=256)
        path = self.config.socket_path
        if path.exists() or path.is_symlink():
            raise ControlError('control_path_exists')
        try:
            self._server = await asyncio.start_unix_server(self._accept, path=path,
                limit=self.config.max_frame_bytes, start_serving=False, cleanup_socket=False)
            info = path.lstat()
            self._identity = (info.st_dev, info.st_ino)
            path.chmod(0o600)
            await self._server.start_serving()
        except BaseException:
            await self.close()
            raise
        return self

    def _accept(self, reader, writer):
        if self._closing or len(self._tasks) >= self.config.max_connections:
            writer.close()
            return
        self._writers.add(writer)
        task = asyncio.create_task(self._handle(reader, writer))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    def _record(self, operation, ok):
        event = {'event': 'control.completed', 'operation': operation, 'ok': ok, 'request_id': uuid4().hex}
        self._events.append(event)
        logger.info('control.completed', extra=event | {'event': 'control.completed'})

    async def _handle(self, reader, writer):
        operation = 'invalid'
        stop = False
        try:
            sock = writer.get_extra_info('socket')
            if hasattr(socket, 'SO_PEERCRED'):
                _, uid, _ = struct.unpack('3i', sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize('3i')))
                if uid != os.getuid():
                    raise ControlError('unauthorized')
            value = await _read(reader, self.config)
            try:
                supplied = base64.b64decode(value.get('token', ''), validate=True)
            except (TypeError, ValueError):
                supplied = b''
            if not hmac.compare_digest(self._token, supplied):
                raise ControlError('unauthorized')
            candidate = value.get('op')
            if not isinstance(candidate, str) or candidate not in _COMMANDS:
                raise ControlError('invalid_operation')
            operation = candidate
            allowed = {'v', 'token', 'op'} | ({'size'} if operation == 'scale' else {'limit'} if operation == 'logs' else set())
            if set(value) != allowed:
                raise ControlError('invalid_operation')
            async with asyncio.timeout(self.config.timeout_operation):
                if operation in ('status', 'inspect'):
                    result = self.target.snapshot(details=operation == 'inspect')
                elif operation == 'logs':
                    limit = value['limit']
                    if type(limit) is not int or not 1 <= limit <= self.config.log_capacity:
                        raise ControlError('invalid_log_limit')
                    result = list(self._events)[-limit:]
                else:
                    if self._lock.locked():
                        raise ControlError('operation_in_progress')
                    async with self._lock:
                        if operation == 'scale':
                            size = value['size']
                            if type(size) is not int or size < 0:
                                raise ControlError('invalid_scale')
                            await self.target.scale(size)
                        elif operation == 'reload':
                            await self.target.reload()
                        else:
                            stop = True
                        result = {'accepted': True}
            await _write(writer, {'v': 1, 'ok': True, 'result': result}, self.config)
            self._record(operation, True)
            if stop:
                asyncio.get_running_loop().call_soon(self.target.stop)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Never reflect arbitrary target, parser, credential or application text.
            code = str(exc) if isinstance(exc, ControlError) and str(exc) in (
                'unauthorized', 'invalid_operation', 'invalid_log_limit', 'invalid_scale', 'operation_in_progress') else 'operation_failed'
            self._record(operation, False)
            try:
                await _write(writer, {'v': 1, 'ok': False, 'error': code}, self.config)
            except (OSError, TimeoutError, ValueError):
                pass
        finally:
            writer.close()
            try:
                async with asyncio.timeout(self.config.timeout_io):
                    await writer.wait_closed()
            except (OSError, TimeoutError):
                writer.transport.abort()
            self._writers.discard(writer)

    async def close(self):
        self._closing = True
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        pending = tuple(self._tasks)
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        for writer in tuple(self._writers):
            writer.transport.abort()
        self._writers.clear()
        ListeningSocket._unlink(self.config.socket_path, self._identity)
        self._token = None


class ControlClient:
    def __init__(self, config: RuntimeConfig):
        self.config = config

    async def request(self, operation, **arguments):
        if operation not in _COMMANDS:
            raise ValueError('invalid_control_operation')
        if self.config.directory is None:
            raise ControlError('local_control_is_disabled')
        private_directory(self.config.directory)
        token = read_secret(self.config.credential_path, minimum=32, maximum=256)
        writer = None
        try:
            async with asyncio.timeout(self.config.timeout_operation + 4 * self.config.timeout_io):
                reader, writer = await asyncio.open_unix_connection(self.config.socket_path, limit=self.config.max_frame_bytes)
                await _write(writer, {'v': 1, 'op': operation, 'token': base64.b64encode(token).decode(), **arguments}, self.config)
                value = await _read(reader, self.config)
                if value.get('ok') is not True:
                    raise ControlError('control_request_rejected')
                return value['result']
        except (OSError, TimeoutError, ValueError, KeyError):
            raise ControlError('control_request_failed') from None
        finally:
            if writer is not None:
                writer.close()
                try:
                    async with asyncio.timeout(self.config.timeout_io):
                        await writer.wait_closed()
                except (OSError, TimeoutError):
                    writer.transport.abort()
