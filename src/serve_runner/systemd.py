"""Optional bounded readiness/watchdog datagrams, independent of libsystemd."""

import asyncio
import math
import os
import socket
import sys


class SystemdNotifier:
    def __init__(self, path=None, *, watchdog_interval=None, timeout=1.0):
        if path is not None and (not isinstance(path, str) or not path or "\0" in path or not path.startswith(("/", "@"))):
            raise ValueError("notification socket must be an absolute or abstract Unix address")
        if path and path.startswith("@") and not sys.platform.startswith("linux"):
            raise NotImplementedError("abstract Unix notification sockets require Linux")
        for value in (timeout, watchdog_interval):
            if value is not None and (type(value) not in (int, float) or not math.isfinite(value) or value <= 0):
                raise ValueError("notification deadlines must be finite and positive")
        self.path, self.watchdog_interval, self.timeout = path, watchdog_interval, timeout

    @classmethod
    def from_environment(cls, environment=None):
        env = os.environ if environment is None else environment
        interval = None
        if env.get("WATCHDOG_PID", str(os.getpid())) == str(os.getpid()) and "WATCHDOG_USEC" in env:
            raw = env["WATCHDOG_USEC"]
            if not raw.isascii() or not raw.isdecimal() or len(raw) > 11 or not 0 < int(raw) <= 86400000000:
                raise ValueError("WATCHDOG_USEC must be a positive interval up to one day")
            interval = int(raw) / 2_000_000
        return cls(env.get("NOTIFY_SOCKET"), watchdog_interval=interval)

    async def send(self, state):
        if state not in ("READY=1", "STOPPING=1", "WATCHDOG=1"):
            raise ValueError("unsupported notification state")
        if self.path is None:
            return False
        address = "\0" + self.path[1:] if self.path.startswith("@") else self.path
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sender:
            sender.setblocking(False)
            async with asyncio.timeout(self.timeout):
                await asyncio.get_running_loop().sock_sendto(sender, state.encode("ascii"), address)
        return True
