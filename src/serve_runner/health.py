"""Replaceable health evidence, separate from successful process creation."""

import asyncio
from dataclasses import dataclass
import json
import math
import os
import stat
from pathlib import Path
from typing import Protocol


@dataclass(frozen=True, slots=True)
class HealthResult:
    live: bool
    ready: bool
    progress: int | None = None
    heartbeat_at: float | None = None
    reason: str | None = None

    def __post_init__(self):
        if type(self.live) is not bool or type(self.ready) is not bool or self.ready and not self.live:
            raise ValueError("health requires boolean liveness/readiness; ready implies live")
        if self.progress is not None and (type(self.progress) is not int or self.progress < 0):
            raise ValueError("progress must be a nonnegative integer counter")
        if self.heartbeat_at is not None and (type(self.heartbeat_at) not in (int, float) or not math.isfinite(self.heartbeat_at)):
            raise ValueError("heartbeat_at must be a finite monotonic timestamp")
        if self.reason is not None and (not isinstance(self.reason, str) or len(self.reason) > 256):
            raise ValueError("health reason must contain at most 256 characters")


class HealthCheck(Protocol):
    async def __call__(self, service, process: asyncio.subprocess.Process) -> HealthResult: ...


@dataclass(frozen=True, slots=True)
class HealthPolicy:
    kind: str = "custom"
    interval: float = 0.25
    timeout: float = 0.5
    startup_grace: float = 5.0
    heartbeat_timeout: float = 10.0
    failure_threshold: int = 1
    host: str = "127.0.0.1"
    port: int | None = None
    path: str | None = None

    def __post_init__(self):
        if self.kind not in ("custom", "tcp", "heartbeat"):
            raise ValueError("health kind must be custom, tcp or heartbeat")
        for name in ("interval", "timeout", "startup_grace", "heartbeat_timeout"):
            value = getattr(self, name)
            if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                raise ValueError(f"health {name} must be finite and positive")
        if type(self.failure_threshold) is not int or self.failure_threshold < 1:
            raise ValueError("failure_threshold must be a positive integer")
        if not isinstance(self.host, str) or not self.host:
            raise ValueError("health host must be a nonempty string")
        if self.kind == "tcp" and (type(self.port) is not int or not 1 <= self.port <= 65535):
            raise ValueError("TCP health requires a valid port")
        if self.kind == "heartbeat" and (not isinstance(self.path, str) or not self.path or "\0" in self.path):
            raise ValueError("heartbeat health requires a file path")


async def builtin_check(service, process):
    policy = service.health
    if policy.kind == "tcp":
        try:
            _, writer = await asyncio.open_connection(policy.host, policy.port)
            writer.close()
            await writer.wait_closed()
            return HealthResult(True, True)
        except OSError:
            return HealthResult(True, False, reason="TCP endpoint is not accepting connections")
    if policy.kind == "heartbeat":
        descriptor = os.open(policy.path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0))
        with os.fdopen(descriptor, "rb") as source:
            metadata = os.fstat(source.fileno())
            if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > 4096 or metadata.st_mode & 0o022 or hasattr(os, "getuid") and metadata.st_uid != os.getuid():
                raise ValueError("heartbeat file must be bounded and owned without public write access")
            payload = source.read(4097)
            if len(payload) > 4096:
                raise ValueError("heartbeat file exceeds byte budget")
        value = json.loads(payload)
        if not isinstance(value, dict) or set(value) - {"timestamp", "ready", "progress"} or "timestamp" not in value:
            raise ValueError("invalid heartbeat envelope")
        return HealthResult(True, value.get("ready", False), value.get("progress"), value["timestamp"])
    raise ValueError("custom health requires an injected check")
