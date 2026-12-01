"""Validated service definitions and deterministic dependency ordering."""

import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType


class RestartPolicy(StrEnum):
    NEVER = "never"
    ON_FAILURE = "on-failure"
    ALWAYS = "always"


class ServiceState(StrEnum):
    PENDING = "pending"
    STARTING = "starting"
    RUNNING = "running"
    STOPPING = "stopping"
    STOPPED = "stopped"
    EXITED = "exited"
    FAILED = "failed"


_TRANSITIONS = {
    ServiceState.PENDING: {ServiceState.STARTING, ServiceState.STOPPED},
    ServiceState.STARTING: {ServiceState.RUNNING, ServiceState.FAILED, ServiceState.STOPPING},
    ServiceState.RUNNING: {ServiceState.EXITED, ServiceState.FAILED, ServiceState.STOPPING},
    ServiceState.STOPPING: {ServiceState.STOPPED},
    ServiceState.EXITED: {ServiceState.STARTING, ServiceState.STOPPED},
    ServiceState.FAILED: {ServiceState.STARTING, ServiceState.STOPPED},
    ServiceState.STOPPED: set(),
}


def transition(current: ServiceState, target: ServiceState) -> ServiceState:
    if target not in _TRANSITIONS[current]:
        raise ValueError(f"invalid service transition: {current} -> {target}")
    return target


def _name(value: str) -> None:
    if not isinstance(value, str) or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", value) is None:
        raise ValueError("service names must contain 1-64 letters, digits, dots, underscores or hyphens")


@dataclass(frozen=True, slots=True)
class Service:
    name: str
    command: tuple[str, ...]
    depends_on: tuple[str, ...] = ()
    restart: RestartPolicy = RestartPolicy.NEVER
    max_restarts: int = 3
    backoff_initial: float = 0.1
    backoff_max: float = 5.0
    timeout_stop: float = 5.0
    cwd: str | None = None
    env: Mapping[str, str] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        _name(self.name)
        if not isinstance(self.command, tuple) or not self.command or any(
            not isinstance(arg, str) or "\0" in arg for arg in self.command
        ) or not self.command[0]:
            raise ValueError("command must be a nonempty tuple of arguments without NUL bytes")
        if not isinstance(self.depends_on, tuple) or len(set(self.depends_on)) != len(self.depends_on):
            raise ValueError("depends_on must be a tuple of unique service names")
        for dependency in self.depends_on:
            _name(dependency)
        if self.name in self.depends_on:
            raise ValueError("a service cannot depend on itself")
        object.__setattr__(self, "restart", RestartPolicy(self.restart))
        if type(self.max_restarts) is not int or self.max_restarts < 0:
            raise ValueError("max_restarts must be a nonnegative integer")
        for name in ("backoff_initial", "backoff_max", "timeout_stop"):
            value = getattr(self, name)
            if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be a finite positive number")
        if self.backoff_max < self.backoff_initial:
            raise ValueError("backoff_max must be >= backoff_initial")
        if self.cwd is not None and (not isinstance(self.cwd, str) or not self.cwd or "\0" in self.cwd):
            raise ValueError("cwd must be a nonempty path without NUL bytes")
        if not isinstance(self.env, Mapping) or any(
            not isinstance(key, str) or not key or "=" in key or "\0" in key
            or not isinstance(value, str) or "\0" in value for key, value in self.env.items()
        ):
            raise ValueError("env must map valid environment names to strings")
        object.__setattr__(self, "env", MappingProxyType(dict(self.env)))


class Manager:
    """A finite topology; execution is supplied by the subprocess supervisor."""

    def __init__(self, services: Sequence[Service]) -> None:
        services = tuple(services)
        if not services or len(services) > 256 or any(not isinstance(s, Service) for s in services):
            raise ValueError("manager requires 1-256 Service definitions")
        definitions = {service.name: service for service in services}
        if len(definitions) != len(services):
            raise ValueError("duplicate service name")
        ordered = []
        visiting, visited = set(), set()

        def visit(name: str) -> None:
            if name not in definitions:
                raise ValueError(f"missing dependency: {name}")
            if name in visiting:
                raise ValueError(f"dependency cycle involving {name}")
            if name in visited:
                return
            visiting.add(name)
            for dependency in definitions[name].depends_on:
                visit(dependency)
            visiting.remove(name)
            visited.add(name)
            ordered.append(definitions[name])

        for service in services:
            visit(service.name)
        self.services = MappingProxyType(definitions)
        self.start_order = tuple(ordered)
