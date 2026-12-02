"""Validated service definitions and deterministic dependency ordering."""

import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from pathlib import Path
from .health import HealthPolicy
from .resources import ResourcePolicy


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
    health: HealthPolicy | None = None
    requires_ready: tuple[str, ...] = ()
    timeout_start: float = 10.0
    restart_stability: float = 30.0
    backoff_jitter: float = 0.1
    pass_fds: tuple[int, ...] = ()
    unset_env: tuple[str, ...] = ()
    resources: ResourcePolicy | None = None
    env_files: Mapping[str, str] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        _name(self.name)
        if self.resources is not None and not isinstance(self.resources, ResourcePolicy):
            raise ValueError("resources must be a ResourcePolicy")
        if not isinstance(self.pass_fds, tuple) or len(self.pass_fds) > 128 or any(type(fd) is not int or fd < 0 for fd in self.pass_fds) or len(set(self.pass_fds)) != len(self.pass_fds):
            raise ValueError("pass_fds must contain at most 128 unique nonnegative descriptors")
        if not isinstance(self.unset_env, tuple) or len(self.unset_env) > 128 or any(not isinstance(key, str) or not key or "=" in key or "\0" in key for key in self.unset_env):
            raise ValueError("unset_env must contain at most 128 valid environment names")
        if not isinstance(self.command, tuple) or not self.command or any(
            not isinstance(arg, str) or "\0" in arg for arg in self.command
        ) or not self.command[0]:
            raise ValueError("command must be a nonempty tuple of arguments without NUL bytes")
        if not isinstance(self.depends_on, tuple) or any(not isinstance(x, str) for x in self.depends_on) or len(set(self.depends_on)) != len(self.depends_on):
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
        if not isinstance(self.env_files, Mapping) or len(self.env_files) > 128 or any(
            not isinstance(k, str) or not k or '=' in k or '\0' in k or k in self.env
            or not isinstance(v, str) or not Path(v).is_absolute() or '\0' in v
            for k,v in self.env_files.items()):
            raise ValueError("env_files must map unique environment names to absolute file references")
        object.__setattr__(self, "env_files", MappingProxyType(dict(self.env_files)))
        if self.health is not None and not isinstance(self.health, HealthPolicy):
            raise ValueError("health must be a HealthPolicy")
        if not isinstance(self.requires_ready, tuple) or any(not isinstance(x, str) for x in self.requires_ready) or len(set(self.requires_ready)) != len(self.requires_ready) or not set(self.requires_ready) <= set(self.depends_on):
            raise ValueError("requires_ready must be a unique tuple drawn from depends_on")
        if type(self.timeout_start) not in (int, float) or not math.isfinite(self.timeout_start) or self.timeout_start <= 0:
            raise ValueError("timeout_start must be finite and positive")
        if type(self.restart_stability) not in (int, float) or not math.isfinite(self.restart_stability) or self.restart_stability < 0:
            raise ValueError("restart_stability must be finite and nonnegative")
        if type(self.backoff_jitter) not in (int, float) or not math.isfinite(self.backoff_jitter) or not 0 <= self.backoff_jitter <= 1:
            raise ValueError("backoff_jitter must be between zero and one")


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
            for name in service.requires_ready:
                if definitions[name].health is None:
                    raise ValueError(f"readiness dependency {name} requires a configured health check")
        self.services = MappingProxyType(definitions)
        self.start_order = tuple(ordered)
