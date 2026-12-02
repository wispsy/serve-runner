"""A strict, deliberately small serve.toml profile."""

from pathlib import Path
import tomllib

from .models import Manager, Service
from .health import HealthPolicy
from .resources import ResourcePolicy


def load_config(path: str | Path) -> Manager:
    with open(path, "rb") as source:
        config = tomllib.load(source)
    if set(config) != {"services"} or not isinstance(config["services"], dict):
        raise ValueError("configuration must contain only a services table")
    services = []
    allowed = set(Service.__dataclass_fields__) - {"name"}
    for name, fields in config["services"].items():
        if not isinstance(fields, dict) or set(fields) - allowed:
            raise ValueError(f"invalid or unknown configuration fields for {name}")
        fields = dict(fields)
        for array in ("command", "depends_on", "requires_ready", "unset_env"):
            if array in fields:
                if not isinstance(fields[array], list) or any(not isinstance(x, str) for x in fields[array]):
                    raise ValueError(f"{array} must be an array of strings")
                fields[array] = tuple(fields[array])
        if "pass_fds" in fields:
            if not isinstance(fields["pass_fds"], list) or any(type(fd) is not int for fd in fields["pass_fds"]):
                raise ValueError("pass_fds must be an array of integers")
            fields["pass_fds"] = tuple(fields["pass_fds"])
        if "command" not in fields:
            raise ValueError(f"command is required for {name}")
        if "health" in fields:
            if not isinstance(fields["health"], dict):
                raise ValueError("health must be a table")
            fields["health"] = HealthPolicy(**fields["health"])
        if "resources" in fields:
            if not isinstance(fields["resources"], dict):
                raise ValueError("resources must be a table")
            fields["resources"] = ResourcePolicy(**fields["resources"])
        services.append(Service(name, **fields))
    return Manager(services)
