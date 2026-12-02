"""Explicit child-process ceilings and scoped process-wide resource observations."""

from dataclasses import dataclass, fields
import os
from pathlib import Path
import sys


def resource_capabilities():
    if os.name != "posix":
        return {"open_files": False, "cpu": False, "file_size": False, "core": False, "address_space": False}
    import resource
    return {"open_files": hasattr(resource, "RLIMIT_NOFILE"), "cpu": hasattr(resource, "RLIMIT_CPU"),
            "file_size": hasattr(resource, "RLIMIT_FSIZE"), "core": hasattr(resource, "RLIMIT_CORE"),
            "address_space": sys.platform.startswith("linux") and hasattr(resource, "RLIMIT_AS")}


@dataclass(frozen=True, slots=True)
class ResourcePolicy:
    max_open_files: int | None = None
    max_cpu_seconds: int | None = None
    max_file_bytes: int | None = None
    max_address_space_bytes: int | None = None
    core_dump_bytes: int = 0

    def __post_init__(self):
        for item in fields(self):
            value = getattr(self, item.name)
            if value is None and item.name != "core_dump_bytes":
                continue
            minimum = 0 if item.name == "core_dump_bytes" else 1
            if type(value) is not int or not minimum <= value < 2**63:
                raise ValueError("resource ceilings must be bounded integer values")

    def selected(self):
        return {"open_files": ("RLIMIT_NOFILE", self.max_open_files), "cpu": ("RLIMIT_CPU", self.max_cpu_seconds),
                "file_size": ("RLIMIT_FSIZE", self.max_file_bytes), "address_space": ("RLIMIT_AS", self.max_address_space_bytes),
                "core": ("RLIMIT_CORE", self.core_dump_bytes)}

    def validate_platform(self):
        capabilities = resource_capabilities()
        for name, (_, value) in self.selected().items():
            if value is not None and not capabilities[name]:
                raise NotImplementedError("selected resource ceiling is not qualified on this platform: " + name)

    def apply(self):
        """Apply only inside a dedicated child, before exec; never loosen inherited limits."""
        self.validate_platform()
        import resource
        effective = {}
        for name, (constant, value) in self.selected().items():
            if value is None:
                continue
            identifier = getattr(resource, constant)
            soft, hard = resource.getrlimit(identifier)
            soft = value if soft == resource.RLIM_INFINITY else min(soft, value)
            hard = value if hard == resource.RLIM_INFINITY else min(hard, value)
            resource.setrlimit(identifier, (soft, hard))
            effective[name] = soft
        return effective


@dataclass(frozen=True, slots=True)
class ResourceSnapshot:
    open_descriptors: int | None
    self_peak_rss_bytes: int
    reaped_children_peak_rss_bytes: int
    reaped_children_user_seconds: float
    reaped_children_system_seconds: float
    scope: str = "current process and all its reaped children"


def resource_snapshot():
    """No per-service attribution: concurrent unrelated children share this OS scope."""
    if os.name != "posix":
        return None
    import resource
    own, children = resource.getrusage(resource.RUSAGE_SELF), resource.getrusage(resource.RUSAGE_CHILDREN)
    scale = 1 if sys.platform == "darwin" else 1024
    descriptors = None
    for directory in (Path("/proc/self/fd"), Path("/dev/fd")):
        try:
            descriptors = len(os.listdir(directory))
            break
        except OSError:
            pass
    return ResourceSnapshot(descriptors, int(own.ru_maxrss * scale), int(children.ru_maxrss * scale),
                            children.ru_utime, children.ru_stime)
