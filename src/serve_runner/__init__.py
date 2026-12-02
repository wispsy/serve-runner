"""Independent service topology and process execution."""

from .config import load_config
from .models import Manager, RestartPolicy, Service, ServiceState, transition
from .supervisor import ReadinessError, ServiceStatus, Supervisor
from .health import HealthCheck, HealthPolicy, HealthResult
from .ipc import IPCClient, IPCDelivery, IPCError, IPCLimits, IPCMessage, IPCServer
from .listeners import ListeningSocket, listeners_from_systemd
from .pool import PoolLimits, WorkerPool
from .systemd import SystemdNotifier
from .workers import ASGIWorker, AsyncWorker, CommandWorker, Worker, WorkerError
from .resources import ResourcePolicy, ResourceSnapshot, resource_capabilities, resource_snapshot

__all__ = ["HealthCheck", "HealthPolicy", "HealthResult", "ReadinessError", "IPCClient", "IPCDelivery", "IPCError", "IPCLimits", "IPCMessage", "IPCServer", "Manager", "RestartPolicy", "Service", "ServiceState", "ServiceStatus", "Supervisor", "load_config", "transition"]
__all__ += ["ASGIWorker", "AsyncWorker", "CommandWorker", "ListeningSocket", "PoolLimits", "SystemdNotifier", "Worker", "WorkerError", "WorkerPool", "listeners_from_systemd"]
__all__ += ["ResourcePolicy", "ResourceSnapshot", "resource_capabilities", "resource_snapshot"]


def main() -> None:
    from .cli import main as cli

    cli()
