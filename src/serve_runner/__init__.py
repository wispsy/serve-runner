"""Independent service topology and process execution."""

from .config import load_config
from .models import Manager, RestartPolicy, Service, ServiceState, transition
from .supervisor import ReadinessError, ServiceStatus, Supervisor
from .health import HealthCheck, HealthPolicy, HealthResult
from .ipc import IPCClient, IPCDelivery, IPCError, IPCLimits, IPCMessage, IPCServer

__all__ = ["HealthCheck", "HealthPolicy", "HealthResult", "ReadinessError", "IPCClient", "IPCDelivery", "IPCError", "IPCLimits", "IPCMessage", "IPCServer", "Manager", "RestartPolicy", "Service", "ServiceState", "ServiceStatus", "Supervisor", "load_config", "transition"]


def main() -> None:
    from .cli import main as cli

    cli()
