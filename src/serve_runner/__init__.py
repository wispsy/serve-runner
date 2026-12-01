"""Independent service topology and process execution."""

from .config import load_config
from .models import Manager, RestartPolicy, Service, ServiceState, transition
from .supervisor import ServiceStatus, Supervisor

__all__ = ["Manager", "RestartPolicy", "Service", "ServiceState", "ServiceStatus", "Supervisor", "load_config", "transition"]


def main() -> None:
    from .cli import main as cli

    cli()
