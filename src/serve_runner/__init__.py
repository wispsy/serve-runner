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
from .jobs import (IdempotencyConflict, Job, JobCancelled, JobLease, JobLimits, JobQueue,
                   JobState, LeaseLost, QueueError, QueueFull, SQLiteJobQueue)
from .job_execution import FunctionSequenceHandler, JobContext, JobHandler, execute_job

__all__ = ["HealthCheck", "HealthPolicy", "HealthResult", "ReadinessError", "IPCClient", "IPCDelivery", "IPCError", "IPCLimits", "IPCMessage", "IPCServer", "Manager", "RestartPolicy", "Service", "ServiceState", "ServiceStatus", "Supervisor", "load_config", "transition"]
__all__ += ["ASGIWorker", "AsyncWorker", "CommandWorker", "ListeningSocket", "PoolLimits", "SystemdNotifier", "Worker", "WorkerError", "WorkerPool", "listeners_from_systemd"]
__all__ += ["ResourcePolicy", "ResourceSnapshot", "resource_capabilities", "resource_snapshot"]
__all__ += ["IdempotencyConflict", "Job", "JobCancelled", "JobLease", "JobLimits", "JobQueue", "JobState",
            "LeaseLost", "QueueError", "QueueFull", "SQLiteJobQueue", "FunctionSequenceHandler", "JobContext", "JobHandler", "execute_job"]


def main() -> None:
    from .cli import main as cli

    cli()

from .scheduling import Schedule, ScheduleReport, SQLiteScheduler
from .job_workers import JobWorkerLimits, JobWorkerStatus, ProcessJobHandler, QueueWorker, ScheduledWorker
__all__ += ["Schedule", "ScheduleReport", "SQLiteScheduler", "JobWorkerLimits", "JobWorkerStatus",
            "ProcessJobHandler", "QueueWorker", "ScheduledWorker"]

from .control import ControlClient, ControlError, ControlServer
from .operations import DeploymentProfile, PoolConfig, RuntimeConfig, doctor, generate_nginx, generate_systemd, load_profile
from .runtime import RuntimeTarget, build_runtime, run_profile
__all__ += ["ControlClient", "ControlError", "ControlServer", "DeploymentProfile", "PoolConfig", "RuntimeConfig",
            "RuntimeTarget", "build_runtime", "doctor", "generate_nginx", "generate_systemd", "load_profile", "run_profile"]
