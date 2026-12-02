"""Reviewable local deployment profiles; generation never changes the host."""

from dataclasses import dataclass, field, fields
from ipaddress import ip_address
from pathlib import Path
import re
import shutil
import tomllib

from .config import _manager
from .models import Manager, _name
from .pool import PoolLimits
from .resources import resource_capabilities
from .secret_files import private_directory, read_secret, secret_environment


@dataclass(frozen=True, slots=True)
class RuntimeConfig:
    directory: str | None = None
    token_file: str | None = field(default=None, repr=False)
    max_connections: int = 16
    max_frame_bytes: int = 65536
    log_capacity: int = 128
    timeout_io: float = 2.0
    timeout_operation: float = 30.0

    def __post_init__(self):
        import math
        for name in ('directory', 'token_file'):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not Path(value).is_absolute() or any(ord(c) < 32 for c in value)):
                raise ValueError('runtime paths must be absolute without control characters')
        if self.token_file is not None and self.directory is None:
            raise ValueError('control token requires a runtime directory')
        for name, maximum in (('max_connections', 128), ('max_frame_bytes', 1048576), ('log_capacity', 1024)):
            value = getattr(self, name)
            if type(value) is not int or not 1 <= value <= maximum or name == 'max_frame_bytes' and value < 1024:
                raise ValueError('control capacity is outside its finite range')
        for name in ('timeout_io', 'timeout_operation'):
            value = getattr(self, name)
            if type(value) not in (int, float) or not 0 < value <= 300 or not math.isfinite(value):
                raise ValueError('control deadline must be finite and positive')

    @property
    def socket_path(self):
        if self.directory is None:
            raise ValueError('local_control_is_disabled')
        return Path(self.directory) / 'control.sock'

    @property
    def credential_path(self):
        if self.directory is None:
            raise ValueError('local_control_is_disabled')
        return Path(self.token_file) if self.token_file else Path(self.directory) / 'control.token'


@dataclass(frozen=True, slots=True)
class PoolConfig:
    service: str
    size: int = 1
    max_workers: int = 32
    timeout_start: float = 10.0

    def __post_init__(self):
        _name(self.service)
        PoolLimits(self.max_workers, self.timeout_start)
        if type(self.size) is not int or not 0 <= self.size <= self.max_workers:
            raise ValueError('pool size must fit its worker ceiling')


@dataclass(frozen=True, slots=True)
class DeploymentProfile:
    manager: Manager
    runtime: RuntimeConfig = field(default_factory=RuntimeConfig)
    pool: PoolConfig | None = None


def load_profile(path, *, overrides=None):
    try:
        with open(path, 'rb') as source:
            document = tomllib.load(source)
    except (OSError, ValueError):
        raise ValueError('unable_to_read_deployment_profile') from None
    if document.keys() - {'services', 'runtime', 'pool'} or 'services' not in document:
        raise ValueError('unknown_deployment_configuration_table')
    manager = _manager(document['services'])
    values = document.get('runtime', {})
    explicit = overrides or {}
    names = {f.name for f in fields(RuntimeConfig)}
    if not isinstance(values, dict) or not isinstance(explicit, dict) or values.keys() - names or explicit.keys() - names:
        raise ValueError('unknown_runtime_configuration_field')
    runtime = RuntimeConfig(**(values | explicit))
    pool = None
    if 'pool' in document:
        values = document['pool']
        if not isinstance(values, dict) or values.keys() - {f.name for f in fields(PoolConfig)}:
            raise ValueError('unknown_pool_configuration_field')
        pool = PoolConfig(**values)
        if set(manager.services) != {pool.service}:
            raise ValueError('pool_profile_requires_one_independent_service')
        service = manager.services[pool.service]
        if service.health is None or service.health.kind != 'heartbeat' or service.health.path.count('{worker_id}') != 1 or any(c in service.health.path.replace('{worker_id}', '') for c in '{}'):
            raise ValueError('pool_profile_requires_a_per_worker_heartbeat_path')
        if not Path(service.health.path).is_absolute():
            raise ValueError('pool_heartbeat_path_must_be_absolute')
    return DeploymentProfile(manager, runtime, pool)


def doctor(profile):
    if profile.runtime.directory is not None:
        private_directory(profile.runtime.directory)
        read_secret(profile.runtime.credential_path, minimum=32, maximum=256)
    for service in profile.manager.services.values():
        secret_environment(service)
        if shutil.which(service.command[0]) is None:
            raise ValueError('service_executable_unavailable')
        if service.resources:
            service.resources.validate_platform()
    return {'valid': True, 'services': len(profile.manager.services),
            'local_control': profile.runtime.directory is not None, 'pool': profile.pool is not None,
            'resource_capabilities': resource_capabilities()}


def _quoted(value):
    if not isinstance(value, str) or not Path(value).is_absolute() or any(ord(c) < 32 for c in value):
        raise ValueError('generated paths must be absolute without control characters')
    return '"' + value.replace('\\', '\\\\').replace('"', '\\"').replace('%', '%%').replace('$', '$$') + '"'


def generate_systemd(profile, config_path, executable, *, user='serve-runtime', unit='serve-runtime'):
    _name(user)
    _name(unit)
    if profile.runtime.directory is not None and profile.runtime.directory != f'/run/{unit}':
        raise ValueError('generated_runtime_directory_must_match_profile')
    if profile.runtime.directory is not None and (profile.runtime.token_file is None or profile.runtime.credential_path.is_relative_to(Path(profile.runtime.directory))):
        raise ValueError('generated_profile_requires_a_persistent_control_token_reference')
    import math
    stop_seconds = math.ceil(sum(s.timeout_stop for s in profile.manager.services.values()) if profile.pool is None
                             else (profile.pool.max_workers + 1) * profile.manager.services[profile.pool.service].timeout_stop) + 5
    kind = 'notify' if profile.pool is not None else 'simple'
    notify = 'NotifyAccess=main\nWatchdogSec=30\n' if kind == 'notify' else ''
    return (f'[Unit]\nDescription=Serving runtime\nAfter=network.target\n\n[Service]\nType={kind}\n'
            f'User={user}\nRuntimeDirectory={unit}\nRuntimeDirectoryMode=0700\n'
            f'StateDirectory={unit}\nStateDirectoryMode=0700\nUMask=0077\n{notify}'
            f'ExecStart={_quoted(executable)} start {_quoted(str(Path(config_path).absolute()))}\n'
            f'Restart=on-failure\nRestartSec=2\nTimeoutStopSec={stop_seconds}\nKillMode=control-group\n'
            'NoNewPrivileges=true\nPrivateTmp=true\n\n[Install]\nWantedBy=multi-user.target\n')


def generate_nginx(*, host='127.0.0.1', port=8000, server_name='localhost', listen_host='0.0.0.0', listen_port=80):
    address = ip_address(host)
    listener = ip_address(listen_host)
    if type(listen_port) is not int or not 1 <= listen_port <= 65535:
        raise ValueError("nginx listen port must be 1-65535")
    listening = f"[{listener}]:{listen_port}" if listener.version == 6 else f"{listener}:{listen_port}"
    if not address.is_loopback or type(port) is not int or not 1 <= port <= 65535 or not isinstance(server_name, str) or re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9.-]{0,252}', server_name) is None:
        raise ValueError('nginx profile requires a loopback upstream and a valid server name')
    upstream = f'[{address}]:{port}' if address.version == 6 else f'{address}:{port}'
    return (f'map $http_upgrade $connection_upgrade {{ default upgrade; "" close; }}\n'
            f'upstream application {{ server {upstream}; }}\nserver {{\n    listen {listening};\n    server_name {server_name};\n'
            '    client_max_body_size 1m;\n    location / {\n        proxy_pass http://application;\n'
            '        proxy_http_version 1.1;\n        proxy_set_header Host $host;\n'
            '        proxy_set_header Upgrade $http_upgrade;\n        proxy_set_header Connection $connection_upgrade;\n'
            '        proxy_set_header X-Forwarded-For $remote_addr;\n        proxy_set_header X-Forwarded-Proto $scheme;\n'
            '        proxy_buffering off;\n        proxy_read_timeout 300s;\n    }\n}\n')
