"""Parse generated profiles without installing units, starting nginx or changing routing."""

import argparse
import json
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile

from serve_runner import (DeploymentProfile, HealthPolicy, Manager, PoolConfig, Service,
                          generate_nginx, generate_systemd)


def qualify(nginx, systemd):
    with tempfile.TemporaryDirectory(prefix='runner-profile-') as directory:
        root = Path(directory)
        (root / "logs").mkdir()
        units = []
        for pool in (False, True):
            service = Service('app', (sys.executable, '-c', 'pass'),
                              health=HealthPolicy(kind='heartbeat', path=str(root / '{worker_id}.json')))
            profile = DeploymentProfile(Manager([service]), pool=PoolConfig('app') if pool else None)
            path = root / ('pool.service' if pool else 'services.service')
            path.write_text(generate_systemd(profile, str(root / 'serve.toml'), sys.executable))
            units.append(str(path))
        if systemd:
            subprocess.run([systemd, 'verify', '--man=no', *units], check=True, capture_output=True)
        with socket.socket() as reservation:
            reservation.bind(('127.0.0.1', 0))
            port = reservation.getsockname()[1]
        path = root / 'nginx.conf'
        path.write_text(f'daemon off;\nmaster_process off;\nerror_log stderr;\npid {root / "nginx.pid"};\nevents {{}}\nhttp {{\naccess_log off;\nclient_body_temp_path {root / "body"};\nproxy_temp_path {root / "proxy"};\n' + generate_nginx(listen_host='127.0.0.1', listen_port=port) + '}\n')
        subprocess.run([str(Path(nginx).absolute()), '-t', '-p', str(root) + '/', '-c', str(path)], check=True, capture_output=True)
        return {'systemd': 'pass' if systemd else 'not_available_on_this_platform',
                'systemd_profiles': ['simple', 'notify'], 'nginx_syntax': 'pass',
                'services_started': False}


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--nginx', required=True)
    parser.add_argument('--systemd', default=shutil.which('systemd-analyze'))
    parser.add_argument('--skip-systemd', action='store_true')
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    if not args.systemd and not args.skip_systemd:
        parser.error('systemd-analyze is required for the Linux qualification')
    failed = False
    try:
        result = qualify(args.nginx, args.systemd)
    except subprocess.CalledProcessError as exc:
        failed = True
        result = {'status': 'fail', 'check': Path(exc.cmd[0]).name,
                  'diagnostic': (exc.stderr or exc.stdout or b'').decode(errors='replace')[:4096],
                  'services_started': False}
    raw = json.dumps(result, indent=2) + '\n'
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(raw)
    print(raw, end='')
    if failed:
        raise SystemExit(1)
