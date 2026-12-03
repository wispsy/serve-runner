"""Installed first-party relay supervision with independent signaling availability."""

import argparse
import asyncio
from dataclasses import replace
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import platform
import secrets
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
import traceback
from urllib.request import urlopen

from serve_runner import CommandWorker, HealthPolicy, HealthResult, Service
from serve_runner.health import builtin_check


def receipt(path):
    descriptor = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_NONBLOCK', 0))
    with os.fdopen(descriptor, 'rb') as source:
        info = os.fstat(source.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077 or info.st_size > 4096:
            raise ValueError('private_receipt_required')
        payload = source.read(4097)
    if len(payload) > 4096:
        raise ValueError('private_receipt_required')
    value = json.loads(payload)
    if not isinstance(value, dict):
        raise ValueError('private_receipt_required')
    return value


def current_health(ready_path, heartbeat_path):
    current_pid, observed_at = None, 0
    async def check(definition, process):
        nonlocal current_pid, observed_at
        if current_pid != process.pid:
            current_pid, observed_at = process.pid, time.monotonic()
        ready = receipt(ready_path)
        heartbeat = await builtin_check(replace(definition,
            health=replace(definition.health, kind='heartbeat', path=str(heartbeat_path))), process)
        admitted = ready.get('pid') == process.pid and ready.get('ready') is True
        admitted = admitted and 'turn-udp' in ready.get('capabilities', ())
        admitted = admitted and heartbeat.ready and heartbeat.heartbeat_at >= observed_at
        return HealthResult(heartbeat.live, admitted, heartbeat.progress, heartbeat.heartbeat_at)
    return check


async def eventually(predicate, *, timeout=10):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(0.01)


def signaling_health(origin):
    with urlopen(origin + '/health', timeout=2) as response:
        return json.load(response)


async def binding(address):
    from serve_gateway.stun import MessageClass, Method, StunMessage, decode, encode
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setblocking(False)
    try:
        request = StunMessage(Method.BINDING, MessageClass.REQUEST, secrets.token_bytes(12))
        await asyncio.get_running_loop().sock_sendto(sock, encode(request), address)
        data = await asyncio.wait_for(asyncio.get_running_loop().sock_recv(sock, 4096), 2)
        response = decode(data)
        assert response.kind == MessageClass.SUCCESS and response.transaction_id == request.transaction_id
    finally:
        sock.close()


async def run(report):
    import serve_gateway
    import serve_runner
    assert all('site-packages' in module.__file__ for module in (serve_gateway, serve_runner)), 'normal installed packages required'
    report['versions'] = {'gateway': version('serve-gateway'), 'runner': version('serve-runner')}
    project = Path(__file__).resolve().parents[1]
    import tomllib
    report['gateway_revision'] = tomllib.loads((project / 'pyproject.toml').read_text())['tool']['uv']['sources']['serve-gateway']['rev']
    pids = set()
    with tempfile.TemporaryDirectory(prefix='relay-recovery-', dir='/tmp') as temporary:
        root = Path(temporary)
        secret, manifest = root / 'secret', root / 'manifest'
        secret.write_bytes(secrets.token_bytes(32))
        manifest.write_text(json.dumps({'v': 1, 'peers': {'alpha': secrets.token_urlsafe(32)}, 'pairs': []}))
        secret.chmod(0o600)
        manifest.chmod(0o600)
        listener = socket.socket()
        listener.bind(('127.0.0.1', 0))
        listener.listen(16)
        origin = 'http://127.0.0.1:' + str(listener.getsockname()[1])
        signal_ready, relay_ready = root / 'signal.ready', root / 'relay.ready'
        heartbeat, metrics = root / 'relay.heartbeat', root / 'relay.metrics'
        relay_check = current_health(relay_ready, heartbeat)
        async def signal_check(definition, process):
            value = await asyncio.to_thread(signaling_health, origin)
            return HealthResult(value['live'], value['ready'] and value['pid'] == process.pid)
        signaling = CommandWorker(Service('signaling',
            (sys.executable, '-I', '-m', 'serve_gateway.signaling_demo', '--manifest', str(manifest),
             '--fd', str(listener.fileno()), '--ready', str(signal_ready)), pass_fds=(listener.fileno(),),
            health=HealthPolicy(interval=0.05, timeout=1), timeout_stop=2), health_check=signal_check)
        relay = CommandWorker(Service('relay', (sys.executable, '-I', '-m', 'serve_gateway.turn_server',
            '--secret-file', str(secret), '--port', '0', '--tcp-port', '0',
            '--ready', str(relay_ready), '--heartbeat', str(heartbeat), '--metrics', str(metrics)),
            health=HealthPolicy(interval=0.05, timeout=1, heartbeat_timeout=1),
            restart='on-failure', max_restarts=2, backoff_initial=0.1, backoff_max=0.1,
            backoff_jitter=0, timeout_stop=2), health_check=relay_check)
        try:
            await signaling.start(())
            await relay.start(())
            signal_pid = signaling._supervisor.processes['signaling'].pid
            process = relay._supervisor.processes['relay']
            pids.update((signal_pid, process.pid))
            report['initial_health'] = {'signaling': signaling.ready, 'relay': relay.ready}
            await binding(tuple(receipt(relay_ready)['address']))
            # A fresh-looking heartbeat plus a stale PID must still be refused.
            stale = dict(receipt(relay_ready))
            from serve_gateway.runtime_files import write_receipt
            probe_ready, probe_heartbeat = root / 'probe.ready', root / 'probe.heartbeat'
            write_receipt(probe_ready, stale)
            write_receipt(probe_heartbeat, {'timestamp': time.monotonic(), 'ready': True})
            probe = current_health(probe_ready, probe_heartbeat)
            await probe(relay.service, process)
            write_receipt(probe_heartbeat, {'timestamp': time.monotonic(), 'ready': True})
            assert (await probe(relay.service, process)).ready
            write_receipt(probe_ready, {**stale, 'pid': process.pid + 1})
            assert not (await probe(relay.service, process)).ready
            write_receipt(probe_ready, stale)
            write_receipt(probe_heartbeat, {'timestamp': time.monotonic() - 10, 'ready': True})
            assert not (await probe(relay.service, process)).ready
            probe_ready.unlink()
            probe_heartbeat.unlink()
            report['stale_pid_and_heartbeat_refused'] = True
            for cycle in range(2):
                process = relay._supervisor.processes['relay']
                old_pid = process.pid
                process.send_signal(signal.SIGKILL)
                assert (await asyncio.to_thread(signaling_health, origin))['pid'] == signal_pid
                await eventually(lambda: relay.ready and relay._supervisor.statuses['relay'].restarts == cycle + 1 and
                    relay._supervisor.statuses['relay'].pid != old_pid)
                replacement = relay._supervisor.processes['relay']
                pids.add(replacement.pid)
                assert receipt(relay_ready)['pid'] == replacement.pid
                assert receipt(metrics)['pid'] == replacement.pid
                await binding(tuple(receipt(relay_ready)['address']))
                healthy = await asyncio.to_thread(signaling_health, origin)
                assert healthy['ready'] and healthy['pid'] == signal_pid and signaling.ready
            report['recovery'] = {'forced_crashes': 2, 'restarts': relay._supervisor.statuses['relay'].restarts,
                'current_pid_readiness': True, 'independent_signaling_pid_unchanged': True}
            report['metrics'] = {key: receipt(metrics)[key] for key in ('allocations', 'permissions', 'channels', 'dropped')}
        finally:
            await relay.stop()
            await signaling.stop()
            listener.close()
        assert all(not path.exists() for path in (signal_ready, relay_ready, heartbeat, metrics))
        for pid in pids:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                continue
            raise AssertionError('owned_process_not_reaped')
        report['cleanup'] = {'reaped_processes': len(pids), 'owned_receipts_removed': True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=Path('reports/relay.json'))
    args = parser.parse_args()
    report = {'passed': False, 'python': platform.python_version(), 'platform': platform.platform(),
        'source': subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip(),
        'profile_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    started = time.monotonic()
    try:
        asyncio.run(run(report))
        report['passed'] = True
    except Exception as error:
        report['failure'] = type(error).__name__
        report['failure_location'] = [{'function': frame.name, 'line': frame.lineno}
            for frame in traceback.extract_tb(error.__traceback__) if frame.filename == __file__]
    finally:
        report['elapsed_seconds'] = round(time.monotonic() - started, 3)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + '\n')
    print(json.dumps(report))
    if not report['passed']:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
