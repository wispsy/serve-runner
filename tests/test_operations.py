import asyncio
import base64
from dataclasses import replace
import json
import os
from pathlib import Path
import signal
import struct
import sys
import tempfile
import unittest

from serve_runner import (AsyncWorker, ControlClient, ControlError, ControlServer, DeploymentProfile,
    Manager, RuntimeConfig, RuntimeTarget, Service, Supervisor, WorkerPool, doctor,
    generate_nginx, generate_systemd, load_profile)
from serve_runner.ipc import _read, _write


class Fixture:
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='runner-ops-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.token = self.root / 'control.token'
        self.token.write_bytes(b'x' * 32)
        self.token.chmod(0o600)
        self.config = RuntimeConfig(directory=str(self.root))


class ProfileTests(Fixture, unittest.TestCase):
    def profile(self, suffix=''):
        path = self.root / 'serve.toml'
        path.write_text('[services.once]\ncommand=' + json.dumps([sys.executable, '-c', 'pass']) + '\n' + suffix)
        return path

    def test_precedence_boundaries_and_redacted_doctor(self):
        path = self.profile('[runtime]\ndirectory=' + json.dumps(str(self.root)) + '\nlog_capacity=16\n')
        profile = load_profile(path, overrides={'log_capacity': 8})
        self.assertEqual(profile.runtime.log_capacity, 8)
        self.assertTrue(doctor(profile)['local_control'])
        self.assertNotIn('x' * 32, repr(doctor(profile)))
        for suffix in ('[runtime]\nunknown="private"', '[runtime]\nmax_connections=true',
                       '[runtime]\ntimeout_io=nan', '[runtime]\ndirectory="relative"',
                       '[pool]\nservice="once"', '[private]\ntoken="private"'):
            path = self.profile(suffix)
            with self.subTest(suffix=suffix), self.assertRaises((ValueError, TypeError)):
                load_profile(path)
        self.token.chmod(0o644)
        with self.assertRaises(ValueError):
            doctor(profile)

    def test_reviewable_generators_validate_injection_boundaries(self):
        profile = DeploymentProfile(Manager([Service('once', (sys.executable, '-c', 'pass'))]))
        unit = generate_systemd(profile, '/srv/runtime/serve.toml', '/srv/runtime/env/bin/serve-runner')
        self.assertIn('UMask=0077', unit)
        self.assertIn('KillMode=control-group', unit)
        self.assertIn('Type=simple', unit)
        self.assertIn('proxy_set_header X-Forwarded-For $remote_addr;', generate_nginx())
        self.assertIn('listen 127.0.0.1:8080;', generate_nginx(listen_host='127.0.0.1', listen_port=8080))
        for args in ({'host': '0.0.0.0'}, {'server_name': 'host; injection'}, {'port': True}, {'listen_port': True}, {'listen_host': 'host; invalid'}):
            with self.subTest(args=args), self.assertRaises(ValueError):
                generate_nginx(**args)
        with self.assertRaises(ValueError):
            generate_systemd(profile, '/srv/profile', '/bin/runtime', user='bad\nUser=root')


class ControlTests(Fixture, unittest.IsolatedAsyncioTestCase):
    async def start(self, target, **overrides):
        config = replace(self.config, **overrides)
        server = ControlServer(target, config)
        await server.start()
        self.addAsyncCleanup(server.close)
        return server, ControlClient(config)

    async def request_raw(self, value):
        reader, writer = await asyncio.open_unix_connection(self.config.socket_path)
        try:
            await _write(writer, value, self.config)
            return await _read(reader, self.config)
        finally:
            writer.close()
            await writer.wait_closed()

    async def test_authorization_redaction_journal_and_safe_cleanup(self):
        supervisor = Supervisor(Manager([Service('one', (sys.executable, '-c', 'pass'), env={'TOKEN': 'private'})]))
        server, client = await self.start(RuntimeTarget(supervisor))
        self.assertEqual(self.config.socket_path.stat().st_mode & 0o777, 0o600)
        denied = await self.request_raw({'v': 1, 'op': 'stop', 'token': base64.b64encode(b'wrong' * 8).decode()})
        self.assertFalse(denied['ok'])
        self.assertFalse(supervisor._stop.is_set())
        inspected = await client.request('inspect')
        self.assertNotIn('private', repr(inspected))
        self.assertNotIn('command', repr(inspected))
        self.assertNotIn('TOKEN', repr(inspected))
        for _ in range(4):
            await client.request('status')
        events = await client.request('logs', limit=2)
        self.assertEqual(len(events), 2)
        self.assertNotIn('x' * 32, repr(events))
        self.config.socket_path.unlink()
        self.config.socket_path.write_text('replacement')
        await server.close()
        self.assertEqual(self.config.socket_path.read_text(), 'replacement')

    async def test_concurrent_scale_and_rolling_reload(self):
        entered, release = asyncio.Event(), asyncio.Event()
        count = 0
        def factory(name):
            nonlocal count
            count += 1
            index = count
            async def workload(listeners, ready, stopped):
                if index == 2:
                    entered.set()
                    await release.wait()
                ready.set()
                await stopped.wait()
            return AsyncWorker(workload)
        pool = WorkerPool(factory)
        await pool.start()
        self.addAsyncCleanup(pool.close)
        _, client = await self.start(RuntimeTarget(pool))
        operation = asyncio.create_task(client.request('scale', size=2))
        await entered.wait()
        with self.assertRaises(ControlError):
            await client.request('reload')
        self.assertEqual((await client.request('status'))['workers'], 1)
        release.set()
        await operation
        self.assertEqual(len(pool.workers), 2)
        previous = set(pool.workers)
        await client.request('reload')
        self.assertFalse(previous & set(pool.workers))
        await client.request('stop')
        await asyncio.sleep(0)
        self.assertTrue(pool._stop.is_set())

    async def test_deadlines_invalid_frames_and_target_failures_are_bounded(self):
        class Target:
            def snapshot(self, **kwargs):
                raise RuntimeError('private credential')
            async def scale(self, size):
                await asyncio.Event().wait()
            def stop(self):
                raise AssertionError('must not stop')
        server, client = await self.start(Target(), timeout_io=0.03, timeout_operation=0.03, log_capacity=2)
        with self.assertRaises(ControlError):
            await client.request('status')
        with self.assertRaises(ControlError):
            await client.request('scale', size=1)
        self.assertNotIn('private', repr(server._events))
        reader, writer = await asyncio.open_unix_connection(self.config.socket_path)
        writer.write(struct.pack('!I', self.config.max_frame_bytes + 1))
        await writer.drain()
        result = await asyncio.wait_for(_read(reader, self.config), 1)
        self.assertFalse(result['ok'])
        writer.close()
        await writer.wait_closed()
        self.assertLessEqual(len(server._events), 2)
        with self.assertRaises(ValueError):
            self.token.chmod(0o644)
            await ControlClient(self.config).request('status')
