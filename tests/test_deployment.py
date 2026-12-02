import asyncio
import json
import os
from pathlib import Path
import signal
import sys
import tempfile
import unittest

from serve_runner import (ControlClient, ListeningSocket, Manager, Service, Supervisor,
                          load_profile, run_profile)


class DeploymentTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='runner-deploy-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        token = self.root / 'control.token'
        token.write_bytes(b't' * 32)
        token.chmod(0o600)
        self.secret = self.root / 'application.secret'
        self.secret.write_text('private-fixture\n')
        self.secret.chmod(0o600)
        self.path = self.root / 'serve.toml'
        command = [sys.executable, '-I', str(Path(__file__).with_name('control_worker.py'))]
        self.path.write_text('[services.app]\ncommand=' + json.dumps(command) + '\ntimeout_stop=0.2\n'
            '[services.app.env_files]\nAPP_SECRET=' + json.dumps(str(self.secret)) + '\n'
            '[services.app.health]\nkind="heartbeat"\ninterval=0.01\ntimeout=0.1\npath=' + json.dumps(str(self.root / '{worker_id}.json')) + '\n'
            '[runtime]\ndirectory=' + json.dumps(str(self.root)) + '\n'
            '[pool]\nservice="app"\nsize=1\nmax_workers=2\n')
        self.profile = load_profile(self.path)

    async def until(self, predicate):
        async with asyncio.timeout(5):
            while not predicate():
                await asyncio.sleep(0.01)

    async def ready(self, client):
        await self.until(self.profile.runtime.socket_path.exists)
        async with asyncio.timeout(5):
            while not (await client.request('status'))['ready']:
                await asyncio.sleep(0.01)

    async def test_runtime_control_scale_reload_secret_and_listener_handoff(self):
        listener = ListeningSocket.tcp()
        port = listener.address[1]
        task = asyncio.create_task(run_profile(self.profile, listeners=(listener,)))
        client = ControlClient(self.profile.runtime)
        try:
            await self.ready(client)
            self.assertTrue((self.root / 'secret-confirmed').exists())
            self.assertTrue(any(json.loads(p.read_text())['progress'] == port for p in self.root.glob('*.json')))
            await client.request('scale', size=2)
            old = {item['name'] for item in (await client.request('inspect'))['items']}
            await client.request('reload')
            inspected = await client.request('inspect')
            self.assertEqual(inspected['workers'], 2)
            self.assertFalse(old & {item['name'] for item in inspected['items']})
            self.assertNotIn('private-fixture', repr(inspected))
            await client.request('stop')
            self.assertEqual(await asyncio.wait_for(task, 5), 0)
        finally:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(listener.socket.fileno(), -1)
        self.assertFalse(list(self.root.glob('worker-*')))
        self.assertFalse(self.profile.runtime.socket_path.exists())

    async def test_cli_activation_and_sigterm_cleanup(self):
        listener = ListeningSocket.tcp()
        self.addCleanup(listener.close)
        port = listener.address[1]
        code = ('import os,sys;os.dup2(int(sys.argv[1]),3);'
                'os.environ.update(LISTEN_PID=str(os.getpid()),LISTEN_FDS="1");'
                'from serve_runner.cli import main;sys.argv=["serve-runner","start",sys.argv[2]];main()')
        process = await asyncio.create_subprocess_exec(sys.executable, '-I', '-c', code,
            str(listener.socket.fileno()), str(self.path), pass_fds=(listener.socket.fileno(),),
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        try:
            await self.ready(ControlClient(self.profile.runtime))
            self.assertTrue(any(json.loads(p.read_text())['progress'] == port for p in self.root.glob('*.json')))
            process.send_signal(signal.SIGTERM)
            self.assertEqual(await asyncio.wait_for(process.wait(), 5), 0)
            self.assertFalse(self.profile.runtime.socket_path.exists())
            self.assertFalse(list(self.root.glob('worker-*')))
            self.assertGreaterEqual(listener.socket.fileno(), 0)
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
            await process.communicate()

    async def test_invalid_secret_reference_never_launches_process(self):
        marker = self.root / 'unexpected'
        self.secret.chmod(0o644)
        service = Service('once', (sys.executable, '-c', f'from pathlib import Path;Path({str(marker)!r}).touch()'),
                          env_files={'TOKEN': str(self.secret)})
        self.assertNotIn('application.secret', repr(service))
        with self.assertRaises(ValueError):
            await Supervisor(Manager([service])).run()
        self.assertFalse(marker.exists())
