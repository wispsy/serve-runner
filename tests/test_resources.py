import asyncio
from dataclasses import asdict
import json
import os
from pathlib import Path
import resource
import sys
import tempfile
import unittest

from serve_runner import Manager, ResourcePolicy, Service, Supervisor, load_config, resource_capabilities, resource_snapshot


class ResourceTests(unittest.IsolatedAsyncioTestCase):
    async def test_child_ceilings_enforce_exhaustion_and_preserve_parent(self):
        before = resource.getrlimit(resource.RLIMIT_NOFILE)
        with tempfile.TemporaryDirectory(prefix="resource-", dir="/tmp") as temporary:
            path = Path(temporary)
            code = '''import errno,json,os,resource,sys
from pathlib import Path
opened=[]
try:
    while True:
        opened.append(os.open(os.devnull,os.O_RDONLY))
except OSError as error:
    exhausted=error.errno==errno.EMFILE
finally:
    for fd in opened: os.close(fd)
fd=os.open(sys.argv[1],os.O_WRONLY|os.O_CREAT,0o600)
try:
    os.write(fd,b'x'*4096)
    try:
        os.write(fd,b'x')
    except OSError as error:
        file_limit=error.errno==errno.EFBIG
finally:
    os.close(fd)
Path(sys.argv[2]).write_text(json.dumps({'open':resource.getrlimit(resource.RLIMIT_NOFILE)[0],
    'core':resource.getrlimit(resource.RLIMIT_CORE)[0],'exhausted':exhausted,'file_limit':file_limit}))
'''
            service = Service("limited", (sys.executable, "-I", "-c", code, str(path / "payload"), str(path / "report")),
                              resources=ResourcePolicy(max_open_files=64, max_file_bytes=1024), timeout_stop=0.1)
            supervisor = Supervisor(Manager([service]))
            self.assertEqual(await asyncio.wait_for(supervisor.run(), 5), 0)
            result = json.loads((path / "report").read_text())
            self.assertEqual(result, {"open": 64, "core": 0, "exhausted": True, "file_limit": True})
            self.assertEqual((path / "payload").stat().st_size, 1024)
            self.assertGreater(supervisor.resource_usage.self_peak_rss_bytes, 0)
        self.assertEqual(resource.getrlimit(resource.RLIMIT_NOFILE), before)

    async def test_selected_descriptor_survives_limited_exec(self):
        reader, writer = os.pipe()
        try:
            code = "import os,sys; os.write(int(sys.argv[1]),b'inherited')"
            supervisor = Supervisor(Manager([Service("fd", (sys.executable, "-I", "-c", code, str(writer)),
                pass_fds=(writer,), resources=ResourcePolicy(max_open_files=64), timeout_stop=0.1)]))
            self.assertEqual(await supervisor.run(), 0)
            self.assertEqual(os.read(reader, 32), b"inherited")
        finally:
            os.close(reader)
            os.close(writer)

    async def test_setup_failure_redacts_arguments_and_exception_text(self):
        process = await asyncio.create_subprocess_exec(sys.executable, "-I", "-m", "serve_runner._exec",
            json.dumps(asdict(ResourcePolicy())), "private-credential-command", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        output, errors = await process.communicate()
        self.assertEqual(process.returncode, 126)
        self.assertNotIn(b"private-credential-command", output + errors)
        self.assertIn(b"FileNotFoundError", errors)

    async def test_typed_toml_and_platform_capabilities(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "serve.toml"
            path.write_text('[services.test]\ncommand=["true"]\n[services.test.resources]\nmax_open_files=64\ncore_dump_bytes=0\n')
            self.assertEqual(load_config(path).services["test"].resources, ResourcePolicy(max_open_files=64))
        for field, value in (("max_open_files", True), ("max_cpu_seconds", 0), ("max_file_bytes", -1),
                             ("core_dump_bytes", -1), ("max_address_space_bytes", 2**63)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                ResourcePolicy(**{field: value})
        capabilities = resource_capabilities()
        self.assertTrue(capabilities["open_files"])
        if not capabilities["address_space"]:
            with self.assertRaises(NotImplementedError):
                ResourcePolicy(max_address_space_bytes=128 * 1024 * 1024).validate_platform()
        snapshot = resource_snapshot()
        self.assertIn("reaped", snapshot.scope)
        self.assertGreaterEqual(snapshot.reaped_children_user_seconds, 0)

    async def test_policy_never_loosens_inherited_ceilings(self):
        code = '''import resource
from serve_runner import ResourcePolicy
resource.setrlimit(resource.RLIMIT_NOFILE,(48,48))
ResourcePolicy(max_open_files=64).apply()
assert resource.getrlimit(resource.RLIMIT_NOFILE)==(48,48)
'''
        process = await asyncio.create_subprocess_exec(sys.executable, "-I", "-c", code)
        self.assertEqual(await process.wait(), 0)
