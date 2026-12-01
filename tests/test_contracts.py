from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from serve_runner import Manager, RestartPolicy, Service, ServiceState, load_config, transition


class ServiceTests(unittest.TestCase):
    def test_invalid_definitions(self):
        for fields in ({"name": "bad name"}, {"command": "echo x"}, {"command": ("",)},
                       {"command": ("echo", "\0")}, {"depends_on": ("worker",)},
                       {"max_restarts": True}, {"max_restarts": -1}, {"backoff_initial": float("nan")},
                       {"backoff_max": 0.01}, {"timeout_stop": 0}, {"restart": "forever"},
                       {"env": {"bad=key": "x"}}, {"env": {"key": 2}}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                Service(**({"name": "worker", "command": ("echo", "ok")} | fields))

    def test_environment_is_copied_and_hidden(self):
        env = {"EXAMPLE": "private-value"}
        service = Service("worker", ("echo", "ok"), env=env)
        env["EXAMPLE"] = "changed"
        self.assertEqual(service.env["EXAMPLE"], "private-value")
        self.assertNotIn("private-value", repr(service))
        self.assertEqual(Service("once", ("echo",), restart="on-failure").restart, RestartPolicy.ON_FAILURE)

    def test_lifecycle_rejects_invalid_transition(self):
        self.assertEqual(transition(ServiceState.PENDING, ServiceState.STARTING), ServiceState.STARTING)
        with self.assertRaises(ValueError):
            transition(ServiceState.STOPPED, ServiceState.RUNNING)

    def test_topological_order(self):
        manager = Manager([Service("web", ("echo",), depends_on=("db",)), Service("db", ("echo",))])
        self.assertEqual([s.name for s in manager.start_order], ["db", "web"])
        with self.assertRaises(TypeError):
            manager.services["extra"] = Service("extra", ("echo",))

    def test_missing_cycles_duplicates_and_budget(self):
        for services in ([], [Service("x", ("echo",), depends_on=("missing",))],
                         [Service("x", ("echo",)), Service("x", ("echo",))],
                         [Service("x", ("echo",), depends_on=("y",)), Service("y", ("echo",), depends_on=("x",))],
                         [Service(f"w{n}", ("echo",)) for n in range(257)]):
            with self.subTest(count=len(services)), self.assertRaises(ValueError):
                Manager(services)

    def test_strict_toml(self):
        cases = [('''[services.once]
command = ["python", "-c", "pass"]
restart = "never"
''', True), ('[services.once]\ncommand = "echo"', False),
                 ('[services.once]\ncommand = ["echo"]\nunknown = true', False),
                 ('[services.once]\ncommand = ["echo"]\nmax_restarts = true', False),
                 ('[project]\nname = "example"', False), ('[services.once]', False)]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "serve.toml"
            for content, valid in cases:
                path.write_text(content)
                if valid:
                    self.assertEqual(load_config(path).start_order[0].name, "once")
                else:
                    with self.assertRaises(ValueError):
                        load_config(path)

    def test_cli_reports_configuration_failure(self):
        result = subprocess.run([sys.executable, "-m", "serve_runner", "validate", "/missing/serve.toml"], capture_output=True)
        self.assertEqual(result.returncode, 2)
