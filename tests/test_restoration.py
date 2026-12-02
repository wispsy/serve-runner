"""Real process interruption, restoration and application idempotency regression."""

import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest


class RestorationTests(unittest.TestCase):
    def test_interrupted_upgrade_rollback_and_clean_restore(self):
        path = Path(__file__).resolve().parents[1] / "scripts/qualify_restoration.py"
        spec = importlib.util.spec_from_file_location("restoration_profile", path)
        profile = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(profile)
        with tempfile.TemporaryDirectory(prefix="runner-restore-test-", dir="/tmp") as temporary:
            report = profile.exercise(sys.executable, sys.executable, Path(temporary))
        self.assertEqual(report["rollback"]["committed_application_rows"], 2)
        self.assertEqual(report["restore"]["expired_leases_reconciled"], 3)
        self.assertEqual(report["restore"]["application_effect_rows"], 1)
        self.assertEqual(report["restore"]["retry_attempts"], 2)
