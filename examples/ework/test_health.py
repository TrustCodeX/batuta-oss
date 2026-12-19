import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from worker import healthy, mark_progress


class TestHealth(unittest.TestCase):
    def test_progress_requires_recent_registration(self):
        self.assertFalse(healthy_without_path())
        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "progress"
            with patch.dict(os.environ, {"BATUTA_HEALTH_FILE": str(marker)}, clear=True):
                self.assertFalse(healthy())
                mark_progress()
                self.assertTrue(healthy())
                probe = [sys.executable, "-IB", str(Path(__file__).with_name("worker.py")), "healthcheck"]
                self.assertEqual(subprocess.run(probe).returncode, 0)
                for age in (121, -60):
                    stamp = time.time() - age
                    os.utime(marker, (stamp, stamp))
                    self.assertFalse(healthy())
                    self.assertEqual(subprocess.run(probe).returncode, 1)


@patch.dict(os.environ, {}, clear=True)
def healthy_without_path():
    mark_progress()
    return healthy()
