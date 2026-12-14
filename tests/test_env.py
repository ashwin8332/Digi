"""Optional NOC_* environment variables set CLI defaults; .env.example matches the defaults."""
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class EnvDefaults(unittest.TestCase):
    def test_env_example_lists_the_real_defaults(self):
        values = dict(line.split("=", 1) for line in (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
                      if line and not line.startswith("#"))
        self.assertEqual(values, {"NOC_HOST": "127.0.0.1", "NOC_PORT": "8000", "NOC_DATA": "data",
                                  "NOC_WORKERS": "4", "NOC_OUT": "out"})

    def test_pipeline_reads_env_and_flags_win(self):
        from tests.test_pipeline_e2e import build_feed
        with tempfile.TemporaryDirectory() as t:
            d = Path(t)
            build_feed(d)
            env = {**os.environ, "NOC_DATA": str(d), "NOC_OUT": str(d / "env_out"), "NOC_WORKERS": "2"}
            out = subprocess.run([sys.executable, "-m", "noc.pipeline", "--workers", "1"], cwd=ROOT, env=env,
                                 capture_output=True, text=True, check=True).stdout
            self.assertIn("with 1 worker(s)", out)                 # flag beats NOC_WORKERS=2
            self.assertTrue((d / "env_out" / "baseline" / "report.json").exists())   # NOC_OUT used
            self.assertIn("A1_clean_readings: 100", out)           # NOC_DATA used


if __name__ == "__main__":
    unittest.main()
