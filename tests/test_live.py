"""Live page back end: dataset upload, background run, Server-Sent Events."""
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

from noc.config import Config
from noc.live import LiveRunner
from noc.pipeline import run
from noc.serve import HANDOVER_REF, Store, make_handler
from tests.test_other_dataset import shift_and_swap
from tests.test_pipeline_e2e import build_feed


class ProgressCallback(unittest.TestCase):
    def test_progress_reports_every_row_and_same_answers(self):
        with tempfile.TemporaryDirectory() as t:
            d = Path(t)
            build_feed(d)
            snaps = []
            rep = run(d / "kpi_5min.csv", d / "cells.csv", d / "maintenance.csv", Config(),
                      workers=2, progress=snaps.append)
            last = snaps[-1]
            self.assertEqual(last["rows"], 103)
            self.assertEqual(last["totals"]["clean"], 100)
            self.assertEqual(last["totals"]["traffic_bytes"], 9550)
            self.assertGreaterEqual(last["outages_so_far"], 2)
            self.assertEqual(rep["answers"]["A1_clean_readings"], 100)


class LiveApi(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.tmp.name)
        cls.src = cls.root / "src"
        cls.src.mkdir()
        build_feed(cls.src)
        shift_and_swap(cls.src)                  # other dates, other ratio vendor
        out = cls.root / "out"
        cls.live = LiveRunner(cls.root, out)
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(Store(out), cls.live))
        cls.srv.daemon_threads = True
        cls.base = f"http://127.0.0.1:{cls.srv.server_address[1]}"
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()
        cls.tmp.cleanup()

    def call(self, method, path, body=None):
        data = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
        req = urllib.request.Request(self.base + path, data=data, method=method)
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())

    def test_1_upload_rejects_bad_names(self):
        self.assertEqual(self.call("PUT", "/api/datasets/default/cells.csv", b"x")[0], 400)
        self.assertEqual(self.call("PUT", "/api/datasets/ok/evil.py", b"x")[0], 400)
        self.assertEqual(self.call("PUT", "/api/datasets/..%2Fx/cells.csv", b"x")[0], 400)

    def test_2_incomplete_and_unknown_datasets_refused(self):
        code, doc = self.call("PUT", "/api/datasets/half/cells.csv",
                              (self.src / "cells.csv").read_bytes())
        self.assertEqual(code, 201)
        self.assertFalse(doc["dataset"]["ready"])
        self.assertEqual(self.call("POST", "/api/live/start", {"dataset": "half"})[0], 400)
        self.assertEqual(self.call("POST", "/api/live/start", {"dataset": "nope"})[0], 400)

    def test_3_upload_run_and_stream_another_dataset(self):
        for f in ("kpi_5min.csv", "cells.csv", "maintenance.csv"):
            code, doc = self.call("PUT", f"/api/datasets/march/{f}", (self.src / f).read_bytes())
            self.assertEqual(code, 201)
        self.assertTrue(doc["dataset"]["ready"])
        code, doc = self.call("GET", "/api/datasets")
        self.assertIn("march", [d["name"] for d in doc["datasets"]])
        self.assertEqual(doc["handover_ref"], HANDOVER_REF)

        stream = urllib.request.urlopen(self.base + "/api/live/stream", timeout=30)
        code, doc = self.call("POST", "/api/live/start", {"dataset": "march", "workers": 2})
        self.assertEqual(code, 202)
        final = None
        for raw in stream:
            if not raw.startswith(b"data: "):
                continue
            snap = json.loads(raw[6:])
            self.assertEqual(snap["handover_ref"], HANDOVER_REF)
            if snap["phase"] in ("done", "error"):
                final = snap
                break
        stream.close()
        self.assertEqual(final["phase"], "done", final.get("error"))
        a = final["answers"]
        self.assertEqual(a["A1_clean_readings"], 100)
        self.assertEqual(a["A3_unplanned_incidents"], 1)
        self.assertEqual(a["A4_mean_prb_pct"], 50.0)
        self.assertEqual(final["config"]["feed_start"], "2027-03-01T00:00:00+00:00")
        self.assertEqual(final["config"]["prb_ratio_vendors"], ["BRAVO"])
        saved = self.root / "out" / "datasets" / "march" / "baseline"
        self.assertTrue((saved / "report.json").exists())
        self.assertTrue((saved / "timeline.json").exists())
        code, doc = self.call("GET", "/api/live/status")
        self.assertEqual(doc["phase"], "done")


if __name__ == "__main__":
    unittest.main()
