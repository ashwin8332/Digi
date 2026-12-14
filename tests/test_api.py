"""API contract tests against a real server on a random local port."""
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

from noc.config import Config
from noc.pipeline import run
from noc.serve import HANDOVER_REF, Store, make_handler
from tests.test_pipeline_e2e import build_feed


class ApiContract(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        root = Path(cls.tmp.name)
        build_feed(root)
        report = run(root / "kpi_5min.csv", root / "cells.csv", root / "maintenance.csv",
                     Config(), workers=2)
        out = root / "out" / "baseline"
        out.mkdir(parents=True)
        (out / "timeline.json").write_text(json.dumps(report.pop("timeline")), encoding="utf-8")
        (out / "report.json").write_text(json.dumps(report), encoding="utf-8")
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(Store(root / "out")))
        cls.base = f"http://127.0.0.1:{cls.srv.server_address[1]}"
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()
        cls.tmp.cleanup()

    def get(self, path):
        try:
            with urllib.request.urlopen(self.base + path) as r:
                return r.status, r.headers.get("Content-Type", ""), r.read()
        except urllib.error.HTTPError as e:
            return e.code, e.headers.get("Content-Type", ""), e.read()

    def get_json(self, path):
        code, ctype, body = self.get(path)
        self.assertIn("application/json", ctype, path)
        return code, json.loads(body)

    def test_every_json_document_has_handover_ref(self):
        paths = ["/api/runs", "/api/summary", "/api/incidents", "/api/incidents?planned=1",
                 "/api/sleeping", "/api/heatmap", "/api/cell/S1-1",
                 "/api/cell/NOPE-9", "/api/summary?run=missing", "/api/summary?run=../etc",
                 "/api/nothing-here"]
        for p in paths:
            with self.subTest(path=p):
                _, doc = self.get_json(p)
                self.assertEqual(doc["handover_ref"], HANDOVER_REF)

    def test_summary_answers(self):
        code, doc = self.get_json("/api/summary")
        self.assertEqual(code, 200)
        self.assertEqual(doc["answers"]["A1_clean_readings"], 100)
        self.assertEqual(doc["counts"], {"incidents": 2, "unplanned": 1, "planned": 1, "sleeping": 0})

    def test_incident_filter(self):
        _, planned = self.get_json("/api/incidents?planned=1")
        _, unplanned = self.get_json("/api/incidents?planned=0")
        self.assertEqual([i["site_id"] for i in planned["incidents"]], ["S1"])
        self.assertEqual([i["site_id"] for i in unplanned["incidents"]], ["S2"])

    def test_cell_detail(self):
        code, doc = self.get_json("/api/cell/S1-1")
        self.assertEqual(code, 200)
        self.assertEqual(len(doc["status"]), 576)
        self.assertEqual([i["site_id"] for i in doc["incidents"]], ["S1"])

    def test_errors_are_json_404s(self):
        for p in ("/api/cell/NOPE-9", "/api/summary?run=missing", "/api/summary?run=../etc", "/api/nothing"):
            with self.subTest(path=p):
                code, doc = self.get_json(p)
                self.assertEqual(code, 404)
                self.assertIn("error", doc)

    def test_console_page_and_no_path_traversal(self):
        code, ctype, body = self.get("/")
        self.assertEqual(code, 200)
        self.assertIn("text/html", ctype)
        self.assertIn(b"NOC", body)
        self.assertEqual(self.get("/../noc/config.py")[0], 404)
        self.assertEqual(self.get("/%2e%2e/noc/config.py")[0], 404)


if __name__ == "__main__":
    unittest.main()
