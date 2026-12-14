"""Change request: late rows applied to the saved state, and R5 needing 3 in a row.

The check that matters: applying late rows to the state saved by the first run
must give exactly what a full re-read of (feed + late rows) gives, with no R2
cut-off for the late delivery.
"""
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from noc.config import Config
from noc.late import apply_late_and_report
from noc.pipeline import run
from tests.test_pipeline_e2e import HEADER, build_feed, ts

LATE = [
    # replace (higher ingest_seq): S2-1 now down at 22, 23, 24, joining 20-21 and 25 into one outage
    f"200,{ts(22)},S2-1,3200,0.5,0,0,0,0\n",
    f"201,{ts(23)},S2-1,3300,0.5,0,0,0,0\n",
    f"202,{ts(24)},S2-1,3400,0.5,0,0,0,0\n",
    f"203,{ts(30)},S1-1,1600,50,3,0,5,300\n",          # fills a slot after the last reading
    f"204,{ts(12)},S1-2,2250,40,3,0,5,300\n",          # replaces: higher ingest_seq (R1)
    f"1,{ts(3)},S1-2,9,10,3,0,5,300\n",                # loses: lower ingest_seq (R1)
    f"205,{ts(15)},S3-1,5000,50,3,0,5,300\n",          # after decommission: dropped
    f"206,{ts(5)},XX-9,1,50,3,0,5,300\n",              # unknown cell
    "garbage line\n",                                  # malformed
]


class LateRows(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        d = cls.dir = Path(cls.tmp.name)
        build_feed(d)
        cls.files = (d / "kpi_5min.csv", d / "cells.csv", d / "maintenance.csv")
        cls.base = run(*cls.files, Config(), workers=2, keep_state=True)
        (d / "late.csv").write_text(HEADER + "".join(LATE), encoding="utf-8")
        (d / "empty.csv").write_text(HEADER, encoding="utf-8")
        cfg3 = Config(min_down_run=3)
        cls.change = apply_late_and_report(cls.base["state"], d / "late.csv", d / "cells.csv",
                                           d / "maintenance.csv", cfg3)
        # Oracle: full re-read of feed + late rows, nothing too late.
        (d / "all.csv").write_text((d / "kpi_5min.csv").read_text(encoding="utf-8")
                                   + "".join(LATE), encoding="utf-8")
        cls.full = run(d / "all.csv", d / "cells.csv", d / "maintenance.csv",
                       replace(cfg3, max_lateness_sec=10 * 86400), workers=2)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_empty_late_file_reproduces_the_baseline(self):
        same = apply_late_and_report(self.base["state"], self.dir / "empty.csv",
                                     self.dir / "cells.csv", self.dir / "maintenance.csv", Config())
        self.assertEqual(same["answers"], self.base["answers"])
        self.assertEqual(same["incidents"], self.base["incidents"])

    def test_matches_a_full_reread_of_feed_plus_late_rows(self):
        self.assertEqual(self.change["answers"], self.full["answers"])
        self.assertEqual(self.change["incidents"], self.full["incidents"])
        self.assertEqual(self.change["network_gb"], self.full["network_gb"])

    def test_r1_fills_replaces_and_rejects(self):
        late = self.change["stats"]["late"]
        self.assertEqual(late, {"rows": 9, "filled": 1, "replaced": 4, "lost_r1": 1,
                                "after_decommission": 1, "unknown_cell": 1, "malformed": 1,
                                "out_of_range": 0})
        self.assertEqual(self.change["answers"]["A1_clean_readings"], 101)

    def test_both_changes_needed_for_the_incident(self):
        # With R5 = 3 alone, S2-1's 2-slot run no longer counts; the late rows make it 6.
        only_r5 = run(*self.files, Config(min_down_run=3), workers=2)
        self.assertEqual(only_r5["answers"]["A3_unplanned_incidents"], 0)
        self.assertEqual(self.change["answers"]["A3_unplanned_incidents"], 1)
        inc = [i for i in self.change["incidents"] if not i["planned"]][0]
        self.assertEqual((inc["site_id"], inc["start_idx"], inc["end_idx"]), ("S2", 20, 26))

    def test_state_is_not_modified(self):
        again = apply_late_and_report(self.base["state"], self.dir / "empty.csv",
                                      self.dir / "cells.csv", self.dir / "maintenance.csv", Config())
        self.assertEqual(again["answers"], self.base["answers"])


if __name__ == "__main__":
    unittest.main()
