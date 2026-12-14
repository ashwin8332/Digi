"""A different dataset: other dates, and a different vendor sending PRB as a ratio.

Built by rewriting the hand-made e2e feed: every date moves to March 2027 and the
PRB units swap (CHARLIE now sends %, BRAVO sends 0-1). The answers must be the
same as for the original feed, because nothing else changed.
"""
import tempfile
import unittest
from pathlib import Path

from noc.config import Config
from noc.pipeline import run
from tests.test_pipeline_e2e import build_feed


def shift_and_swap(folder: Path) -> None:
    def shift(text: str) -> str:
        return (text.replace("2026-12-07", "2027-03-01")
                    .replace("2026-12-09", "2027-03-03"))

    for name in ("cells.csv", "maintenance.csv"):
        p = folder / name
        p.write_text(shift(p.read_text(encoding="utf-8")), encoding="utf-8")

    kpi = folder / "kpi_5min.csv"
    lines = kpi.read_text(encoding="utf-8").splitlines(keepends=True)
    out = [lines[0]]
    for line in lines[1:]:
        f = shift(line).rstrip("\n").split(",")
        if f[2] == "S2-1" and f[4]:            # CHARLIE: ratio -> percentage
            f[4] = str(round(float(f[4]) * 100, 4))
        elif f[2] == "S3-1" and f[4]:          # BRAVO: percentage -> ratio
            f[4] = str(float(f[4]) / 100)
        out.append(",".join(f) + "\n")
    kpi.write_text("".join(out), encoding="utf-8")


class OtherDataset(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        d = Path(cls.tmp.name)
        build_feed(d)
        shift_and_swap(d)
        cls.rep = run(d / "kpi_5min.csv", d / "cells.csv", d / "maintenance.csv", Config(), workers=2)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_feed_start_is_detected_from_the_data(self):
        self.assertEqual(self.rep["config"]["feed_start"], "2027-03-01T00:00:00+00:00")
        self.assertEqual(self.rep["stats"]["out_of_range"], 1)

    def test_ratio_vendor_is_detected_from_the_data(self):
        self.assertEqual(self.rep["config"]["prb_ratio_vendors"], ["BRAVO"])
        self.assertEqual(self.rep["answers"]["A4_mean_prb_pct"], 50.0)

    def test_answers_match_the_original_feed(self):
        a = self.rep["answers"]
        self.assertEqual(a["A1_clean_readings"], 100)
        self.assertEqual(self.rep["stats"]["traffic_bytes"], 9550)
        self.assertEqual(a["A3_unplanned_incidents"], 1)
        self.assertEqual([(i["site_id"], i["planned"]) for i in self.rep["incidents"]],
                         [("S1", True), ("S2", False)])

    def test_explicit_settings_still_win(self):
        d = Path(self.tmp.name)
        rep = run(d / "kpi_5min.csv", d / "cells.csv", d / "maintenance.csv",
                  Config(prb_ratio_vendors=("BRAVO", "CHARLIE")), workers=1)
        self.assertEqual(rep["config"]["prb_ratio_vendors"], ["BRAVO", "CHARLIE"])


if __name__ == "__main__":
    unittest.main()
