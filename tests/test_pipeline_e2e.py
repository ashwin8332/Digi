"""End-to-end: a hand-built feed through the real multi-process pipeline.

Expected numbers below are worked out by hand from the feed, not copied from
the pipeline's output.
"""
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

from noc.config import UTC, Config
from noc.pipeline import run

START = datetime(2026, 12, 7, tzinfo=UTC)
HEADER = "ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec\n"


def ts(slot: int) -> str:
    return (START + timedelta(minutes=5 * slot)).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_feed(folder: Path) -> None:
    (folder / "cells.csv").write_text(
        "cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at\n"
        "S1-1,S1,CL-01,ALPHA,700,active,\n"
        "S1-2,S1,CL-01,ALPHA,1800,active,\n"
        "S2-1,S2,CL-02,CHARLIE,700,active,\n"
        "S3-1,S3,CL-03,BRAVO,700,decommissioned,2026-12-07T00:50:00Z\n", encoding="utf-8")
    # 05:50-06:20 IST = 00:20-00:50 UTC = slots 4..10
    (folder / "maintenance.csv").write_text(
        "ticket,site_id,activity,start_ist,end_ist\n"
        "CHG-1,S1,Antenna swap,2026-12-07 05:50,2026-12-07 06:20\n", encoding="utf-8")

    def reading(cell: str, slot: int) -> tuple[int, str, str]:
        b = 1000 + 100 * slot
        if cell == "S1-1" and slot >= 15:          # counter restart at slot 15
            b = 50 + 100 * (slot - 15)
        prb = "0.5" if cell == "S2-1" else "50"     # CHARLIE sends a ratio
        if cell == "S1-2" and slot == 7:
            prb = ""                                # empty PRB, left out of the mean
        down = ((cell == "S1-1" and slot in (5, 6, 7)) or (cell == "S1-2" and slot in (6, 7, 8))
                or (cell == "S2-1" and slot in (20, 21, 25)))
        return b, prb, "0" if down else "300"

    lines, seq = [], 0

    def emit(cell: str, slot: int, bytes_override: int | None = None) -> None:
        nonlocal seq
        seq += 1
        b, prb, avail = reading(cell, slot)
        if bytes_override is not None:
            b = bytes_override
        lines.append(f"{seq},{ts(slot)},{cell},{b},{prb},3,0,5,{avail}\n")

    for slot in range(30):
        for cell in ("S1-1", "S1-2", "S2-1", "S3-1"):
            if cell == "S3-1" and slot > 10:
                continue                            # decommissioned cell went silent
            if cell == "S1-2" and slot == 2:
                continue                            # this one arrives late, below
            if cell == "S2-1" and slot == 3:
                emit(cell, slot, bytes_override=999_999)   # first copy is wrong...
            emit(cell, slot)                                 # ...higher ingest_seq wins
        if slot == 20:
            emit("S1-2", 2)                         # 90 minutes late, inside R2
    seq += 1
    lines.append(f"{seq},2026-12-09T00:00:00Z,S1-1,1,50,0,0,0,300\n")  # outside the feed
    (folder / "kpi_5min.csv").write_text(HEADER + "".join(lines), encoding="utf-8")


class PipelineEndToEnd(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.dir = Path(cls.tmp.name)
        build_feed(cls.dir)
        args = (cls.dir / "kpi_5min.csv", cls.dir / "cells.csv", cls.dir / "maintenance.csv", Config())
        cls.one = run(*args, workers=1, batch_size=7)
        cls.three = run(*args, workers=3, batch_size=7)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_every_row_is_accounted_for(self):
        s = self.one["stats"]
        self.assertEqual(s["rows"], 103)
        self.assertEqual(s["duplicates_dropped"], 1)
        self.assertEqual(s["after_decommission"], 1)   # S3-1 slot 10
        self.assertEqual(s["out_of_range"], 1)
        self.assertEqual(s["too_late"], 0)

    def test_a1_clean_readings(self):
        # 30 + 30 + 30 + 10 (S3-1 slots 0..9)
        self.assertEqual(self.one["answers"]["A1_clean_readings"], 100)

    def test_a2_traffic_bytes(self):
        # S1-1: 14*100 + reset 50 + 14*100; S1-2, S2-1: 29*100; S3-1: 9*100
        self.assertEqual(self.one["stats"]["traffic_bytes"], 2850 + 2900 + 2900 + 900)

    def test_a3_planned_and_unplanned(self):
        incs = self.one["incidents"]
        self.assertEqual([(i["site_id"], i["start_idx"], i["end_idx"], i["planned"]) for i in incs],
                         [("S1", 5, 9, True), ("S2", 20, 22, False)])
        self.assertEqual(self.one["answers"]["A3_unplanned_incidents"], 1)

    def test_a4_prb_scaled_and_empty_skipped(self):
        self.assertEqual(self.one["stats"]["prb_n"], 99)
        self.assertEqual(self.one["answers"]["A4_mean_prb_pct"], 50.0)

    def test_worker_count_does_not_change_results(self):
        for key in ("answers", "stats", "incidents", "sleeping", "timeline"):
            self.assertEqual(self.one[key], self.three[key], key)


if __name__ == "__main__":
    unittest.main()
