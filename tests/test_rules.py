"""Unit tests for R1-R7 on tiny hand-made inputs. Run: python -m unittest -v"""
import unittest
from datetime import datetime

from noc.config import UTC, Config
from noc.detect import down_runs, find_incidents, find_sleeping
from noc.reference import Cell, Window
from noc.worker import MISSING, CellProcessor

CFG = Config(feed_start=datetime(2026, 12, 7, tzinfo=UTC))
START = int(CFG.feed_start.timestamp())


def ts(idx: int) -> str:
    return datetime.fromtimestamp(START + idx * 300, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def row(seq, idx, cell, bytes_, prb="10", avail=300):
    return f"{seq},{ts(idx)},{cell},{bytes_},{prb},1,0,1,{avail}\n"


def processor(vendor="ALPHA", decom=None):
    return CellProcessor({"A-1": (vendor, decom)}, CFG.n_intervals, START, 300)


class WorkerRules(unittest.TestCase):
    def test_r1_highest_ingest_seq_wins(self):
        p = processor()
        p.add_line(row(1, 0, "A-1", 100))
        p.add_line(row(5, 0, "A-1", 999))
        p.add_line(row(3, 0, "A-1", 500))
        p.add_line(row(6, 1, "A-1", 1100))
        res = p.result()
        self.assertEqual(res["stats"]["clean"], 2)
        self.assertEqual(res["stats"]["duplicates_dropped"], 2)
        self.assertEqual(res["cells"]["A-1"]["traffic"][1], 1100 - 999)

    def test_r3_first_zero_delta_and_reset(self):
        p = processor()
        for seq, (i, b) in enumerate([(0, 1000), (1, 1500), (2, 200), (3, 450)]):
            p.add_line(row(seq, i, "A-1", b))
        t = p.result()["cells"]["A-1"]["traffic"]
        self.assertEqual(t[:4], [0, 500, 200, 250])

    def test_r3_out_of_order_arrival_uses_time_order(self):
        p = processor()
        p.add_line(row(1, 2, "A-1", 3000))
        p.add_line(row(2, 0, "A-1", 1000))
        p.add_line(row(3, 1, "A-1", 2000))
        t = p.result()["cells"]["A-1"]["traffic"]
        self.assertEqual(t[:3], [0, 1000, 1000])

    def test_r3_gap_uses_previous_reading(self):
        p = processor()
        p.add_line(row(1, 0, "A-1", 1000))
        p.add_line(row(2, 3, "A-1", 1600))
        t = p.result()["cells"]["A-1"]["traffic"]
        self.assertEqual((t[1], t[3]), (MISSING, 600))

    def test_r2_rows_behind_watermark_are_counted_not_used(self):
        p = processor()
        p.add_line(row(1, 0, "A-1", 1000))
        p.advance(10)
        p.add_line(row(2, 0, "A-1", 9999))
        res = p.result()
        self.assertEqual(res["stats"]["too_late"], 1)
        self.assertEqual(res["cells"]["A-1"]["traffic"][0], 0)

    def test_r7_raw_prb_per_vendor_and_empty_skipped(self):
        # Workers keep raw values per vendor; the pipeline scales ratio vendors later.
        p = processor(vendor="CHARLIE")
        p.add_line(row(1, 0, "A-1", 1, prb="0.25"))
        p.add_line(row(2, 1, "A-1", 2, prb=""))
        res = p.result()
        self.assertEqual(res["stats"]["prb_n"], 1)
        self.assertEqual(res["prb_vendor"], {"CHARLIE": [0.25, 1, 0.25]})

    def test_decommissioned_rows_dropped(self):
        p = processor(decom=5)
        p.add_line(row(1, 5, "A-1", 1))
        self.assertEqual(p.result()["stats"]["after_decommission"], 1)


def tl(avail=None, traffic=None):
    n = CFG.n_intervals
    return {"avail": avail or [300] * n, "traffic": traffic or [10] * n,
            "users": [1] * n, "prb": [1.0] * n}


def cell(cid, site):
    return Cell(cid, site, "CL-01", "ALPHA", 700, "active", None)


class IncidentRules(unittest.TestCase):
    def test_r4_missing_is_not_down_and_r5_needs_two(self):
        a = [300] * CFG.n_intervals
        a[10] = 0                      # single red square -> not an incident
        a[20], a[21] = 0, MISSING      # down then missing -> not two in a row
        a[30], a[31] = 0, 0            # two in a row -> incident
        self.assertEqual(down_runs(a, CFG), [(30, 32)])

    def test_r5_overlapping_cells_on_site_merge(self):
        a1 = [300] * CFG.n_intervals
        a2 = list(a1)
        a3 = list(a1)
        a1[10:14] = [0] * 4
        a2[12:16] = [0] * 4            # overlaps a1 -> same incident
        a3[40:42] = [0] * 2            # separate in time -> new incident
        cells = {c: cell(c, "S") for c in ("S-1", "S-2", "S-3")}
        inc = find_incidents({"S-1": tl(a1), "S-2": tl(a2), "S-3": tl(a3)}, cells, [], CFG)
        self.assertEqual([(i["start_idx"], i["end_idx"]) for i in inc], [(10, 16), (40, 42)])

    def test_r6_planned_only_when_fully_inside(self):
        a = [300] * CFG.n_intervals
        a[12:15] = [0] * 3             # 01:00 - 01:15 UTC
        win_in = Window("T1", "S", "x", datetime(2026, 12, 7, 1, 0, tzinfo=UTC),
                        datetime(2026, 12, 7, 1, 15, tzinfo=UTC))
        win_short = Window("T2", "S", "x", datetime(2026, 12, 7, 1, 0, tzinfo=UTC),
                           datetime(2026, 12, 7, 1, 10, tzinfo=UTC))
        cells = {"S-1": cell("S-1", "S")}
        self.assertTrue(find_incidents({"S-1": tl(a)}, cells, [win_in], CFG)[0]["planned"])
        self.assertFalse(find_incidents({"S-1": tl(a)}, cells, [win_short], CFG)[0]["planned"])


class SleepingRules(unittest.TestCase):
    def test_quiet_every_day_is_not_asleep(self):
        t = [100_000_000] * CFG.n_intervals
        for d in (0, 288):
            t[d + 10:d + 40] = [0] * 30    # same quiet slot on both days
        cells = {"S-1": cell("S-1", "S")}
        self.assertEqual(find_sleeping({"S-1": tl(traffic=t)}, cells, CFG), [])

    def test_available_but_silent_on_day2_is_asleep(self):
        t = [100_000_000] * CFG.n_intervals
        t[300:330] = [0] * 30
        cells = {"S-1": cell("S-1", "S")}
        found = find_sleeping({"S-1": tl(traffic=t)}, cells, CFG)
        self.assertEqual([s["cell_id"] for s in found], ["S-1"])

    def test_down_cell_is_not_asleep(self):
        t = [100_000_000] * CFG.n_intervals
        a = [300] * CFG.n_intervals
        t[300:330] = [0] * 30
        a[300:330] = [0] * 30
        cells = {"S-1": cell("S-1", "S")}
        self.assertEqual(find_sleeping({"S-1": tl(a, t)}, cells, CFG), [])


if __name__ == "__main__":
    unittest.main()
