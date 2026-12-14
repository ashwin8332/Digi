"""Bad input must not corrupt or hang the run."""
import tempfile
import unittest
from pathlib import Path

from noc.config import Config
from noc.pipeline import run
from tests.test_pipeline_e2e import HEADER, build_feed


class BadRows(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        build_feed(self.dir)
        self.kpi = self.dir / "kpi_5min.csv"
        self.good = self.kpi.read_text(encoding="utf-8").splitlines(keepends=True)[1:]

    def tearDown(self):
        self.tmp.cleanup()

    def run_with(self, body: str, prefix: str = "") -> dict:
        self.kpi.write_text(prefix + HEADER + body, encoding="utf-8")
        return run(self.kpi, self.dir / "cells.csv", self.dir / "maintenance.csv",
                   Config(), workers=2, batch_size=5)

    def test_future_dated_row_does_not_push_the_watermark(self):
        bad = "0,2027-06-01T00:00:00Z,S1-1,1,50,0,0,0,300\n"
        rep = self.run_with(bad + "".join(self.good))
        self.assertEqual(rep["stats"]["too_late"], 0)
        self.assertEqual(rep["answers"]["A1_clean_readings"], 100)
        self.assertEqual(rep["stats"]["out_of_range"], 2)

    def test_malformed_lines_are_counted_and_skipped(self):
        bad = ("garbage\n"
               "1,2026-12-07T00:00:00Z,S1-1\n"
               "2,2026-12-07T00:00:00Z,S1-1,notanumber,50,0,0,0,300\n")
        rep = self.run_with(bad + "".join(self.good))
        self.assertEqual(rep["stats"]["malformed"], 3)
        self.assertEqual(rep["answers"]["A1_clean_readings"], 100)

    def test_utf8_bom_header_is_accepted(self):
        rep = self.run_with("".join(self.good), prefix="﻿")
        self.assertEqual(rep["answers"]["A1_clean_readings"], 100)


class DeadWorker(unittest.TestCase):
    def test_reader_fails_fast_instead_of_hanging(self):
        import multiprocessing as mp
        import sys
        from noc.pipeline import _get
        ctx = mp.get_context("spawn")
        p = ctx.Process(target=sys.exit, args=(3,))
        p.start()
        p.join()
        with self.assertRaisesRegex(RuntimeError, "exited with code 3"):
            _get(ctx.Queue(), [p])


if __name__ == "__main__":
    unittest.main()
