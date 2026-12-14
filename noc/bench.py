"""Measure throughput with 1 and 4 workers: `python -m noc.bench`.

Each configuration runs several times and the median is reported, because a
single run on a laptop is noisy. Timing covers reading the file, routing,
worker processing and collecting results (process start-up is excluded; it is
a fixed ~0.3 s cost, not a per-row cost).
"""
from __future__ import annotations

import argparse
import json
import statistics
from pathlib import Path

from .config import Config
from .pipeline import run


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", type=Path, default=Path("data"))
    ap.add_argument("--workers", default="1,4")
    ap.add_argument("--repeat", type=int, default=5)
    ap.add_argument("--out", type=Path, default=Path("out/bench.json"))
    a = ap.parse_args()

    results = {}
    for w in (int(x) for x in a.workers.split(",")):
        rates = []
        for _ in range(a.repeat):
            rep = run(a.data / "kpi_5min.csv", a.data / "cells.csv",
                      a.data / "maintenance.csv", Config(), workers=w)
            rates.append(rep["metrics"]["rows_per_sec"])
        results[w] = {"median_rows_per_sec": int(statistics.median(rates)), "runs": rates}
        print(f"{w} worker(s): median {results[w]['median_rows_per_sec']:,} rows/s  (runs: {rates})")
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(results, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
