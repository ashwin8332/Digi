"""Streaming pipeline: one reader, N workers.

    reader (this process)                    workers (N processes)
    ---------------------                    ---------------------
    for line in file:          batches       per-cell buffers, R1 dedupe,
      route by cell  ───────────────────▶    finalise behind the watermark,
      track max ts                            R3 traffic, R4 avail, R7 PRB
      watermark = max - 2h                         │
                                                   ▼
                         merged timelines ──▶ detection ──▶ out/*.json

The file is read one line at a time and never held in memory. Queues are
bounded, so a slow worker pushes back on the reader instead of letting
batches pile up.
"""
from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import queue
import sys
import time
import zlib
from dataclasses import replace
from pathlib import Path

from .config import Config
from .detect import build_report
from .reference import load_cells, load_windows, parse_utc
from .worker import worker_main

DEFAULT_DATA = Path("data")
EXPECTED_HEADER = ["ingest_seq", "ts", "cell_id", "dl_bytes_total", "prb_util",
                   "rrc_conn", "drop_calls", "call_attempts", "avail_sec"]


def _check_workers(procs) -> None:
    dead = [p for p in procs if p.exitcode not in (None, 0)]
    if dead:
        raise RuntimeError(f"worker process exited with code {dead[0].exitcode}; aborting run")


def _put(q, item, procs) -> None:
    """Blocking put that gives up if a worker has died (its queue would never drain)."""
    while True:
        try:
            q.put(item, timeout=1)
            return
        except queue.Full:
            _check_workers(procs)


def _get(q, procs):
    """Blocking get that gives up if a worker died before sending its result."""
    while True:
        try:
            return q.get(timeout=1)
        except queue.Empty:
            _check_workers(procs)


def run(kpi: Path, cells_path: Path, maint_path: Path, cfg: Config,
        workers: int = 4, batch_size: int = 2000, queue_depth: int = 32) -> dict:
    cells = load_cells(cells_path)
    windows = load_windows(maint_path, cfg)
    start_epoch = int(cfg.feed_start.timestamp())
    step = cfg.interval_sec

    # What each worker needs to know about a cell: PRB scale and decommission slot.
    meta: dict[str, tuple[float, int | None]] = {}
    for c in cells.values():
        scale = 100.0 if c.vendor in cfg.prb_ratio_vendors else 1.0
        dec = None
        if cfg.drop_after_decommission and c.decommissioned_at is not None:
            # first slot that starts at or after the decommission time
            secs = int(c.decommissioned_at.timestamp()) - start_epoch
            dec = -(-secs // step)
        meta[c.cell_id] = (scale, dec)

    ctx = mp.get_context("spawn")
    in_qs = [ctx.Queue(maxsize=queue_depth) for _ in range(workers)]
    out_q = ctx.Queue()
    procs = [ctx.Process(target=worker_main,
                         args=(in_qs[i], out_q, meta, cfg.n_intervals, start_epoch, step),
                         daemon=True)
             for i in range(workers)]
    for p in procs:
        p.start()

    t0 = time.perf_counter()
    route: dict[str, int] = {}
    ts_idx: dict[str, int] = {}
    batches: list[list[str]] = [[] for _ in range(workers)]
    max_idx = -1
    lag = cfg.lateness_intervals
    rows = 0
    reader_malformed = 0  # lines the reader cannot even route

    try:
        with open(kpi, encoding="utf-8-sig", newline="") as fh:
            header = fh.readline().strip().split(",")
            if header != EXPECTED_HEADER:
                raise SystemExit(f"Unexpected header in {kpi}: {header}")
            for line in fh:
                if not line.strip():
                    continue
                rows += 1
                if line.count(",") != len(EXPECTED_HEADER) - 1:
                    reader_malformed += 1
                    continue
                _, ts, cell, _ = line.split(",", 3)
                i = ts_idx.get(ts)
                if i is None:
                    try:
                        i = (int(parse_utc(ts).timestamp()) - start_epoch) // step
                    except ValueError:
                        reader_malformed += 1
                        continue
                    ts_idx[ts] = i
                # Only timestamps inside the feed move the watermark: one bad
                # future-dated row must not make every later row "too late".
                if max_idx < i < cfg.n_intervals:
                    max_idx = i
                w = route.get(cell)
                if w is None:
                    w = route[cell] = zlib.crc32(cell.encode()) % workers
                b = batches[w]
                b.append(line)
                if len(b) >= batch_size:
                    # Anything older than (newest - 2h) can no longer receive rows (R2).
                    _put(in_qs[w], (max_idx - lag - 1, b), procs)
                    batches[w] = []

        for w in range(workers):
            if batches[w]:
                _put(in_qs[w], (max_idx - lag - 1, batches[w]), procs)
            _put(in_qs[w], None, procs)
        parts = [_get(out_q, procs) for _ in range(workers)]
        for p in procs:
            p.join()
    finally:
        for p in procs:
            if p.is_alive():
                p.terminate()
    elapsed = time.perf_counter() - t0

    merged_cells: dict[str, dict] = {}
    stats: dict[str, float] = {}
    for part in parts:
        merged_cells.update(part["cells"])
        for k, v in part["stats"].items():
            stats[k] = stats.get(k, 0) + v
    stats["rows"] = rows
    stats["malformed"] = stats.get("malformed", 0) + reader_malformed

    report = build_report(merged_cells, stats, cells, windows, cfg)
    report["metrics"] = {
        "workers": workers,
        "rows": rows,
        "seconds": round(elapsed, 3),
        "rows_per_sec": round(rows / elapsed) if elapsed else None,
        "batch_size": batch_size,
    }
    return report


def config_from_args(a: argparse.Namespace) -> Config:
    cfg = Config()
    overrides = {}
    if a.down_max_avail is not None:
        overrides["down_max_avail_sec"] = a.down_max_avail
    if a.maintenance_tz_offset is not None:
        overrides["maintenance_tz_offset_min"] = a.maintenance_tz_offset
    if a.prb_ratio_vendors is not None:
        overrides["prb_ratio_vendors"] = tuple(v for v in a.prb_ratio_vendors.split(",") if v)
    if a.min_down_run is not None:
        overrides["min_down_run"] = a.min_down_run
    return replace(cfg, **overrides) if overrides else cfg


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="Stream kpi_5min.csv and detect incidents.")
    ap.add_argument("--data", type=Path, default=DEFAULT_DATA,
                    help="folder holding kpi_5min.csv, cells.csv, maintenance.csv")
    ap.add_argument("--kpi", type=Path)
    ap.add_argument("--cells", type=Path)
    ap.add_argument("--maintenance", type=Path)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--batch-size", type=int, default=2000)
    ap.add_argument("--out", type=Path, default=Path("out"))
    ap.add_argument("--tag", default="baseline",
                    help="name of this run; results go to out/<tag>/ (e.g. 'change')")
    # Rule knobs, for the change request
    ap.add_argument("--down-max-avail", type=int, help="R4: down when avail_sec <= N")
    ap.add_argument("--maintenance-tz-offset", type=int, help="minutes east of UTC")
    ap.add_argument("--prb-ratio-vendors", help="comma list of vendors sending 0-1 PRB")
    ap.add_argument("--min-down-run", type=int, help="R5: min consecutive down slots")
    a = ap.parse_args(argv)

    kpi = a.kpi or a.data / "kpi_5min.csv"
    cells = a.cells or a.data / "cells.csv"
    maint = a.maintenance or a.data / "maintenance.csv"
    for p in (kpi, cells, maint):
        if not p.exists():
            sys.exit(f"Missing input file: {p}")

    cfg = config_from_args(a)
    report = run(kpi, cells, maint, cfg, workers=a.workers, batch_size=a.batch_size)

    out = a.out / a.tag
    out.mkdir(parents=True, exist_ok=True)
    timeline = report.pop("timeline")
    (out / "report.json").write_text(json.dumps(report, indent=1), encoding="utf-8")
    (out / "timeline.json").write_text(json.dumps(timeline, separators=(",", ":")), encoding="utf-8")

    m, ans = report["metrics"], report["answers"]
    print(f"[{a.tag}] {m['rows']:,} rows in {m['seconds']}s with {m['workers']} worker(s) "
          f"= {m['rows_per_sec']:,} rows/s")
    for k, v in ans.items():
        print(f"  {k}: {v}")
    print(f"  -> {out}/report.json")


if __name__ == "__main__":
    main()
