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
import os
import queue
import sys
import time
import zlib
from collections import Counter
from collections.abc import Callable
from dataclasses import replace
from datetime import datetime
from pathlib import Path

from .config import UTC, Config
from .detect import build_report
from .live import LiveTracker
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


def detect_feed_start(kpi: Path, interval_sec: int, sample: int = 5000) -> datetime:
    """Find where a feed begins from its first rows, so any 48 h dataset works.

    Rows arrive out of order and a few may be bad or future-dated, so the
    earliest timestamp is not trusted on its own. The first slot that is
    reported by at least half as many rows as the busiest early slot is taken
    as the start, floored to the 5-minute grid.
    """
    counts: Counter[int] = Counter()
    with open(kpi, encoding="utf-8-sig", newline="") as fh:
        fh.readline()
        for n, line in enumerate(fh):
            if n >= sample:
                break
            parts = line.split(",", 3)
            if len(parts) < 4:
                continue
            try:
                counts[int(parse_utc(parts[1]).timestamp()) // interval_sec] += 1
            except ValueError:
                continue
    if not counts:
        raise SystemExit(f"No readable timestamps in {kpi}")
    need = -(-max(counts.values()) // 2)
    first = min(slot for slot, c in counts.items() if c >= need)
    return datetime.fromtimestamp(first * interval_sec, UTC)


def ratio_vendors(prb_vendor: dict[str, list[float]]) -> tuple[str, ...]:
    """Vendors whose PRB never goes above 1.0 are sending a 0-1 ratio, not a percent."""
    return tuple(sorted(v for v, (_, n, mx) in prb_vendor.items() if n and mx <= 1.0))


def cell_meta(cells: dict, cfg: Config, start_epoch: int) -> dict[str, tuple[str, int | None]]:
    """What a worker needs to know about a cell: vendor and decommission slot."""
    meta: dict[str, tuple[str, int | None]] = {}
    for c in cells.values():
        dec = None
        if cfg.drop_after_decommission and c.decommissioned_at is not None:
            # first slot that starts at or after the decommission time
            secs = int(c.decommissioned_at.timestamp()) - start_epoch
            dec = -(-secs // cfg.interval_sec)
        meta[c.cell_id] = (c.vendor, dec)
    return meta


def finish(merged_cells: dict, stats: dict, prb_vendor: dict, cells: dict, windows: list,
           cfg: Config) -> dict:
    """R7 units, then detection. Does not modify merged_cells (it may be saved as state)."""
    # Now that every PRB value has been seen, decide which vendors send a ratio.
    if cfg.prb_ratio_vendors is None:
        cfg = replace(cfg, prb_ratio_vendors=ratio_vendors(prb_vendor))
    ratio = set(cfg.prb_ratio_vendors)
    stats["prb_sum"] = sum(sm * (100.0 if v in ratio else 1.0) for v, (sm, _, _) in prb_vendor.items())
    scaled = {}
    for cid, tl in merged_cells.items():
        c = cells.get(cid)
        if c is not None and c.vendor in ratio:
            tl = {**tl, "prb": [p * 100.0 if p >= 0 else p for p in tl["prb"]]}
        scaled[cid] = tl
    report = build_report(scaled, stats, cells, windows, cfg)
    report["prb_units"] = {v: {"max_raw": round(mx, 4), "values": int(n),
                               "unit": "ratio 0-1 (x100)" if v in ratio else "percent"}
                           for v, (_, n, mx) in sorted(prb_vendor.items())}
    return report


def run(kpi: Path, cells_path: Path, maint_path: Path, cfg: Config,
        workers: int = 4, batch_size: int = 2000, queue_depth: int = 32,
        progress: Callable[[dict], None] | None = None, pace: int | None = None,
        keep_state: bool = False) -> dict:
    """Stream the feed and build the report.

    progress: optional callback, called about four times a second with a live
              snapshot (used by the /live page). None keeps the fast path.
    pace:     optional cap in rows per second, to watch a run at human speed.
    keep_state: also return report["state"]: every cell's clean readings (raw),
              so late rows can be applied later without re-reading the feed.
    """
    if cfg.feed_start is None:
        cfg = replace(cfg, feed_start=detect_feed_start(kpi, cfg.interval_sec))
    cells = load_cells(cells_path)
    windows = load_windows(maint_path, cfg)
    start_epoch = int(cfg.feed_start.timestamp())
    step = cfg.interval_sec
    live = progress is not None

    meta = cell_meta(cells, cfg, start_epoch)

    ctx = mp.get_context("spawn")
    in_qs = [ctx.Queue(maxsize=queue_depth) for _ in range(workers)]
    out_q = ctx.Queue()
    procs = [ctx.Process(target=worker_main,
                         args=(in_qs[i], out_q, meta, cfg.n_intervals, start_epoch, step,
                               i, cfg.down_max_avail_sec if live else None),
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
    results: dict[int, dict] = {}
    tracker = LiveTracker(workers, cfg, kpi, start_epoch) if live else None
    next_tick = 0.0

    def drain(block: bool) -> None:
        """Pick up worker messages; in live mode also report progress."""
        while True:
            try:
                msg = _get(out_q, procs) if block else out_q.get_nowait()
            except queue.Empty:
                return
            kind, wid, body = msg
            if kind == "result":
                results[wid] = body
                if block:
                    return
            elif tracker is not None:
                tracker.worker_update(wid, body)

    try:
        with open(kpi, encoding="utf-8-sig", newline="") as fh:
            header = fh.readline().strip().split(",")
            if header != EXPECTED_HEADER:
                raise SystemExit(f"Unexpected header in {kpi}: {header}")
            for line in fh:
                if not line.strip():
                    continue
                rows += 1
                if live:
                    tracker.bytes_read += len(line)
                    if pace and rows % 50 == 0:
                        ahead = rows / pace - (time.perf_counter() - t0)
                        if ahead > 0:
                            time.sleep(ahead)
                    if rows % 500 == 0 and time.perf_counter() >= next_tick:
                        drain(False)
                        progress(tracker.snapshot(rows, max_idx, time.perf_counter() - t0))
                        next_tick = time.perf_counter() + 0.25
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
                    if live:
                        tracker.sent[w] += len(b)

        for w in range(workers):
            if batches[w]:
                _put(in_qs[w], (max_idx - lag - 1, batches[w]), procs)
                if live:
                    tracker.sent[w] += len(batches[w])
            _put(in_qs[w], None, procs)
        while len(results) < workers:
            drain(True)
        drain(False)
        for p in procs:
            p.join()
    finally:
        for p in procs:
            if p.is_alive():
                p.terminate()
    elapsed = time.perf_counter() - t0

    merged_cells: dict[str, dict] = {}
    stats: dict[str, float] = {}
    prb_vendor: dict[str, list[float]] = {}
    for part in results.values():
        merged_cells.update(part["cells"])
        for k, v in part["stats"].items():
            stats[k] = stats.get(k, 0) + v
        for v, (sm, n, mx) in part["prb_vendor"].items():
            acc = prb_vendor.setdefault(v, [0.0, 0, mx])
            acc[0] += sm
            acc[1] += n
            acc[2] = max(acc[2], mx)
    stats["rows"] = rows
    stats["malformed"] = stats.get("malformed", 0) + reader_malformed

    report = finish(merged_cells, dict(stats), prb_vendor, cells, windows, cfg)
    report["metrics"] = {
        "workers": workers,
        "rows": rows,
        "seconds": round(elapsed, 3),
        "rows_per_sec": round(rows / elapsed) if elapsed else None,
        "batch_size": batch_size,
    }
    if keep_state:
        report["state"] = {"feed_start": cfg.feed_start.isoformat(), "stats": stats,
                           "cells": merged_cells}
    if live:
        final = tracker.snapshot(rows, max_idx, elapsed)
        final["phase"] = "detecting"
        progress(final)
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
    if a.feed_start is not None:
        overrides["feed_start"] = parse_utc(a.feed_start)
    return replace(cfg, **overrides) if overrides else cfg


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="Stream kpi_5min.csv and detect incidents.")
    ap.add_argument("--data", type=Path, default=Path(os.environ.get("NOC_DATA", DEFAULT_DATA)),
                    help="folder holding kpi_5min.csv, cells.csv, maintenance.csv")
    ap.add_argument("--kpi", type=Path)
    ap.add_argument("--cells", type=Path)
    ap.add_argument("--maintenance", type=Path)
    ap.add_argument("--workers", type=int, default=int(os.environ.get("NOC_WORKERS", "4")))
    ap.add_argument("--batch-size", type=int, default=2000)
    ap.add_argument("--out", type=Path, default=Path(os.environ.get("NOC_OUT", "out")))
    ap.add_argument("--tag", default="baseline",
                    help="name of this run; results go to out/<tag>/ (e.g. 'change')")
    # Rule knobs, for the change request
    ap.add_argument("--down-max-avail", type=int, help="R4: down when avail_sec <= N")
    ap.add_argument("--maintenance-tz-offset", type=int, help="minutes east of UTC")
    ap.add_argument("--prb-ratio-vendors",
                    help="comma list of vendors sending 0-1 PRB (default: detected from the data)")
    ap.add_argument("--feed-start", help="UTC start of the 48 h feed, e.g. 2026-12-07T00:00:00Z "
                                         "(default: detected from the data)")
    ap.add_argument("--min-down-run", type=int, help="R5: min consecutive down slots")
    # Late delivery (change request): merge into a saved run instead of re-reading the feed
    ap.add_argument("--late", type=Path, help="late rows to apply to the saved state of --from-run")
    ap.add_argument("--from-run", default="baseline", help="run whose saved state --late is applied to")
    a = ap.parse_args(argv)

    kpi = a.kpi or a.data / "kpi_5min.csv"
    cells = a.cells or a.data / "cells.csv"
    maint = a.maintenance or a.data / "maintenance.csv"
    for p in (kpi, cells, maint):
        if not p.exists():
            sys.exit(f"Missing input file: {p}")

    cfg = config_from_args(a)
    if a.late is not None:
        from .late import STATE_FILE, apply_late_and_report, load_state
        src = a.out / a.from_run / STATE_FILE
        if not src.exists():
            sys.exit(f"Missing {src}. Run first: python -m noc.pipeline --tag {a.from_run}")
        if not a.late.exists():
            sys.exit(f"Missing late file: {a.late}")
        t0 = time.perf_counter()
        report = apply_late_and_report(load_state(src), a.late, cells, maint, cfg, keep_state=True)
        secs = time.perf_counter() - t0
        late = report["stats"]["late"]
        report["metrics"] = {"mode": f"late rows merged into saved state of '{a.from_run}'",
                             "late_file": str(a.late), "rows": late["rows"], "seconds": round(secs, 3),
                             "workers": 0, "rows_per_sec": None, "batch_size": None}
    else:
        report = run(kpi, cells, maint, cfg, workers=a.workers, batch_size=a.batch_size,
                     keep_state=True)

    out = a.out / a.tag
    out.mkdir(parents=True, exist_ok=True)
    timeline = report.pop("timeline")
    state = report.pop("state")
    (out / "report.json").write_text(json.dumps(report, indent=1), encoding="utf-8")
    (out / "timeline.json").write_text(json.dumps(timeline, separators=(",", ":")), encoding="utf-8")
    from .late import STATE_FILE, save_state
    save_state(out / STATE_FILE, state)      # lets a late delivery skip re-reading the feed

    m, ans = report["metrics"], report["answers"]
    if a.late is not None:
        late = report["stats"]["late"]
        print(f"[{a.tag}] {late['rows']} late rows merged into '{a.from_run}' in {m['seconds']}s: "
              f"{late['filled']} filled a gap, {late['replaced']} replaced a reading (R1), "
              f"{late['lost_r1']} lost on R1, "
              f"{late['malformed'] + late['unknown_cell'] + late['out_of_range'] + late['after_decommission']} dropped")
    else:
        print(f"[{a.tag}] {m['rows']:,} rows in {m['seconds']}s with {m['workers']} worker(s) "
              f"= {m['rows_per_sec']:,} rows/s")
    for k, v in ans.items():
        print(f"  {k}: {v}")
    print(f"  -> {out}/report.json")


if __name__ == "__main__":
    main()
