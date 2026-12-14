"""Apply a late delivery to a finished run without re-reading the whole feed.

The first run saves every cell's clean readings (out/<run>/state.json.gz):
the winning ingest_seq and the raw values for each 5-minute slot. A late file
is then streamed line by line and merged into that state:

  - a late row for an empty slot fills it;
  - a late row for a filled slot replaces it only if its ingest_seq is higher (R1);
  - rows for unknown cells, after decommission, outside the feed or malformed are counted and dropped.

R2 does not apply to this delivery: the change request says these rows are
more than 2 hours late and must be used. Traffic (R3) is then recomputed for
every cell from the raw counters in time order, so a filled gap or a replaced
counter reading changes the volumes around it, exactly as a full re-read would.
Detection (R4-R6, sleeping cells) runs as usual with the current settings.

    python -m noc.pipeline --tag change --late data/kpi_late.csv --min-down-run 3
"""
from __future__ import annotations

import copy
import gzip
import json
from dataclasses import replace
from pathlib import Path

from .config import Config
from .reference import load_cells, load_windows, parse_utc
from .worker import MISSING, CellProcessor

STATE_FILE = "state.json.gz"
SERIES = ("avail", "traffic", "prb", "users", "drops", "attempts", "seq", "bytes")


def save_state(path: Path, state: dict) -> None:
    with gzip.open(path, "wt", encoding="utf-8", compresslevel=3) as fh:
        json.dump(state, fh, separators=(",", ":"))


def load_state(path: Path) -> dict:
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _empty(n: int) -> dict:
    tl = {k: [MISSING] * n for k in SERIES}
    tl["prb"] = [-1.0] * n
    return tl


def merge_late(state: dict, late_path: Path, cells: dict, cfg: Config) -> tuple[dict, dict]:
    """Merge late rows into a copy of the state. Returns (cells timelines, late counters)."""
    from .pipeline import EXPECTED_HEADER, cell_meta   # pipeline imports live, keep this lazy

    n, step = cfg.n_intervals, cfg.interval_sec
    start = int(parse_utc(state["feed_start"]).timestamp())
    meta = cell_meta(cells, cfg, start)
    tls = copy.deepcopy(state["cells"])
    late = {"rows": 0, "filled": 0, "replaced": 0, "lost_r1": 0, "after_decommission": 0,
            "unknown_cell": 0, "malformed": 0, "out_of_range": 0}

    with open(late_path, encoding="utf-8-sig", newline="") as fh:
        header = fh.readline().strip().split(",")
        if header != EXPECTED_HEADER:
            raise SystemExit(f"Unexpected header in {late_path}: {header}")
        for line in fh:                                    # streamed, one line at a time
            if not line.strip():
                continue
            late["rows"] += 1
            r = CellProcessor.parse(line)
            if r is None:
                late["malformed"] += 1
                continue
            m = meta.get(r.cell)
            if m is None:
                late["unknown_cell"] += 1
                continue
            try:
                idx = (int(parse_utc(r.ts).timestamp()) - start) // step
            except ValueError:
                late["malformed"] += 1
                continue
            if not 0 <= idx < n:
                late["out_of_range"] += 1
                continue
            if m[1] is not None and idx >= m[1]:
                late["after_decommission"] += 1
                continue
            tl = tls.get(r.cell)
            if tl is None:
                tl = tls[r.cell] = _empty(n)
            have = tl["seq"][idx]
            if have == MISSING:
                late["filled"] += 1
            elif r.seq > have:                             # R1: highest ingest_seq wins
                late["replaced"] += 1
            else:
                late["lost_r1"] += 1
                continue
            tl["seq"][idx] = r.seq
            tl["bytes"][idx] = r.bytes
            tl["prb"][idx] = r.prb if r.prb is not None else -1.0
            tl["avail"][idx] = r.avail
            tl["users"][idx] = r.users
            tl["drops"][idx] = r.drops
            tl["attempts"][idx] = r.attempts
    return tls, late


def recompute(tls: dict, cells: dict) -> tuple[dict, dict]:
    """Redo R3 traffic and the clean/PRB totals from the raw readings of every cell."""
    totals = {"clean": 0, "traffic_bytes": 0, "resets": 0, "prb_n": 0}
    prb_vendor: dict[str, list[float]] = {}
    for cid, tl in tls.items():
        vendor = cells[cid].vendor if cid in cells else "?"
        last = None
        traffic = tl["traffic"]
        for i, b in enumerate(tl["bytes"]):
            if tl["seq"][i] == MISSING:
                traffic[i] = MISSING
                continue
            totals["clean"] += 1
            if last is None:
                vol = 0                                    # R3: first reading counts as zero
            elif b >= last:
                vol = b - last
            else:
                vol = b                                    # R3: counter restarted
                totals["resets"] += 1
            last = b
            traffic[i] = vol
            totals["traffic_bytes"] += vol
            p = tl["prb"][i]
            if p >= 0:                                     # R7: empty values left out
                totals["prb_n"] += 1
                acc = prb_vendor.get(vendor)
                if acc is None:
                    acc = prb_vendor[vendor] = [0.0, 0, p]
                acc[0] += p
                acc[1] += 1
                if p > acc[2]:
                    acc[2] = p
    return totals, prb_vendor


def apply_late_and_report(state: dict, late_path: Path, cells_path: Path, maint_path: Path,
                          cfg: Config, keep_state: bool = False) -> dict:
    from .pipeline import finish

    cfg = replace(cfg, feed_start=parse_utc(state["feed_start"]))
    cells = load_cells(cells_path)
    windows = load_windows(maint_path, cfg)
    tls, late = merge_late(state, late_path, cells, cfg)
    totals, prb_vendor = recompute(tls, cells)

    stats = dict(state["stats"])
    stats.update(totals)
    stats["rows"] += late["rows"]
    stats["duplicates_dropped"] += late["replaced"] + late["lost_r1"]
    for k in ("after_decommission", "unknown_cell", "malformed", "out_of_range"):
        stats[k] += late[k]
    report = finish(tls, dict(stats), prb_vendor, cells, windows, cfg)
    report["stats"]["late"] = late
    if keep_state:
        report["state"] = {"feed_start": state["feed_start"], "stats": stats, "cells": tls}
    return report
