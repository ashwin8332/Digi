"""Audit the pipeline output against the brief: `python -m noc.audit [--run baseline]`.

Checks invariants that must always hold, then reports *sensitivities*: places
where a different but defensible reading of a rule would change an answer, so
the README can say which reading was taken and what it would cost.
Exit code is 1 if any invariant fails.
"""
from __future__ import annotations

import argparse
import json
import sys
from itertools import pairwise
from pathlib import Path

from .config import Config
from .detect import ST_DOWN, ST_MISSING
from .reference import load_cells, load_windows, parse_utc


def audit(report: dict, timeline: dict, data: Path) -> tuple[list[str], list[str]]:
    cfg = Config()
    cells = load_cells(data / "cells.csv")
    windows = load_windows(data / "maintenance.csv", cfg)
    s, a = report["stats"], report["answers"]
    fails: list[str] = []
    notes: list[str] = []

    def check(ok: bool, msg: str) -> None:
        (notes if ok else fails).append(("OK   " if ok else "FAIL ") + msg)

    # --- R1/R2 bookkeeping: every row is accounted for exactly once
    dropped = (s["duplicates_dropped"] + s["too_late"] + s["out_of_range"]
               + s["after_decommission"] + s["unknown_cell"] + s.get("malformed", 0))
    check(s["rows"] - dropped == s["clean"] == a["A1_clean_readings"],
          f"rows {s['rows']} - dropped {dropped} = clean {s['clean']} = A1")
    check(s["too_late"] == 0, f"no row broke R2 (too_late={s['too_late']})")
    check(len(timeline["cells"]) == len(cells), f"{len(cells)} cells in the map")

    # --- R5/R6 invariants
    by_site: dict[str, list] = {}
    for w in windows:
        by_site.setdefault(w.site_id, []).append(w)
    for inc in report["incidents"]:
        t0, t1 = parse_utc(inc["start"]), parse_utc(inc["end"])
        inside = any(w.start <= t0 and t1 <= w.end for w in by_site.get(inc["site_id"], []))
        check(inc["planned"] == inside and inc["end_idx"] - inc["start_idx"] >= 2,
              f"{inc['id']} {inc['site_id']} planned={inc['planned']} matches R6")
    check(a["A3_unplanned_incidents"] == sum(not i["planned"] for i in report["incidents"]),
          "A3 equals unplanned incidents listed")

    # --- Sleeping suspects must be active, available and not inside a window
    for sl in report["sleeping"]:
        c = cells[sl["cell_id"]]
        t0, t1 = parse_utc(sl["start"]), parse_utc(sl["end"])
        in_window = any(w.start < t1 and t0 < w.end for w in by_site.get(c.site_id, []))
        check(c.status == "active" and not in_window and sl["evidence"]["avg_avail_sec"] > 0,
              f"sleeping {sl['cell_id']}: active, available, outside maintenance")

    # --- Sensitivities (not failures): readings the brief leaves open
    ids = [c["id"] for c in timeline["cells"]]
    gap_split = []
    for k, cid in enumerate(ids):
        st = timeline["status"][k]
        for i in range(1, len(st) - 1):
            if st[i] == ST_MISSING and st[i - 1] == ST_DOWN and st[i + 1] == ST_DOWN:
                gap_split.append(f"{cid}@{i}")
    notes.append(f"NOTE down-missing-down patterns (would join runs if missing counted as down): "
                 f"{len(gap_split)} {gap_split[:6]}")

    touching = []
    incs = sorted(report["incidents"], key=lambda x: (x["site_id"], x["start_idx"]))
    for p, q in pairwise(incs):
        if p["site_id"] == q["site_id"] and p["end_idx"] == q["start_idx"]:
            touching.append(f"{p['id']}+{q['id']}")
    notes.append(f"NOTE same-site incidents that touch end-to-start (not merged): {len(touching)} {touching}")

    overruns = [f"{i['id']} {i['site_id']} vs {','.join(i['overlapping_tickets'])}"
                for i in report["incidents"] if not i["planned"] and i["overlapping_tickets"]]
    notes.append(f"NOTE unplanned incidents that overlap a window but are not fully inside: "
                 f"{len(overruns)} {overruns}")

    singles = sum(1 for k in range(len(ids)) for i, v in enumerate(timeline["status"][k])
                  if v == ST_DOWN
                  and (i == 0 or timeline["status"][k][i - 1] != ST_DOWN)
                  and (i == len(timeline["status"][k]) - 1 or timeline["status"][k][i + 1] != ST_DOWN))
    notes.append(f"NOTE single down intervals ignored by R5: {singles}")
    return fails, notes


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", default="baseline")
    ap.add_argument("--out", type=Path, default=Path("out"))
    ap.add_argument("--data", type=Path, default=Path("data"))
    a = ap.parse_args()
    d = a.out / a.run
    report = json.loads((d / "report.json").read_text(encoding="utf-8"))
    timeline = json.loads((d / "timeline.json").read_text(encoding="utf-8"))
    fails, notes = audit(report, timeline, a.data)
    for line in notes + fails:
        print(line)
    print(f"\n{len(fails)} invariant failure(s)")
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
