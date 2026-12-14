"""Independent, deliberately naive re-implementation of R1-R7 used to cross-check
the streaming pipeline. It loads everything into memory, which the real pipeline
must not do; that's fine for a test oracle.

    python tests/oracle.py data                                         # A1-A4
    python tests/oracle.py data --late data/kpi_late.csv --min-run 3    # after the change request
"""
import argparse
import csv
from collections import defaultdict
from datetime import datetime, timedelta, timezone

STEP = timedelta(minutes=5)
IST = timezone(timedelta(hours=5, minutes=30))


def read_csv(path):
    with open(path, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def utc(ts):
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def ist(s):
    return datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=IST)


def main(data, late=None, min_run=2):
    cells = {r["cell_id"]: r for r in read_csv(f"{data}/cells.csv")}
    rows = read_csv(f"{data}/kpi_5min.csv")
    if late:  # change request: late rows join the feed, R1 still applies
        rows += read_csv(late)

    best = {}  # R1: highest ingest_seq per (cell, ts)
    for r in rows:
        k = (r["cell_id"], r["ts"])
        if k not in best or int(r["ingest_seq"]) > int(best[k]["ingest_seq"]):
            best[k] = r

    per_cell = defaultdict(list)
    for (c, ts), r in best.items():
        per_cell[c].append((ts, r))

    total = 0
    prb = []
    downs = defaultdict(list)
    for c, readings in per_cell.items():
        readings.sort()
        prev = None
        for ts, r in readings:
            b = int(r["dl_bytes_total"])  # R3
            if prev is not None:
                total += b - prev if b >= prev else b
            prev = b
            if r["prb_util"] != "":  # R7
                scale = 100 if cells[c]["vendor"] == "CHARLIE" else 1
                prb.append(float(r["prb_util"]) * scale)
            if r["avail_sec"] == "0":  # R4
                downs[c].append(utc(ts))

    site_runs = defaultdict(list)  # R5: runs of >= min_run consecutive down slots
    for c, times in downs.items():
        times.sort()
        run = [times[0]]
        for t in times[1:] + [None]:
            if t is not None and t - run[-1] == STEP:
                run.append(t)
                continue
            if len(run) >= min_run:
                site_runs[cells[c]["site_id"]].append((run[0], run[-1] + STEP))
            if t is not None:
                run = [t]

    windows = defaultdict(list)
    for r in read_csv(f"{data}/maintenance.csv"):
        windows[r["site_id"]].append((ist(r["start_ist"]), ist(r["end_ist"])))

    unplanned = 0
    incidents = 0
    for site, runs in site_runs.items():
        runs.sort()
        groups = []
        for s, e in runs:  # overlapping runs at one site are one incident
            if groups and s < groups[-1][1]:
                groups[-1][1] = max(groups[-1][1], e)
            else:
                groups.append([s, e])
        for s, e in groups:
            incidents += 1
            if not any(ws <= s and e <= we for ws, we in windows[site]):  # R6
                unplanned += 1

    print("A1", len(best))
    print("A2", round(total / 1e9, 2))
    print("A3", unplanned, "of", incidents)
    print("A4", round(sum(prb) / len(prb), 2))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("data", nargs="?", default="data")
    ap.add_argument("--late", help="late rows to add (change request)")
    ap.add_argument("--min-run", type=int, default=2, help="R5: down intervals in a row")
    a = ap.parse_args()
    main(a.data, a.late, a.min_run)
