"""Independent, deliberately naive re-implementation of R1-R7 used to cross-check
the streaming pipeline. It loads everything into memory, which the real pipeline
must not do; that's fine for a test oracle."""
import argparse, csv, itertools
from collections import defaultdict
from datetime import datetime, timedelta, timezone

def main(data, late=None, min_run=2):
    vendor = {r["cell_id"]: r for r in csv.DictReader(open(f"{data}/cells.csv"))}
    best = {}
    feeds = [csv.DictReader(open(f"{data}/kpi_5min.csv", newline=""))]
    if late:  # change request: late rows join the feed, R1 still applies
        feeds.append(csv.DictReader(open(late, newline="")))
    for r in itertools.chain(*feeds):
        k = (r["cell_id"], r["ts"])
        if k not in best or int(r["ingest_seq"]) > int(best[k]["ingest_seq"]):
            best[k] = r
    per = defaultdict(list)
    for (c, ts), r in best.items():
        per[c].append((ts, r))
    total = 0; prb = []; downs = defaultdict(list)
    for c, rows in per.items():
        rows.sort()
        prev = None
        for ts, r in rows:
            b = int(r["dl_bytes_total"])
            total += 0 if prev is None else (b - prev if b >= prev else b)
            prev = b
            if r["prb_util"] != "":
                p = float(r["prb_util"]) * (100 if vendor[c]["vendor"] == "CHARLIE" else 1)
                prb.append(p)
            if r["avail_sec"] == "0":
                downs[c].append(datetime.fromisoformat(ts.replace("Z", "+00:00")))
    # incidents
    step = timedelta(minutes=5)
    site_runs = defaultdict(list)
    for c, ts in downs.items():
        ts.sort(); run = [ts[0]]
        for t in ts[1:] + [None]:
            if t is not None and t - run[-1] == step:
                run.append(t); continue
            if len(run) >= min_run:
                site_runs[vendor[c]["site_id"]].append((run[0], run[-1] + step))
            if t is not None: run = [t]
    ist = timezone(timedelta(hours=5, minutes=30))
    wins = defaultdict(list)
    for r in csv.DictReader(open(f"{data}/maintenance.csv")):
        f = lambda s: datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=ist)
        wins[r["site_id"]].append((f(r["start_ist"]), f(r["end_ist"])))
    unplanned = 0; total_inc = 0
    for site, runs in site_runs.items():
        runs.sort(); groups = []
        for s, e in runs:
            if groups and s < groups[-1][1]:
                groups[-1][1] = max(groups[-1][1], e)
            else:
                groups.append([s, e])
        for s, e in groups:
            total_inc += 1
            if not any(ws <= s and e <= we for ws, we in wins[site]):
                unplanned += 1
    print("A1", len(best))
    print("A2", round(total / 1e9, 2))
    print("A3", unplanned, "of", total_inc)
    print("A4", round(sum(prb) / len(prb), 2))

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("data", nargs="?", default="data")
    ap.add_argument("--late", help="late rows to add (change request)")
    ap.add_argument("--min-run", type=int, default=2, help="R5: down intervals in a row")
    a = ap.parse_args()
    main(a.data, a.late, a.min_run)
