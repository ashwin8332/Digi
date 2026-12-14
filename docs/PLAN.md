# Plan

## Stack
Python 3.11+ standard library only (no installs needed, so it "runs from the README").
- `noc/` package: pipeline, detection, API server.
- `web/`: one static page console (HTML/CSS/vanilla JS), neo-brutalist style.

## Pipeline (streams, uses workers, measured)
1. **Reader** (main process) reads `kpi_5min.csv` line by line with `csv.reader`. It never holds the file.
2. Rows are **routed by cell_id** (`crc32(cell) % N`) to N worker processes in batches of ~2,000 over `multiprocessing` queues. Every cell always goes to the same worker, so per-cell state needs no locking.
3. The reader tracks the newest `ts` seen and sends a **watermark** (`max_ts - 2h`, from R2) with each batch.
4. Each **worker** keeps a small per-cell buffer keyed by interval:
   - R1: keeps the row with the highest `ingest_seq` per (cell, interval).
   - Once an interval is older than the watermark it is final: the worker computes R3 traffic (delta vs previous reading, reset → reading, first → 0), R7 PRB (CHARLIE ratio × 100, empty skipped), R4 down flags.
   - Results go into a compact per-cell timeline (576 slots) instead of raw rows.
5. At end of file everything is flushed. Workers return per-cell timelines plus their counters.
6. `--workers 1` and `--workers 4` are timed, and rows/sec is written to `out/metrics.json`.

## Detection
- **Incidents (R4–R6):** per-cell runs of ≥2 consecutive down intervals (a missing row breaks a run); runs on the same site that overlap in time merge into one site incident; planned if the whole incident sits inside a maintenance window for that site (IST → UTC −5:30).
- **Sleeping cells:** available (`avail_sec` > 0) but carrying ~no traffic for a sustained stretch on day 2, at times when that same cell carried normal traffic at the same time on day 1. A cell that's quiet at the same time every day is not flagged. Evidence: per-hour day-1 vs day-2 traffic, PRB and users.

## Change request
All rule knobs (timezone, down rule, PRB scaling, run length, sleeping thresholds) live in `noc/config.py`, so the locked change request becomes a config flag plus a re-run, giving A6/A7 side by side.

## API + console
`python -m noc.serve` serves `web/` and JSON endpoints (`/api/summary`, `/api/incidents`, `/api/heatmap`, `/api/sleeping`, `/api/cell/<id>`).
Console: answer cards, incident table, a 480 × 576 canvas heatmap of all cells over time (status/traffic toggle), and sleeping-cell evidence charts.

## Delivery
Small commits pushed every ~10 minutes. Data files are git-ignored. README line 1 holds the receipt.
