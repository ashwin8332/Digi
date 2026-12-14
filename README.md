RECEIPT: <paste the receipt from the assessment page here>

# NOC handover: streaming KPI pipeline and console

Streams 48 hours of 5-minute counters from 480 cells, cleans them by rules R1–R7,
finds incidents and sleeping cells, and shows the next shift what happened.

Python 3.10+ standard library only. Nothing to install.

## How to run

1. The three input files are committed in `data/` (generated for this candidate from the assessment page). To run on a different dataset, replace them:

   ```
   data/kpi_5min.csv
   data/cells.csv
   data/maintenance.csv
   ```

2. Run the pipeline (4 workers by default):

   ```
   python -m noc.pipeline
   ```

   It prints the answers and writes `out/baseline/report.json` and `out/baseline/timeline.json`.

3. Start the console and open http://127.0.0.1:8000:

   ```
   python -m noc.serve
   ```

Other commands:

```
python -m noc.pipeline --workers 1       # single worker
python -m noc.bench                      # rows/sec with 1 and 4 workers (median of 5)
python -m unittest discover -s tests -t . # 29 tests: rules, end-to-end, API contract, bad input
python -m noc.audit                      # checks the output against the brief (run the pipeline first)
python tests/oracle.py data              # naive in-memory re-implementation, cross-checks A1-A4
```

## Answers (baseline)

| | | |
|---|---|---|
| A1 | Clean readings | **273568** |
| A2 | Total traffic, GB | **72672.15** |
| A3 | Unplanned incidents | **18** (24 incidents, 6 planned) |
| A4 | Mean PRB, % | **42.15** |
| A5 | Sleeping cells | **MH1802-2,MH2701-3,MH3779-3,MH4986-1** |
| A6 / A7 | After the change request | see "Change request" below |

`tests/oracle.py` is a separate, deliberately simple implementation (it loads
everything into memory). It gets the same A1–A4.

## What was wrong in the dictionary

The dictionary says *"ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."*
The data says the opposite for BRAVO and CHARLIE:

| Vendor | `prb_util` ≤ 1 | `prb_util` > 1 |
|---|---:|---:|
| ALPHA | 275 | 126,587 |
| BRAVO | 72 | 98,729 |
| CHARLIE | 52,015 | 0 |

**CHARLIE** sends the 0–1 ratio, so the pipeline multiplies CHARLIE by 100
(`prb_ratio_vendors = ("CHARLIE",)` in `noc/config.py`). Following the
dictionary instead (scaling BRAVO) would give a mean PRB of 1,522 %, which is impossible for a percentage.

The other dictionary lines hold in the data. `ingest_seq` always increases. No
row is more than 2 h late. `avail_sec` stays within 0–300. Decommissioned cells
stop exactly at their UTC time. Every outage at a site with a window falls
inside that window once the window is read as IST.

## How it works

```
reader (main process)                         N worker processes
  for line in kpi_5min.csv:   ── batches ──▶   per-cell buffer of pending intervals
    route by crc32(cell_id) % N                R1: keep highest ingest_seq
    track newest ts                             finalise when behind watermark:
    watermark = newest − 2h (R2)                  R3 traffic, R4 avail, R7 PRB
                                                → fixed 576-slot timeline per cell
                     merged timelines ──▶ detect.py ──▶ out/<run>/*.json ──▶ serve.py ──▶ web/
```

- **Streaming.** The file is read one line at a time. Queues are bounded (32 batches per worker), so the reader slows down if workers fall behind instead of buffering the file.
- **Workers.** A cell always goes to the same worker, so per-cell state is private and lock-free. A worker only holds about 2 hours of pending rows per cell. Anything older than the watermark is final, because R2 says nothing can still arrive for it.
- **Order.** Rows arrive out of order, so traffic deltas are computed only when an interval is finalised, in time order, never in arrival order.
- **Output.** Workers return compact timelines (480 × 576), not rows. Detection runs on those.

### Decisions where the rules leave room

- **A missing row breaks a down run.** "Down, missing, down" is not 2 in a row (R4: missing is not down; the picture shows grey as not an outage).
- **Incident span** is the first down interval's start to the last down interval's end. Same-site runs merge when they overlap in time (touching end-to-start does not count as overlap).
- **Planned** means the whole merged incident lies inside one window of that site. An incident that starts inside a window and runs past its end is unplanned; the console shows which window it overran.
- **Traffic across gaps.** After missing rows, the delta is taken from the previous reading the cell actually sent.
- **Decommissioned cells.** Rows at or after `decommissioned_at` would be dropped (there are none). Their silence is shown in the map as decommissioned, never as an outage or as sleeping.

`python -m noc.audit` checks these readings against the data. None of the
alternatives would change A3 on this dataset:

- 0 down–missing–down patterns;
- 0 same-site incidents that only touch end to start;
- 0 incidents that run past the end of a window.

8 single down intervals are correctly ignored by R5.

### Bad input

Each row is validated before R1 runs, so a broken row can never beat a good
row in a duplicate contest. Lines with the wrong field count, non-numeric
values, `avail_sec` outside 0–300 or an unparseable timestamp are counted as
`malformed` and skipped. Rows dated outside the feed are counted and skipped,
and they do not move the watermark. One future-dated row would otherwise make
every later row "too late". If a worker process dies, the run stops with an
error instead of hanging. The real feed has 0 malformed and 0 out-of-range rows.

### Sleeping cells: the method

A day-2 interval is *asleep* for a cell when all of these hold:

1. the cell sent a reading and says it is available (`avail_sec` > 0);
2. it carried at most 1 MB in those 5 minutes;
3. the **same cell, at the same time on day 1**, carried at least 50 MB;
4. and day 2 is below 2 % of day 1 for that slot.

A cell is a suspect when it has at least 1 hour of consecutive asleep intervals.
A missing row neither breaks nor extends a stretch.

Comparing each cell with itself at the same time of day is what keeps out cells
that are quiet every night. Several cells (e.g. MH1509-1, MH5553-2, MH6521-3) go
silent for 3 hours on day 2, but they were silent at the same time on day 1 too,
so they are not flagged.

The four suspects are clear-cut: 0 bytes and 0 connected users for 95–285
minutes while reporting 300 s availability, at hours when they carried
2.8–32 GB on day 1. A looser check (day 2 below 30 % of day 1) finds the same
four and no others.

## Rows per second

`python -m noc.bench` runs each setting 5 times and reports the median. The
timing covers reading, routing, worker processing and collecting results.
Process start-up (~0.3 s, fixed) is not included.

| Workers | Median rows/s | Range over 5 runs |
|---:|---:|---|
| 1 | 118,786 | 78k – 183k |
| 4 | 258,924 | 244k – 269k |

That is about 2.2× faster with 4 workers. Measured on a 12-thread Intel laptop
(Windows 11, Python 3.13) with a browser and the console server open, so the
single-worker runs especially vary. These numbers include full validation of
every row; before that was added, single runs reached about 260k (1 worker) and
650k (4 workers). Scaling is less than 4×: the single reader process does the
file I/O, routing and pickling, and that becomes the limit.

## Change request

Every rule is a field in `noc/config.py`, and the likely ones are also CLI
flags. A change runs the same code with a different config and writes to its
own folder:

```
python -m noc.pipeline --tag change --down-max-avail 60          # e.g. R4 becomes "avail_sec <= 60"
python -m noc.pipeline --tag change --min-down-run 3             # e.g. R5 needs 3 in a row
python -m noc.pipeline --tag change --maintenance-tz-offset 0    # e.g. windows given in UTC
python -m noc.pipeline --tag change --prb-ratio-vendors BRAVO,CHARLIE
```

The console then shows a `change` run button and A6/A7 cards with the
difference from baseline.

*(Fill in once the change request is unlocked: what it asked, what changed, A6, A7.)*

## API

Every JSON response has `"handover_ref": "NOC-1746"` at the top level.
All endpoints take `?run=baseline|change`.

| Endpoint | Returns |
|---|---|
| `GET /api/runs` | runs available and their answers |
| `GET /api/summary` | answers, pipeline stats, windows, network traffic per slot |
| `GET /api/incidents?planned=0\|1` | incidents with cells, times, planned flag, ticket |
| `GET /api/sleeping` | suspects with evidence (hourly day-1 vs day-2 traffic, users, availability) |
| `GET /api/heatmap` | 480 × 576 grids: status, traffic MB, PRB, users |
| `GET /api/cell/<cell_id>` | one cell's timelines, its incidents and sleeping evidence |

## What I cut

- **No database and no live push to the browser.** The console reads the pipeline's output after the run. A real NOC would stream it over websockets.
- **Only one baseline for sleeping cells.** With only two days of data, day 1 is the only "normal". With more history I would use the median of several days per time slot.
- **Fixed thresholds** (1 MB, 50 MB, 2 %, 1 hour), chosen by looking at this dataset. They are in config and not tuned on anything else.
- **The heatmap draws one pixel per cell per interval** with no zoom. Clicking a row opens the cell's full charts instead.
- **No Docker, no auth** (the brief asks for no login screen).
- **The parser assumes plain CSV with no quoted fields.** That is true for this feed, and the header is checked at start-up.

## Layout

```
noc/config.py      every rule knob (R1-R7, sleeping thresholds)
noc/reference.py   cells.csv and maintenance.csv (IST -> UTC)
noc/worker.py      per-cell state, R1/R2/R3/R4/R7, runs inside worker processes
noc/pipeline.py    reader, routing, watermark, CLI
noc/detect.py      incidents (R5/R6), sleeping cells, report
noc/serve.py       JSON API + static files
noc/bench.py       1 vs 4 worker benchmark
web/               console (HTML/CSS/JS, no build step)
noc/audit.py       invariant checks against the brief + rule-interpretation sensitivities
tests/             rule unit tests, end-to-end, API contract, bad-input tests, naive oracle
docs/BRIEF.md      the brief, rules and data dictionary for reference
docs/PLAN.md       the build plan
```
