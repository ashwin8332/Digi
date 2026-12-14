DGP1.eyJ2IjoxLCJyIjoiMjMxMDU0IiwibiI6IkFzaHdpbiBWaW5jZW50IEtvb25pc3NlcnkiLCJzIjoxNzk3MjI2NzIyOTM2LCJhIjp7ImExIjoiMjczNTY4IiwiYTIiOiI3MjY3Mi4xNSIsImEzIjoiMTgiLCJhNCI6IjQyLjE1IiwiYTUiOiJNSDE4MDItMixNSDI3MDEtMyxNSDM3NzktMyxNSDQ5ODYtMSIsImE2IjoiNzI2ODIuMTciLCJhNyI6IjE0In0sInQiOnsiYTEiOls0Nzg5MjI1LDQ4MDAzMjZdLCJhMiI6WzQ4MDkzMjksNDgwOTMyOV0sImEzIjpbNDgyMDYzNCw0ODIwNjM0XSwiYTQiOls0ODI4MzU1LDQ4MjgzNTVdLCJhNSI6WzQ4MzU2MDAsNDgzNTYwMF0sImE2IjpbNTM2MTg1Myw1MzYxODUzXSwiYTciOls1MzY2MzgxLDUzNjY1NTZdfSwiY3IiOjQ4ODUwNzUsImciOjU0MDc2OTF9.1c8ndoo

<p align="center">
  <img src="docs/assets/logo.svg" alt="NOC Night shift handover. DigiPlus IT campus assessment, 3 hours" width="520">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/python-3.10%2B-14286b?style=flat&logo=python&logoColor=white" alt="Python 3.10+">
  <img src="https://img.shields.io/badge/dependencies-none%20(stdlib)-111111?style=flat" alt="No dependencies">
  <img src="https://img.shields.io/badge/tests-44%20passing-3ddc84?style=flat" alt="44 tests passing">
  <img src="https://img.shields.io/badge/audit-0%20failures-3ddc84?style=flat" alt="Audit 0 failures">
  <img src="https://img.shields.io/badge/workers-1%20%E2%86%92%204-4d96ff?style=flat" alt="1 to 4 workers">
  <img src="https://img.shields.io/badge/handover__ref-NOC--1746-ffd23f?style=flat" alt="handover_ref NOC-1746">
</p>

<p align="center"><b>Find what broke last night, how much traffic the network carried, and which cells look healthy but carry nothing.</b></p>

<p align="center">Stream the feed. Clean it by the rules. Hand over with evidence.</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#how-to-use-it">How to use it</a> ·
  <a href="#answers">Answers</a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="#what-was-wrong-in-the-dictionary">Dictionary fix</a> ·
  <a href="#performance">Performance</a> ·
  <a href="docs/HOW_IT_WORKS.md">Deep dive</a> ·
  <a href="docs/VERIFICATION.md">Verification</a>
</p>

<p align="center"><img src="docs/assets/hero.png" width="900" alt="The console, titled Night shift handover: answer cards A1 to A7 (A6 and A7 after the change request) and the network traffic chart with unplanned incidents marked in red"></p>

> **Night shift handover** · DigiPlus IT campus assessment · 3 hours
>
> *You have just taken the desk at a mobile network's operations centre. Nobody
> left a handover note. You have three hours to find out what happened last night.*

This project is that missing handover note. It is a streaming pipeline and a
web console for a mobile network of
**480 cells** that each report counters every **5 minutes** for **48 hours**
(279,069 rows, arriving out of order, late and sometimes twice).

The pipeline reads the feed **line by line** and spreads it across **worker
processes**. It applies rules R1–R7 and finds **incidents** (planned vs
unplanned) and **sleeping cells**: cells that say they are up but serve nobody.
The console shows the next shift what happened.

It uses only the Python standard library and plain HTML/JS, so there is nothing
to install. There is no login screen.

## See it working

<p align="center">
  <a href="docs/assets/walkthrough.webm"><img src="docs/assets/walkthrough.gif" width="900" alt="Two-minute walkthrough: run the pipeline, the console's answer cards A1 to A7, incident filters, the map in Status, Traffic and PRB modes, a cell's day 1 vs day 2 charts, sleeping-cell evidence, the change run, then a live run on the /live page streaming to the same answers"></a>
</p>

<p align="center">
  <a href="docs/assets/walkthrough.webm"><b>▶ Watch the full walkthrough</b></a> ·
  <a href="#other-datasets-and-the-live-page"><b>● Open the live page</b></a> (<code>http://127.0.0.1:8000/live</code>)
</p>

The walkthrough runs the pipeline, then goes through the console:
- answers A1–A7;
- incidents with their filters;
- the map in all three modes;
- a cell's day-1 vs day-2 charts;
- the sleeping-cell evidence;
- the change run.

It ends with a live run on `data/` that streams to the same answers.

## Answers

| | Question | Answer |
|---|---|---|
| A1 | Clean readings (after R1) | **273568** |
| A2 | Total traffic, GB (R3, two decimals) | **72672.15** |
| A3 | Unplanned incidents (R4, R5, R6) | **18** (24 incidents, 6 planned) |
| A4 | Mean PRB, % (R7, two decimals) | **42.15** |
| A5 | Sleeping cells | **MH1802-2,MH2701-3,MH3779-3,MH4986-1** |
| A6 | Total traffic after the change, GB | **72682.17** |
| A7 | Unplanned incidents after the change | **14** (20 incidents, 6 planned) |

A1–A4 are cross-checked by `tests/oracle.py`, a separate, deliberately naive
implementation that loads everything into memory. It gets the same numbers.
A6 and A7 are checked three ways (see [Change request](#change-request)).

## Four ways to use it

| | Best for | Start |
|---|---|---|
| **The console** | The next shift: incidents, the map of every cell, sleeping-cell evidence | `python -m noc.serve` → http://127.0.0.1:8000 |
| **The live page** | Running any dataset and watching the reader, workers, traffic and outages stream in, then the answers | `python -m noc.serve` → http://127.0.0.1:8000/live |
| **The pipeline CLI** | Getting the numbers, re-running for a change request | `python -m noc.pipeline` |
| **The JSON API** | Feeding another tool (ticketing, wall screen); every reply carries `handover_ref` | `GET /api/summary`, `/api/incidents`, `/api/sleeping` … |

## Quick start

The three input files are committed in `data/`, so a fresh clone runs as is.

```bash
git clone https://github.com/ashwin8332/Digi && cd Digi

python -m noc.pipeline        # stream 279k rows through 4 workers, print A1–A5
python -m noc.serve           # console on http://127.0.0.1:8000
```

Requirements: Python 3.10 or newer. Nothing else.

Optional settings: `NOC_HOST`, `NOC_PORT`, `NOC_DATA`, `NOC_WORKERS`, `NOC_OUT` set the defaults
(see [`.env.example`](.env.example)). Command-line flags always win.

```bash
python -m noc.pipeline --workers 1           # single worker
python -m noc.bench                          # rows/s with 1 and 4 workers (median of 5)
python -m unittest discover -s tests -t .    # 44 tests: rules, end-to-end, API, bad input, other datasets, live, change request
python -m noc.audit                          # check the output against the brief
python tests/oracle.py data                  # independent naive implementation, cross-checks A1–A4
```

## Other datasets and the live page

The pipeline is not tied to this one file. Two things that differ between
feeds are **read from the data**, not hard-coded:

- **Feed start.** The first 5,000 rows are sampled and the first 5-minute slot
  that most cells report becomes slot 0. A stray early or future-dated row
  cannot shift it. Override: `--feed-start 2026-12-07T00:00:00Z`.
- **PRB units (R7).** Workers keep raw PRB per vendor. After the stream, any
  vendor whose PRB never goes above 1.0 is treated as a 0–1 ratio and scaled
  ×100. The report lists what was found under `prb_units`. Override:
  `--prb-ratio-vendors CHARLIE`.

Everything else (R1–R7, the sleeping method) is the same code. To run another
dataset, put its three files in `datasets/<name>/` (or upload them on the live
page) and run:

```bash
python -m noc.pipeline --data datasets/<name> --out out/datasets/<name>
python -m noc.serve --out out/datasets/<name> --port 8001     # full console for that dataset
```

**The live page** (`/live`) is a separate page; the console at `/` is
unchanged. Pick a dataset, choose workers and speed, press **Run**. The server
runs the real pipeline in the background and pushes a snapshot about four
times a second over Server-Sent Events. You watch:

- the reader's progress and rows/s;
- each worker's rows;
- the 2 h watermark;
- the network traffic curve filling in;
- outages appearing as they happen.

At the end it shows the five answers, the detected feed start and PRB units,
every incident and the sleeping suspects. The result is saved to
`out/datasets/<name>/` so the full console can open it.

Run on the dataset in `data/` (shown as "default"), the live page gives the
same answers as the CLI: 273,568 · 72,672.15 · 18 · 42.15 · MH1802-2,
MH2701-3, MH3779-3, MH4986-1. It also detects 2026-12-07 00:00 UTC and
CHARLIE as the ratio vendor without being told.

<p align="center"><img src="docs/assets/live.png" width="900" alt="Live page after a run on data/: reader, four workers, detect and answers stages, the traffic curve with the watermark, the outage feed, row counters, and the answers A1 273,568, A2 72,672.15, A3 18, A4 42.15, A5 four sleeping cells."></p>

## How to use it

<p align="center"><img src="docs/assets/usage-flow.svg" width="1000" alt="Usage flow: get the data, run the pipeline, verify, open the console; then on shift read the answers, see what broke, scan the map, open a cell, hand over. A change request re-runs the pipeline with one flag."></p>

| Step | Do this | You get |
|---|---|---|
| 1 | Data in `data/` | the feed, cell inventory and approved windows |
| 2 | `python -m noc.pipeline` | A1–A5 in the terminal, results in `out/baseline/` |
| 3 | `unittest`, `noc.audit`, `oracle.py` | proof the numbers follow the rules |
| 4 | `python -m noc.serve` | the console at http://127.0.0.1:8000 |
| 5 | Read the answer cards | the seven numbers, at the top of the page |
| 6 | **What broke** → *Last night* | last night's outages with UTC and IST times, cells down, planned/unplanned, ticket |
| 7 | **Map** → Status / Traffic / PRB | every cell over 48 h; click an incident to outline it, hover for values |
| 8 | Open a cell (or `/#cell=MH2701-3`) | day 1 vs day 2 traffic, PRB and users for that cell |
| 9 | Hand over | tickets for the unplanned incidents and sleeping cells, quoting `REF NOC-1746` |

## What you see

<table>
<tr>
<td width="50%"><img src="docs/assets/incidents.png" alt="Incident table with Last night, Unplanned, Planned and All filters"><br><b>What broke</b>: every incident with start time in UTC and IST, duration, the cells that went down, planned or unplanned, and the ticket.</td>
<td width="50%"><img src="docs/assets/map-status.png" alt="Heatmap of 480 cells by 576 five-minute intervals"><br><b>All 480 cells over 48 hours</b>: one pixel per cell per 5 minutes. Red = down, yellow = partly up, grey = missing row, dark = decommissioned, pink box = sleeping suspect.</td>
</tr>
<tr>
<td width="50%"><img src="docs/assets/sleeping.png" alt="Sleeping-cell suspect cards with day 1 versus day 2 hourly traffic"><br><b>Sleeping-cell suspects</b>: hourly traffic on day 1 (grey) vs day 2 (pink), the asleep window shaded, availability and users as evidence.</td>
<td width="50%"><img src="docs/assets/cell.png" alt="Cell detail view for MH2701-3"><br><b>Cell view</b>: 48 h status strip, traffic, PRB and users, day 1 dashed vs day 2. MH2701-3 drops to zero for almost 5 hours while reporting itself up.</td>
</tr>
<tr>
<td colspan="2"><img src="docs/assets/windows.png" alt="Maintenance windows and pipeline statistics"><br><b>Maintenance windows and pipeline</b>: which approved windows actually saw an outage (approved does not mean the work happened), and the stream's own health: duplicates, late rows, counter restarts, malformed rows, throughput and active rule settings.</td>
</tr>
</table>

### The map in three modes: Status · Traffic · PRB %

Section **03** of the console draws every cell (rows, grouped by cluster) for
every 5-minute interval (columns). The three buttons recolour the same grid.
Red (down), grey (missing) and dark (decommissioned) keep their colour in every
mode, so an outage always looks the same. Open a mode directly with
`/#metric=status`, `/#metric=traffic` or `/#metric=prb`.

**Status**: is each cell up? Light green = up (300 s), yellow = partly up, red = down, grey = missing row, dark = decommissioned. The red dashes are the incidents; the pink boxes are the sleeping suspects, which look perfectly healthy here.

<p align="center"><img src="docs/assets/map-status.png" width="1000" alt="Map in Status mode: almost all green, with red outage bars and pink boxes around sleeping suspects that look healthy"></p>

**Traffic**: how much each cell carried, scaled to that cell's own busy level (its 95th percentile). The daily rhythm is obvious: dark in the afternoon, pale at night. Inside the pink boxes the cells go white in the middle of the day: **available, but carrying nothing**. The thin pale lines in CL-05/CL-06 at 06:00–09:00 on *both* days are cells that are quiet every day, so they are correctly not flagged.

<p align="center"><img src="docs/assets/map-traffic.png" width="1000" alt="Map in Traffic mode: daily rhythm visible, sleeping cells appear as white gaps inside pink boxes during busy hours"></p>

**PRB %**: how full each cell is, 0–100 % (CHARLIE scaled ×100, see the dictionary fix). The afternoon peak goes dark across the whole network; sleeping cells drop to 0 % while their neighbours are busy.

<p align="center"><img src="docs/assets/map-prb.png" width="1000" alt="Map in PRB mode: utilisation 0 to 100 percent, afternoon peak dark, sleeping cells at zero"></p>

## How it works

<p align="center"><img src="docs/assets/architecture.svg" width="1000" alt="Architecture: kpi_5min.csv to a reader that routes by cell to N worker processes, then detection, JSON output, API and console"></p>

1. **Reader** (one process) reads `kpi_5min.csv` one line at a time. It routes each row by `crc32(cell_id) % N`, so a cell always lands on the same worker. It tracks the newest timestamp and sends batches with a **watermark** of *newest − 2 h*. Queues are bounded, so a slow worker slows the reader instead of filling memory.
2. **Workers** (N processes) keep only about 2 hours of pending rows per cell. They apply **R1** on arrival. Once an interval falls behind the watermark it can no longer change (**R2**), so the worker finalises it **in time order**: traffic delta or restart (**R3**), availability (**R4**) and PRB (**R7**). The output is a fixed 576-slot timeline per cell, never raw rows.
3. **Detection** merges the timelines. It finds runs of ≥ 2 down intervals and merges overlapping runs per site (**R5**). It marks an incident planned only if it lies fully inside an IST→UTC-converted window for its site (**R6**). Then it finds sleeping cells (below).
4. **API + console** serve `out/<run>/`. Every JSON document has `"handover_ref": "NOC-1746"`.

Full explanation, design reasons and real-world use: **[docs/HOW_IT_WORKS.md](docs/HOW_IT_WORKS.md)**.

<details>
<summary><b>Rules → code</b></summary>

| Rule | Where | Tested by |
|---|---|---|
| R1 duplicates: highest `ingest_seq` wins | `noc/worker.py` `add_line` | `test_r1_*`, e2e |
| R2 at most 2 h late | watermark in `noc/pipeline.py`, `CellProcessor.advance` | `test_r2_*`, e2e late row |
| R3 counter delta, restart, first = 0, 1 GB = 10⁹ B | `CellProcessor._finalise` | `test_r3_*` (4), e2e, oracle |
| R4 down only when `avail_sec` = 0 | `detect.is_down` | `test_r4_*` |
| R5 ≥ 2 in a row; same-site overlaps = one | `detect.down_runs`, `detect.find_incidents` | `test_r5_*`, oracle, audit |
| R6 planned only if fully inside a window | `detect.find_incidents` | `test_r6_*`, e2e, audit |
| R7 PRB 0–100, empty left out | `CellProcessor._finalise` | `test_r7_*`, e2e |

</details>

<details>
<summary><b>Decisions where the rules leave room</b></summary>

- **A missing row breaks a down run.** "Down, missing, down" is not 2 in a row (R4: missing is not down; the brief's picture shows grey as not an outage).
- **Incident span** runs from the first down interval's start to the last one's end. Same-site runs merge when they overlap; touching end to start is not overlap.
- **Planned** means the whole merged incident lies inside one window of that site. An incident that overruns its window is unplanned, and the console names the window it overran.
- **Traffic across gaps** uses the previous reading the cell actually sent.
- **Decommissioned cells**: rows at or after `decommissioned_at` are dropped (there are none). Their silence is drawn as decommissioned, never as an outage or as sleeping.

`python -m noc.audit` shows none of these choices changes A3 on this data: 0
down–missing–down patterns, 0 touching same-site incidents and 0 window
overruns. 8 single down intervals are correctly ignored.

</details>

### Sleeping cells: the method

A day-2 interval is **asleep** when the cell:

1. sent a reading and reports itself available (`avail_sec > 0`);
2. carried **≤ 1 MB** in those 5 minutes;
3. carried **≥ 50 MB** in the *same slot on day 1*;
4. and day 2 is below **2 %** of day 1 for that slot.

A cell is a suspect after **1 hour** of consecutive asleep intervals.

Comparing each cell **with itself at the same time of day** is what stops
nightly quiet from being flagged. MH1509-1, MH5553-2 and MH6521-3 go silent for
3 hours on day 2, but they were silent at the same time on day 1, so they are
correctly ignored.

The four suspects carry 0 bytes with 0 users for 95–285 minutes while reporting
300 s availability, at hours when they carried 2.8–32 GB on day 1. A much
looser check (day 2 below 30 % of day 1) finds the same four and no others.

## What was wrong in the dictionary

The dictionary says *"ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1."* The data says the opposite for BRAVO and CHARLIE:

| Vendor | `prb_util` ≤ 1 | `prb_util` > 1 |
|---|---:|---:|
| ALPHA | 275 | 126,587 |
| BRAVO | 72 | 98,729 |
| CHARLIE | **52,015** | **0** |

**CHARLIE** sends the 0–1 ratio, so the pipeline multiplies CHARLIE by 100.
It finds this from the data: CHARLIE's highest raw value is 0.995, while
ALPHA's and BRAVO's is 99.5. It can also be set by hand with
`--prb-ratio-vendors`. Following the
dictionary instead (scaling BRAVO) gives a mean PRB of **1,522 %**, which is
impossible for a percentage.

Every other line was checked against the data and holds:

- `ingest_seq` always increases;
- no row is more than 2 h late;
- `avail_sec` stays within 0–300;
- decommissioned cells stop exactly at their UTC time;
- every outage at a site with a window falls inside that window once the window is read as IST.

## Performance

`python -m noc.bench` runs each setting 5 times and reports the median. It times
reading, routing, worker processing and collecting results. Process start-up
(~0.3 s, fixed) is not included.

| Workers | Median rows/s | Range over 5 runs |
|---:|---:|---|
| 1 | 86,015 | 68k – 113k |
| 4 | 256,887 | 226k – 281k |

That is about **3.0× faster with 4 workers**. Measured on a 12-thread Intel
laptop (Windows 11, Python 3.13) with a browser and the console server open, so
single-worker runs vary.

The numbers include full validation of every row, and keeping each slot's
`ingest_seq` and raw counter so late rows can be merged later. Before
validation was added, single runs reached about 260k (1 worker) and 650k
(4 workers).

Scaling is below 4× because a single reader does the file I/O, routing and
pickling, and that becomes the limit.

## Change request

Every rule is a field in [`noc/config.py`](noc/config.py), and the likely ones
are CLI flags. A change runs **the same code** with a different setting and
writes to its own folder:

```bash
python -m noc.pipeline --tag change --down-max-avail 60          # R4 becomes "avail_sec <= 60"
python -m noc.pipeline --tag change --min-down-run 3             # R5 needs 3 in a row
python -m noc.pipeline --tag change --maintenance-tz-offset 0    # windows given in UTC
python -m noc.pipeline --tag change --prb-ratio-vendors BRAVO,CHARLIE
python -m noc.pipeline --tag change --feed-start 2026-12-07T00:00:00Z
```

The console then shows a **change** run button and **A6 / A7** cards with the
difference from baseline.

### What was asked

1. **Late rows.** A collector was offline and sent what it held: `kpi_late.csv`
   (99 rows, saved as `data/kpi_late.csv`). The rows are more than 2 hours late.
   Some fill gaps, some replace readings (R1 still applies).
2. **New rule.** An incident needs **3** down intervals in a row, not 2.

The brief also asks: *try not to re-read the whole feed.*

### How it was applied, without re-reading the feed

Every run now saves `out/<run>/state.json.gz`: for each cell and 5-minute slot,
the winning `ingest_seq` and the raw reading. That is about 5 MB, compared
with 18.7 MB of feed. The late file is streamed line by line into that state:

- **empty slot:** the late row fills it;
- **filled slot:** the late row replaces the reading only if its `ingest_seq`
  is higher (R1);
- unknown cells, rows after decommission and malformed rows are dropped as before.

Then:

- R3 traffic is recomputed from the raw counters in time order, so a filled
  gap or a replaced counter changes the volumes next to it;
- detection runs with `min_down_run = 3`.

```bash
python -m noc.pipeline                                                  # baseline, saves its state
python -m noc.pipeline --tag change --late data/kpi_late.csv --min-down-run 3
```

```
[change] 99 late rows merged into 'baseline' in ~2s: 72 filled a gap, 27 replaced a reading (R1), 0 lost on R1, 0 dropped
```

Every late `ingest_seq` (1,063,525+) is higher than any in the main feed
(max 1,060,841), so all 27 collisions go to the late row.

### Result

| | Baseline | After the change |
|---|---:|---:|
| Clean readings | 273,568 | 273,640 |
| Total traffic, GB | 72,672.15 | **72,682.17** (A6, +10.02) |
| Incidents (unplanned + planned) | 24 (18 + 6) | 20 (**14** + 6) (A7) |

Why A7 is 14:

- R5 = 3 removes five 2-interval unplanned incidents (MH1621, MH4317,
  MH6128, MH8731, MH6206): 18 → 13.
- The late rows fill the gaps in a new outage at **MH2879**, 12-08 14:30–15:10
  UTC. All three cells were down and the site has no maintenance window:
  13 → **14**.

### How it was checked

A6/A7 come out the same three independent ways:

| Path | A6 | A7 |
|---|---:|---:|
| Late rows merged into the saved state (what the CLI does) | 72682.17 | 14 |
| Full re-read of feed + late rows through the streaming pipeline, no R2 cut-off | 72682.17 | 14 |
| `python tests/oracle.py data --late data/kpi_late.csv --min-run 3` (naive, in memory) | 72682.17 | 14 |

`tests/test_change.py` proves the same equivalence on a hand-built feed:
- filled, replaced, lost-on-R1, after-decommission, unknown and malformed late
  rows are each counted correctly;
- an empty late file reproduces the baseline exactly;
- both changes are needed for its incident to appear.

`python -m noc.audit --run change` reports 0 failures. In the console, A6/A7
appear as cards and the **change** button shows the full change run.

## API

Every response has `"handover_ref": "NOC-1746"` at the top level, including errors. All endpoints take `?run=baseline|change`.

| Endpoint | Returns |
|---|---|
| `GET /api/runs` | runs available and their answers |
| `GET /api/summary` | answers, pipeline stats, windows, network traffic per slot |
| `GET /api/incidents?planned=0\|1` | incidents: cells, times, planned flag, ticket |
| `GET /api/sleeping` | suspects with evidence (hourly day 1 vs day 2, users, availability) |
| `GET /api/heatmap` | 480 × 576 grids: status, traffic MB, PRB, users |
| `GET /api/cell/<cell_id>` | one cell's timelines, its incidents and sleeping evidence |
| `GET /api/datasets` | `data/` ("default") and every `datasets/<name>/`, with file sizes |
| `PUT /api/datasets/<name>/<file>` | upload `kpi_5min.csv`, `cells.csv` or `maintenance.csv` (streamed to disk, 600 MB max) |
| `POST /api/live/start` | `{"dataset","workers","pace"}` → 202, or 409 while a run is going |
| `GET /api/live/status` | the latest live snapshot |
| `GET /api/live/stream` | Server-Sent Events: a snapshot about 4× a second, then the final answers |

<details>
<summary>Example</summary>

```bash
curl -s http://127.0.0.1:8000/api/incidents?planned=0
```

```json
{"handover_ref":"NOC-1746","run":"baseline","count":18,"incidents":[
  {"id":"INC-001","site_id":"MH1621","start":"2026-12-07T03:05:00Z","end":"2026-12-07T03:15:00Z",
   "minutes":10,"cells":["MH1621-2"],"planned":false,"ticket":null, "...": "..."}]}
```

</details>

## Testing and verification

| Check | Proves |
|---|---|
| `tests/test_rules.py` (13) | each rule on hand-made cases |
| `tests/test_pipeline_e2e.py` (6) | a hand-built feed through the real multi-process pipeline matches hand-computed numbers; 1 and 3 workers give identical results |
| `tests/test_api.py` (6) | `handover_ref` on every response, filters, JSON 404s, no path traversal |
| `tests/test_robustness.py` (4) | malformed lines, a future-dated row, a BOM and a dead worker are handled |
| `tests/test_other_dataset.py` (4) | the same feed moved to March 2027 with the PRB units swapped gives the same answers; start date and ratio vendor are detected |
| `tests/test_change.py` (5) | late rows merged into the saved state equal a full re-read of feed + late rows; R1 on late rows; empty late file = baseline |
| `tests/test_live.py` (4) | progress snapshots; upload rejects bad names and files; a dataset uploaded over HTTP runs and streams to its answers |
| `tests/oracle.py` | an independent naive implementation agrees on A1–A4 |
| `python -m noc.audit` | invariants on the real output + whether other rule readings would change A3 |

The tests were checked by breaking R1, R3 and `handover_ref` on purpose: each
time, the tests failed. A line-by-line check of every requirement in the brief
is in **[docs/VERIFICATION.md](docs/VERIFICATION.md)**.

### Bad input

- Each row is validated **before R1**, so a broken row can never beat a good one in a duplicate contest.
- Lines with the wrong field count, non-numeric values, `avail_sec` outside 0–300 or an unparseable timestamp are counted as `malformed` and skipped.
- Rows dated outside the feed are counted and skipped, and they **do not move the watermark**.
- If a worker dies, the run stops with an error instead of hanging.

The real feed has 0 malformed and 0 out-of-range rows.

## What I cut

- **No database.** The console reads the pipeline's output after the run, and the live page streams one run at a time from a file. A real NOC would read from a message bus without end (see [real-world use](docs/HOW_IT_WORKS.md#3-using-it-in-the-real-world)).
- **Feeds are assumed to be 48 h of 5-minute slots** (576), as in the brief. The start date and PRB units are detected, but the length is a config value.
- **Only one baseline for sleeping cells.** With two days of data, day 1 is the only "normal". With more history: the median of several days per time slot.
- **Fixed thresholds** (1 MB, 50 MB, 2 %, 1 hour), chosen by looking at this dataset. They live in config. The result held under a much looser check.
- **The heatmap draws one pixel per cell per interval** with no zoom. Clicking a row opens the cell's full charts instead.
- **No Docker, no auth** (the brief asks for no login screen).
- **The parser assumes plain CSV with no quoted fields.** That is true for this feed; the header is checked at start-up.

## Project layout

```
.env.example       optional NOC_* settings (defaults shown)
requirements.txt   Python 3.10+, standard library only (no packages)
noc/config.py      every rule knob (R1–R7, sleeping thresholds)
noc/reference.py   cells.csv and maintenance.csv (IST → UTC)
noc/worker.py      per-cell state: validation, R1, R2, R3, R4, R7 (runs in worker processes)
noc/pipeline.py    reader, routing, watermark, feed-start and PRB-unit detection, CLI
noc/late.py        change request: merge late rows into a saved run, redo R3, re-detect
noc/live.py        live snapshots, dataset folders, background runs for /live
noc/make_sample.py builds a second dataset (dates moved, PRB units swapped) for testing
noc/detect.py      incidents (R5, R6), sleeping cells, report
noc/serve.py       JSON API, uploads, Server-Sent Events, static files
noc/audit.py       invariant checks against the brief
noc/bench.py       1 vs 4 worker benchmark
web/               console (index.*) and live page (live.*), HTML/CSS/JS, no build step
datasets/          extra datasets, one folder each (ignored by git)
tests/             rule, end-to-end, API and bad-input tests + naive oracle
data/              kpi_5min.csv, cells.csv, maintenance.csv
docs/              BRIEF (the assignment), PLAN, HOW_IT_WORKS, VERIFICATION, assets
```

<p align="center"><sub>DigiPlus IT campus assessment. The network, sites and vendors in this exercise are invented.</sub></p>
