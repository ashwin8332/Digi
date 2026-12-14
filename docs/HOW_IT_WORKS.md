# How it works, and why

This document explains what this project is for, how each part is built, why it
is built that way, and how the same design would be used in a real network
operations centre (NOC). It is written so the code can be explained, and changed,
in a ten-minute walkthrough.

![Architecture](assets/architecture.svg)

---

## 1. The problem

A mobile network is thousands of antennas (**cells**) on towers (**sites**).
Every 5 minutes each cell reports counters:

- how many bytes it has sent in total;
- how full it is (PRB, %);
- how many users are connected;
- calls dropped and attempted;
- how many of the 300 seconds it was available.

The night shift hands over to the morning shift and must answer three questions:

1. **What broke?** Which sites went down, for how long, and was it planned maintenance or a real outage?
2. **How much traffic did we carry?**
3. **Which cells look fine but are not?** A *sleeping cell* reports itself as up, so no alarm fires, but nobody can connect to it. Customers notice before the NOC does. This is the most expensive kind of fault because it is silent.

The raw feed makes this hard:

| Problem in the feed | What goes wrong if you ignore it |
|---|---|
| Rows arrive **out of order** and up to **2 hours late** | Traffic deltas computed in arrival order are wrong |
| Rows are **sent twice**, sometimes with different values | Readings counted twice; wrong values win |
| The byte counter **restarts** | A huge negative (or absurd) delta |
| Rows go **missing** | A gap mistaken for an outage |
| Maintenance windows are in **IST**, the feed in **UTC** | Planned work reported as outages, or the reverse |
| Vendors report PRB in **different units**, and the dictionary has it wrong | A mean PRB of 1,522 % |
| Decommissioned cells **stop sending** | Mistaken for an outage or a sleeping cell |

## 2. The pieces

```
noc/config.py      every rule as a named setting
noc/reference.py   cells and maintenance windows (small, loaded whole)
noc/worker.py      per-cell state machine: R1, R2, R3, R4, R7
noc/pipeline.py    reader + routing + watermark + CLI
noc/detect.py      incidents (R5, R6) and sleeping cells
noc/serve.py       JSON API + static files
web/               the console
noc/audit.py       checks the output against the brief
noc/bench.py       throughput, 1 vs 4 workers
tests/             unit, end-to-end, API, bad-input tests, naive oracle
```

### 2.1 Reader: stream, route, watermark (`noc/pipeline.py`)

**What it does.** Opens `kpi_5min.csv` and reads one line at a time. For each line it:

1. checks the line has 9 fields and a readable timestamp (otherwise it counts it as `malformed` and skips it);
2. picks a worker with `crc32(cell_id) % N`, so the same cell always goes to the same worker;
3. tracks the newest interval seen in the feed;
4. appends the line to that worker's batch, and sends the batch when it reaches 2,000 lines, together with a **watermark** = newest interval − 2 hours.

**Why.**

- *Line by line* is what the brief asks for, and it is how a live feed behaves: you never have "the whole file".
- *Routing by cell* means a cell's whole history is handled by one process, so per-cell state needs no locks and no shared memory.
- The *watermark* comes from R2. A row can be at most 2 hours late, so once the feed has moved 2 hours past an interval, nothing more can arrive for it, and it can be finalised safely.
- *Bounded queues* (32 batches) give back-pressure. If workers fall behind, the reader waits instead of buffering the file in memory.
- Only timestamps **inside** the feed move the watermark. One bad future-dated row would otherwise mark every later row as "too late". There is a test for exactly this.

### 2.2 Workers: clean and compute (`noc/worker.py`)

Each worker holds, per cell, a small dict of **pending** intervals (at most about 2 hours' worth) and a fixed **576-slot timeline**.

| Step | When | Rule |
|---|---|---|
| Parse and validate the row | on arrival | A broken row never takes part in R1. Without this, a garbage row with a higher `ingest_seq` could beat the good copy. |
| Keep the highest `ingest_seq` per interval | on arrival | **R1** |
| Reject a row whose interval is already final | on arrival | **R2** (counted as `too_late`; 0 in the real data) |
| Finalise intervals behind the watermark, **in time order** | each batch | **R2** |
| Traffic = reading − previous reading; restart → reading; first → 0 | at finalise | **R3** |
| Store `avail_sec` (down = 0) | at finalise | **R4** |
| PRB × 100 for CHARLIE; empty values skipped | at finalise | **R7**, plus the dictionary fix |

**Why finalise in time order rather than arrival order?** R3 says "previous reading *in time order*". Rows arrive shuffled, so subtracting the previously *arrived* row would be wrong. Waiting for the watermark guarantees all earlier readings are in before a delta is taken.

**Why return timelines, not rows?** 480 cells × 576 slots is small and fixed, and it is exactly what detection and the console need. The raw rows are never collected anywhere.

### 2.3 Detection (`noc/detect.py`)

**Incidents (R4, R5, R6).**

1. Per cell, find runs of ≥ 2 consecutive intervals with `avail_sec = 0`. A missing row breaks a run (missing is not down).
2. Per site, sort the runs and merge any that overlap in time. That gives one incident per real outage, however many of the site's 3 cells went down.
3. Convert each maintenance window from IST to UTC. An incident is **planned** only if it lies *entirely* inside a window for its site. An incident that starts inside a window and runs past its end is unplanned, and the console shows which window it overran.

**Sleeping cells (our own method).**

A day-2 interval is *asleep* when:

| Condition | Why |
|---|---|
| The cell sent a reading with `avail_sec > 0` | It claims to be up; a down cell is an outage, not sleeping |
| It carried ≤ 1 MB in 5 minutes | Effectively nothing |
| The *same cell* at the *same time on day 1* carried ≥ 50 MB | It is *normally* busy at this time |
| Day 2 < 2 % of day 1 for that slot | A collapse, not a quiet patch |

A cell is a suspect after **1 hour** of consecutive asleep intervals.

**Why compare a cell with itself at the same time of day?** Traffic follows a strong daily pattern: busy in the afternoon, near zero at 3 a.m. A global threshold would flag every cell every night. Comparing like with like removes that. The brief warns that a cell quiet at the same time every day is not asleep, and three cells in this data (MH1509-1, MH5553-2, MH6521-3) are exactly that trap: silent for 3 hours on both days. This method correctly ignores them.

**Result.** MH1802-2, MH2701-3, MH3779-3 and MH4986-1 each show 300 s availability, 0 users and 0 bytes for 1.5–4.75 hours, at hours when they carried 2.8–32 GB on day 1. A much looser check (day 2 below 30 % of day 1) finds the same four and nothing else, so the result does not depend on the exact thresholds.

### 2.4 API and console (`noc/serve.py`, `web/`)

- A standard-library HTTP server. Nothing to install, no login (as the brief asks).
- Every JSON document carries `"handover_ref": "NOC-1746"` at the top level, including error responses. A test checks 11 endpoints and error cases.
- It serves `out/<run>/` folders, so the baseline and a change-request run can be compared side by side.
- The console is plain HTML/CSS/JS with no build step. Each section answers one handover question:

| Section | Question it answers |
|---|---|
| Answer cards | the seven numbers |
| Network traffic chart | how much traffic, and when the outages hit it |
| What broke (+ **Last night** filter) | which sites, when (UTC and IST), planned or not, which ticket |
| Map of all cells | the whole network at a glance: 480 rows × 576 columns, coloured by status, traffic or PRB |
| Sleeping suspects | which cells, when, and the evidence (day 1 vs day 2 bars, users, availability) |
| Cell view (`/#cell=ID`) | full 48 h charts for one cell; the link can be pasted into a ticket |
| Maintenance windows | which approved work actually happened |
| Pipeline panel | rows, duplicates, late rows, restarts, malformed, throughput, rule settings |

**Why neo-brutalist?** Thick borders, flat colours and hard shadows make the page easy to scan quickly on a wall screen. Red means down, green up, yellow partial, grey missing, and that stays the same across the map, table and charts.

### 2.5 Configuration and the change request (`noc/config.py`)

Every rule is a named setting: down threshold, minimum run length, window timezone, PRB ratio vendors, lateness, sleeping thresholds. The likely ones are also CLI flags. A change request becomes:

```
python -m noc.pipeline --tag change --<flag> <value>
```

It runs the same code with a different setting into `out/change/`, and the console shows A6/A7 next to the baseline. No code path forks, so before and after are directly comparable.

### 2.6 How correctness is checked

| Check | What it proves |
|---|---|
| `tests/test_rules.py` (13) | each rule on hand-made cases, including edge cases |
| `tests/test_pipeline_e2e.py` (6) | a hand-built feed with duplicates, late rows, a restart, a decommission, a planned and an unplanned incident goes through the real multi-process pipeline; expected numbers worked out by hand; 1 and 3 workers give identical results |
| `tests/test_api.py` (6) | `handover_ref` everywhere, filters, JSON 404s, no path traversal |
| `tests/test_robustness.py` (4) | malformed lines, a future-dated row, a BOM, a dead worker |
| `tests/oracle.py` | a separate, naive, all-in-memory implementation that agrees on A1–A4 |
| `python -m noc.audit` | invariants on the real output (every row accounted for, every planned label correct, suspects valid) and whether other rule readings would change A3 (they would not) |

Tests were also checked by **breaking the code on purpose** (R1, R3, `handover_ref`) and confirming the tests fail.

## 3. Using it in the real world

The same design carries over to a real NOC almost directly. Real networks have 10⁵–10⁶ cells and the feed never ends.

| Here | In production |
|---|---|
| `for line in file` | a consumer on Kafka / Kinesis / Pub-Sub, one partition per cell group |
| `crc32(cell_id) % N` routing | the message key is `cell_id`, so the broker keeps a cell on one consumer |
| watermark = newest − 2 h | event-time watermarks (Flink, Beam, Kafka Streams); the same idea with the same guarantee |
| per-cell pending dict | keyed state in the stream processor, checkpointed |
| 576-slot timelines in JSON | a time-series store (TimescaleDB, InfluxDB, ClickHouse) |
| incidents at end of run | emitted as soon as a run of 2 down intervals closes → alarm / ticket (ServiceNow, Jira) |
| day 1 as the sleeping baseline | median of the last 7–28 days for the same weekday and time slot, per cell |
| maintenance CSV | the change-management system's API, so planned work suppresses alarms automatically |
| console | a NOC wall screen, plus deep links (`/#cell=…`) pasted into tickets |

**Concrete uses:**

- **Faster mean time to detect** for silent faults. Sleeping cells generate no alarm, so detecting them from traffic is the only way to catch them before customers complain.
- **Honest outage reporting.** Separating planned from unplanned downtime correctly matters for SLA and regulator reports. Getting the timezone wrong silently inflates or hides outages.
- **Change verification.** "Approved does not mean the work happened." The windows table shows which approved changes actually took the site down, useful for change-management audits.
- **Capacity planning.** Traffic and PRB per cell over time show which cells are full (PRB near 100 %) and need another carrier.
- **Data-quality monitoring.** The pipeline panel (duplicates, late rows, restarts, malformed rows) is itself a health check of the collector.

## 4. Limits, stated honestly

- The baseline for sleeping cells is one day, because only two days of data exist.
- Thresholds were chosen by looking at this dataset. They are settings, and the result held under a much looser check.
- Scaling from 1 to 4 workers is about 2.2×, not 4×, because a single reader does the I/O and routing. In production the broker's partitions remove that bottleneck.
- The console reads results after a run. The `/live` page streams one run at a time from a file, which shows the flow but is not an endless feed.
- A feed is assumed to be 48 h of 5-minute slots. The start date and PRB units are detected from the data; the length is a setting.
