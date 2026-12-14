# Reference: the brief, rules and data dictionary

A copy of the assessment text kept next to the code, so the rules can be checked
while reading it. The dataset it describes is in `data/`.

---

DIGIPLUS IT · CAMPUS ASSESSMENT · 3 HOURS

# Night shift handover

You have just taken the desk at a mobile network's operations centre. Nobody
left a handover note. You have three hours to find out what happened last night.

---

## The job

A mobile network has 480 cells. Each cell sends one row of counters every 5
minutes. We have 48 hours of rows, in the order they arrived. Rows can be late
or sent twice.

Find out what broke last night, how much traffic the network carried, and which
cells look healthy but carry nothing.

> **Trust the data.** One line in the data dictionary is wrong. If the page and
> the data disagree, the data wins.

### Build three things

1. **Pipeline.** Read `kpi_5min.csv` row by row as a live feed. Do not load the whole file into memory. Use more than one worker.
2. **Detection.** Incidents by the rules below. Sleeping cells by your own method: available, but no traffic when there normally is. A few are planted on day 2.
3. **Console.** A web page that shows the incidents, a map of all cells over time, and the sleeping-cell suspects with evidence. No login screen.

Output contract addendum: every JSON document the API returns includes the
top-level field `"handover_ref": "NOC-1746"`.

## Rules

| | Rule | Where in the code |
|---|---|---|
| R1 | **Duplicates.** One reading per cell per interval. If there are several, the highest `ingest_seq` wins. | `CellProcessor.add_line` |
| R2 | **Late rows.** A row arrives at most 2 hours after its interval. | watermark in `pipeline.run`, `CellProcessor.advance` |
| R3 | **Traffic.** `dl_bytes_total` is a running counter. Volume = this reading − the cell's previous reading in time order. If lower, the cell restarted: volume = this reading. A cell's first reading counts as zero. 1 GB = 1,000,000,000 bytes. | `CellProcessor._finalise` |
| R4 | **Down.** A cell is down only when `avail_sec` is 0. A missing row is not down. | `detect.is_down` |
| R5 | **Incident.** 2 or more down intervals in a row for a cell. Incidents on the same site that overlap in time count as one. | `detect.down_runs`, `detect.find_incidents` |
| R6 | **Planned.** An incident that falls fully inside a maintenance window for its site is planned. All others are unplanned. | `detect.find_incidents` |
| R7 | **PRB** is a percentage, 0 to 100. Leave empty values out of the average. | `CellProcessor._finalise` |

## Answers asked for

| | Question |
|---|---|
| A1 | Clean readings: number of readings left after R1 |
| A2 | Total traffic, GB: all cells, 48 hours, by R3, two decimals |
| A3 | Unplanned incidents, by R4, R5 and R6 |
| A4 | Mean PRB, %: over all clean readings, by R7, two decimals |
| A5 | Sleeping cells: cell ids, comma-separated (wrong guesses cost marks) |
| A6 | Total traffic after the change request, GB |
| A7 | Unplanned incidents after the change request |

## Data dictionary (as given)

| File | Column | Meaning |
|---|---|---|
| kpi_5min | `ingest_seq` | Arrival order. Increases down the file. |
| | `ts` | Start of the 5-minute interval, UTC. |
| | `cell_id` | Site id, a dash, sector number. |
| | `dl_bytes_total` | Running downlink byte counter (R3). |
| | `prb_util` | PRB utilisation. ALPHA and CHARLIE send a percentage. BRAVO sends a ratio from 0 to 1. **← wrong, see below** |
| | `rrc_conn` | Average connected users. |
| | `drop_calls`, `call_attempts` | Calls dropped and attempted. |
| | `avail_sec` | Seconds available in the interval, 0 to 300. |
| cells | `cell_id, site_id, cluster, vendor, band_mhz` | All cells that exist. |
| | `status, decommissioned_at` | A decommissioned cell stops sending at this UTC time. That is not a fault. |
| maintenance | `ticket, site_id, activity` | Approved windows. Approved does not mean the work happened. |
| | `start_ist, end_ist` | India time (UTC+05:30). |

Feed: 2026-12-07 00:00 UTC to 2026-12-09 00:00 UTC. Day 2 starts at interval 288.

### What the data actually says about `prb_util`

| Vendor | readings ≤ 1 | readings > 1 |
|---|---:|---:|
| ALPHA | 275 | 126,587 |
| BRAVO | 72 | 98,729 |
| CHARLIE | 52,015 | 0 |

CHARLIE is the vendor sending a 0–1 ratio; BRAVO sends a percentage like ALPHA.
The pipeline scales CHARLIE by 100 (`Config.prb_ratio_vendors`). Every other
dictionary line was checked against the data and holds.

## File schemas

```
kpi_5min.csv     ingest_seq,ts,cell_id,dl_bytes_total,prb_util,rrc_conn,drop_calls,call_attempts,avail_sec
                 279,069 rows + header, ~18 MB, no quoted fields
cells.csv        cell_id,site_id,cluster,vendor,band_mhz,status,decommissioned_at
                 480 cells, 160 sites, 8 clusters, 4 decommissioned
maintenance.csv  ticket,site_id,activity,start_ist,end_ist
                 10 approved windows
```
