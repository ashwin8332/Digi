# Verification: every requirement, line by line

Each line of the assessment (the six screenshots of the brief, the data page,
the answers page) and each instruction given while building is listed below
with where it is built and how it was checked.

Re-run all checks:

```
python -m unittest discover -s tests -t .   # 42 tests
python -m noc.pipeline && python -m noc.audit
python tests/oracle.py data
```

Status: ✅ done and checked · ⏳ waiting on something outside the code.

---

## 1 · The job (screenshot 1)

| # | Requirement | Where | How it was checked | |
|---|---|---|---|---|
| 1.1 | 480 cells, one row every 5 minutes | `noc/reference.py` loads 480 cells; `Config.interval_sec = 300` | audit: "480 cells in the map" | ✅ |
| 1.2 | 48 hours of rows in arrival order | `Config.n_intervals = 576`; reader reads the file in order | profiled: `ingest_seq` strictly increases (0 out of order) | ✅ |
| 1.3 | Rows can be late or sent twice | R1 dedupe + R2 watermark in `noc/worker.py` | 5,501 duplicates dropped; 0 rows more than 2 h late | ✅ |
| 1.4 | Find **what broke last night** | incident table + **Last night** filter (`web/app.js`) | browser: filter lists 7 incidents from the night of 8 Dec (4 unplanned) | ✅ |
| 1.5 | Find **how much traffic** | A2 + network chart | oracle agrees: 72,672.15 GB | ✅ |
| 1.6 | Find cells that **look healthy but carry nothing** | `detect.find_sleeping` | 4 suspects, evidence on the page | ✅ |
| 1.7 | One dictionary line is wrong; the data wins; note it in the README | `Config.prb_ratio_vendors = ("CHARLIE",)` | per-vendor PRB table in README and `docs/BRIEF.md` | ✅ |

## 2 · The job in pictures (screenshot 2)

| # | Requirement | Where | How it was checked | |
|---|---|---|---|---|
| 2.1 | Traffic = this reading − previous; after a restart the reading itself | `worker.py:179–190` | unit tests: first = 0, delta, reset; e2e: hand-computed 9,550 bytes | ✅ |
| 2.2 | Reds that overlap on one site are **one incident** | `detect.py:63` | unit test `test_r5_overlapping_cells_on_site_merge` | ✅ |
| 2.3 | Inside an approved window it is **planned** | `detect.py:73` | unit test `test_r6_planned_only_when_fully_inside`; audit re-checks all 24 | ✅ |
| 2.4 | A single red square is **not** an incident | `detect.down_runs` (`min_down_run = 2`) | unit test; audit: 8 singles ignored | ✅ |
| 2.5 | Grey is a missing row, **not an outage** | `is_down` needs a reading; map draws grey for missing | unit test `test_r4_missing_is_not_down_and_r5_needs_two` | ✅ |
| 2.6 | Sleeping: says it is on, serves nobody when it is normally busy | `detect.asleep_slots` | 4 cells: 300 s available, 0 users, 0 MB | ✅ |
| 2.7 | A cell quiet at the same time **every day** is not asleep | day-2 slot compared with the same cell's day-1 slot | unit test `test_quiet_every_day_is_not_asleep`; 3 such cells in the data correctly not flagged | ✅ |
| 2.8 | Words: site has 3 cells, `MH4471-2` is cell 2 of MH4471 | `cells.csv` `site_id` is used for site grouping | 480 cells / 160 sites | ✅ |
| 2.9 | Interval = 5 min, 48 h = 576 | `Config.n_intervals` | heatmap is 576 columns wide | ✅ |
| 2.10 | Vendors ALPHA, BRAVO, CHARLIE | `cells.csv` vendor column | shown in tables, tooltips, cell view | ✅ |
| 2.11 | PRB 0–100 % | CHARLIE × 100 | real data: max 99.5; mean 42.15 | ✅ |
| 2.12 | Maintenance window = engineers may switch a site off | `reference.load_windows` | windows table: 6 of 10 saw an outage | ✅ |
| 2.13 | Decommissioned = off for good, silence expected | rows after `decommissioned_at` dropped; map shows dark "decommissioned"; never sleeping | e2e test `after_decommission = 1`; audit: suspects all `active` | ✅ |

## 3 · Build three things (screenshot 3)

| # | Requirement | Where | How it was checked | |
|---|---|---|---|---|
| 3.1 | **Pipeline**: read `kpi_5min.csv` row by row as a live feed | `pipeline.py` `for line in fh` | the file is never read whole; queues are bounded (`maxsize=32`) | ✅ |
| 3.2 | Do not load the whole file into memory | workers keep only about 2 h of pending rows per cell | watermark finalisation, `worker.advance` | ✅ |
| 3.3 | Use more than one worker | `multiprocessing` processes, routed by `crc32(cell_id) % N` | e2e: 1 and 3 workers give identical results; benchmark 1 vs 4 | ✅ |
| 3.4 | **Detection**: incidents by the rules | `detect.find_incidents` | oracle: 18 of 24; audit 0 failures | ✅ |
| 3.5 | Sleeping cells by your own method; a few planted on day 2 | `detect.find_sleeping` (documented in the README) | 4 found, all on day 2; a looser check finds the same 4 | ✅ |
| 3.6 | **Console**: a web page with the incidents | section 02 "What broke" | browser checked, no console errors | ✅ |
| 3.7 | … a map of all cells over time | section 03 heatmap: 480 × 576, Status/Traffic/PRB | browser checked | ✅ |
| 3.8 | … sleeping-cell suspects with evidence | section 04 cards + cell view (`#cell=ID`) | browser checked | ✅ |
| 3.9 | Any language, any stack | Python 3.10+ standard library, plain JS | nothing to install | ✅ |
| 3.10 | **No login screen** | `serve.py` has no auth | API tests open every endpoint without credentials | ✅ |

## 4 · Rules for your numbers (screenshot 4)

| # | Rule | Where | Test | |
|---|---|---|---|---|
| R1 | One reading per cell per interval; highest `ingest_seq` wins | `worker.py:162` | `test_r1_highest_ingest_seq_wins`; e2e duplicate with a wrong first copy | ✅ |
| R2 | A row arrives at most 2 h after its interval | `pipeline.py:132` (watermark = newest − 2 h), `worker.advance` | `test_r2_rows_behind_watermark_are_counted_not_used`; e2e 90-min-late row is used | ✅ |
| R3 | Running counter; lower = restart → volume = reading; first = 0; 1 GB = 10⁹ | `worker.py:184–188`, `config.py:28` | `test_r3_*` (4 tests); oracle | ✅ |
| R4 | Down only when `avail_sec` is 0; missing is not down | `detect.py:27` | `test_r4_*`; partial availability (904 rows) is not down | ✅ |
| R5 | ≥ 2 down in a row per cell; overlapping same-site incidents count as one | `detect.py:32`, `detect.py:63` | `test_r5_*`; audit sensitivities all 0 | ✅ |
| R6 | Planned only if fully inside a window for its site | `detect.py:73`; IST → UTC in `reference.py:64` | `test_r6_*`; e2e planned case; audit re-checks all 24 | ✅ |
| R7 | PRB 0–100; empty left out of the average | `worker.py:194` | `test_r7_*`; e2e `prb_n = 99` of 100 | ✅ |

## 5 · Submit and marks (screenshots 4–5)

| # | Requirement | Where | | |
|---|---|---|---|---|
| 5.1 | Public Git repository | https://github.com/ashwin8332/Digi | **currently private**: must be switched to public in GitHub Settings before submitting | ⏳ |
| 5.2 | Commit at least every 30 minutes | `git log`: commits 1–13 minutes apart | | ✅ |
| 5.3 | README line 1: the receipt | receipt made at +1:30, on line 1 | decoded: it records all seven answers, identical to the pipeline's (A1 273568 … A6 72682.17, A7 14); the line matches the text copied from the page character for character | ✅ |
| 5.4 | README: how to run it | "Quick start" | fresh-clone run checked | ✅ |
| 5.5 | README: what was wrong in the dictionary | "What was wrong in the dictionary" | | ✅ |
| 5.6 | README: what you cut | "What I cut" | | ✅ |
| 5.7 | README: rows per second with 1 and 4 workers | "Performance" (`python -m noc.bench`, median of 5) | | ✅ |
| 5.8 | Pipeline streams, uses workers, measured | see 3.1–3.3 and `noc/bench.py` | | ✅ |
| 5.9 | Change request handled | late rows merged into the saved state (`noc/late.py`, no re-read of the feed) + `--min-down-run 3`; A6/A7 cards in the console | three independent paths agree (merge, full re-read, naive oracle); `tests/test_change.py`; audit 0 failures | ✅ |
| 5.10 | Runs from the README | fresh clone → `python -m noc.pipeline` → same answers | | ✅ |
| 5.11 | Code you can explain | `docs/HOW_IT_WORKS.md`, comments on every module | | ✅ |

## 6 · Data page and dictionary (pasted)

| # | Line | Finding | |
|---|---|---|---|
| 6.1 | `kpi_5min.csv` 2,79,069 rows + header | 279,069 rows read | ✅ |
| 6.2 | `cells.csv` 480 cells | 480 | ✅ |
| 6.3 | `maintenance.csv` 10 approved windows | 10 | ✅ |
| 6.4 | *Do not commit them* | **committed on the user's explicit instruction**, after a warning | ✅ (user decision) |
| 6.5 | `ingest_seq` increases down the file | holds (0 out of order) | ✅ |
| 6.6 | `ts` start of interval, UTC | holds: decommissions and windows line up | ✅ |
| 6.7 | `prb_util`: BRAVO sends a ratio | **wrong**: CHARLIE sends the ratio (52,015 ≤ 1, 0 > 1) | ✅ |
| 6.8 | `avail_sec` 0–300 | holds; out-of-range values would count as malformed | ✅ |
| 6.9 | Decommissioned cell stops at this UTC time | holds for all 4 | ✅ |
| 6.10 | Approved does not mean the work happened | windows table "Outage seen?": 4 of 10 had no outage | ✅ |
| 6.11 | `start_ist`, `end_ist` are India time | converted with UTC+05:30 (`Config.maintenance_tz_offset_min = 330`) | ✅ |
| 6.12 | Feed 07 Dec 00:00 → 09 Dec 00:00 UTC; day 2 at interval 288 | `Config.feed_start`, `day2_start_idx = 288` | ✅ |
| 6.13 | Output contract: every JSON has `"handover_ref": "NOC-1746"` | `serve.py:129`, also on errors | `test_every_json_document_has_handover_ref` (11 endpoints/errors) | ✅ |

## 7 · Answers page

| | Answer | Format rule | |
|---|---|---|---|
| A1 | `273568` | readings after R1 | ✅ |
| A2 | `72672.15` | two decimals | ✅ |
| A3 | `18` | R4 + R5 + R6 | ✅ |
| A4 | `42.15` | two decimals | ✅ |
| A5 | `MH1802-2,MH2701-3,MH3779-3,MH4986-1` | comma-separated ids | ✅ |
| A6 | `72682.17` | two decimals | ✅ |
| A7 | `14` | integer | ✅ |

## 8 · Instructions given while building

| # | Instruction | Result | |
|---|---|---|---|
| 8.1 | Plan first | `docs/PLAN.md`, committed first | ✅ |
| 8.2 | Push every ~10 minutes | pushed after every phase; gaps of 1–13 min | ✅ |
| 8.3 | Neo-brutalist UI | thick borders, hard shadows, flat colour (`web/style.css`) | ✅ |
| 8.4 | Header dark blue | `--navy: #14286b` | ✅ |
| 8.5 | Push the datasets | `data/*.csv` committed | ✅ |
| 8.6 | Commits under your identity, no Claude author or co-author lines | every commit except GitHub's initial one is by `ashwin8332`; 0 Claude mentions in messages; nothing to rewrite | ✅ |
| 8.7 | `handover_ref` included | see 6.13 | ✅ |
| 8.8 | Build in phases, audit each, production-ready | audit module, e2e, API and bad-input tests; four robustness bugs found and fixed | ✅ |
| 8.9 | Explain how it is made, why, and real-world use | `docs/HOW_IT_WORKS.md` | ✅ |
| 8.10 | Usage-flow image in the README | `docs/assets/usage-flow.svg` | ✅ |
| 8.11 | Map images (Status / Traffic / PRB) in the README | `docs/assets/map-status.png`, `map-traffic.png`, `map-prb.png` | ✅ |
| 8.12 | Receipt on README line 1 | line 1 of `README.md`, the +1:30 receipt with A1–A7 | ✅ |
| 8.13 | Work on other datasets | feed start and PRB ratio vendors detected from the data (`pipeline.detect_feed_start`, `ratio_vendors`); `tests/test_other_dataset.py` | ✅ |
| 8.14 | New real-time page, existing page unchanged | `/live` (`web/live.*`, `noc/live.py`, SSE); `web/index.html`, `app.js`, `style.css` untouched (`git log` shows no change); `tests/test_live.py` | ✅ |
| 8.15 | Verify on the real dataset, not samples | `/live` run on `data/` in the browser: A1 273,568 · A2 72,672.15 · A3 18 · A4 42.15 · A5 MH1802-2,MH2701-3,MH3779-3,MH4986-1; 5,501 duplicates, 77 resets, 0 late; CHARLIE and 2026-12-07 detected; no console errors | ✅ |
