"""Live view of a running pipeline, for the /live page.

The pipeline calls `LiveTracker.worker_update` with what each worker finalised
since its last message, and `snapshot` about four times a second. A snapshot is
plain JSON: how far the reader is, what each worker has done, the network
traffic curve built so far and the outages seen so far.

Live outages are a preview: a run of down slots is shown as soon as it is two
slots long. The final incident list (site merging, planned vs unplanned) comes
from detect.py when the stream ends, exactly as for a normal run.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from .config import UTC, Config

COUNTERS = ("rows", "clean", "duplicates_dropped", "too_late", "out_of_range",
            "after_decommission", "unknown_cell", "malformed", "traffic_bytes",
            "resets", "prb_n")
MAX_EVENTS = 60


class LiveTracker:
    def __init__(self, workers: int, cfg: Config, kpi: Path, start_epoch: int) -> None:
        self.cfg = cfg
        self.start_epoch = start_epoch
        self.workers = workers
        self.sent = [0] * workers
        self.worker_stats: list[dict] = [{} for _ in range(workers)]
        self.worker_final = [-1] * workers
        self.bytes_read = 0
        self.bytes_total = os.path.getsize(kpi)
        self.traffic = [0] * cfg.n_intervals
        self.down_slots = [0] * cfg.n_intervals
        self.runs: dict[str, list[int]] = {}      # cell -> [start, last] of current down run
        self.events: list[dict] = []
        self.outages = 0

    def _iso(self, idx: int) -> str | None:
        if idx < 0:
            return None
        t = datetime.fromtimestamp(self.start_epoch, UTC) + timedelta(seconds=idx * self.cfg.interval_sec)
        return t.strftime("%Y-%m-%dT%H:%M:%SZ")

    def worker_update(self, wid: int, body: dict) -> None:
        self.worker_stats[wid] = body["stats"]
        self.worker_final[wid] = body["final_upto"]
        for idx, vol in body["traffic"].items():
            if 0 <= idx < len(self.traffic):
                self.traffic[idx] += vol
        need = self.cfg.min_down_run
        for cell, idx in body["down"]:
            if 0 <= idx < len(self.down_slots):
                self.down_slots[idx] += 1
            run = self.runs.get(cell)
            if run is not None and idx == run[1] + 1:
                run[1] = idx
            else:
                run = self.runs[cell] = [idx, idx]
            if run[1] - run[0] + 1 == need:        # R5: an outage starts to count
                self.outages += 1
                self.events.append({"cell": cell, "site": cell.split("-")[0],
                                    "start": self._iso(run[0]), "start_idx": run[0],
                                    "worker": wid})
                if len(self.events) > MAX_EVENTS:
                    self.events.pop(0)

    def snapshot(self, rows: int, newest_idx: int, seconds: float) -> dict:
        totals = {k: 0 for k in COUNTERS}
        for st in self.worker_stats:
            for k in COUNTERS:
                totals[k] += st.get(k, 0)
        finals = [f for f in self.worker_final]
        return {
            "phase": "streaming",
            "rows": rows,
            "seconds": round(seconds, 2),
            "rows_per_sec": round(rows / seconds) if seconds > 0 else 0,
            "bytes_read": self.bytes_read,
            "bytes_total": self.bytes_total,
            "newest": self._iso(newest_idx),
            "newest_idx": newest_idx,
            "watermark_idx": max(-1, newest_idx - self.cfg.lateness_intervals - 1),
            "final_upto_idx": min(finals) if finals else -1,
            "workers": [{"id": i, "sent": self.sent[i],
                         "processed": self.worker_stats[i].get("rows", 0),
                         "clean": self.worker_stats[i].get("clean", 0),
                         "final_upto_idx": self.worker_final[i]}
                        for i in range(self.workers)],
            "totals": totals,
            "traffic_gb": [round(v / self.cfg.bytes_per_gb, 3) for v in self.traffic],
            "down_slots": self.down_slots,
            "outages_so_far": self.outages,
            "events": self.events[-20:],
        }
