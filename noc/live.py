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
            "worker_state": [{"id": i, "sent": self.sent[i],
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


# ---------------------------------------------------------------------------
# Datasets and the background live run (used by serve.py)
# ---------------------------------------------------------------------------
import json  # noqa: E402
import re  # noqa: E402
import threading  # noqa: E402
import time  # noqa: E402
import traceback  # noqa: E402

FILES = ("kpi_5min.csv", "cells.csv", "maintenance.csv")
NAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,40}$")
MAX_UPLOAD = 600 * 1024 * 1024      # bytes per file


class Datasets:
    """`data/` is the dataset called "default"; every `datasets/<name>/` is another one."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.extra = root / "datasets"

    def folder(self, name: str) -> Path:
        if name == "default":
            return self.root / "data"
        if not NAME_RE.match(name):
            raise KeyError(name)
        return self.extra / name

    def describe(self, name: str) -> dict:
        d = self.folder(name)
        files = {f: (d / f).stat().st_size if (d / f).is_file() else None for f in FILES}
        return {"name": name, "files": files, "ready": all(v is not None for v in files.values())}

    def list(self) -> list[dict]:
        names = ["default"]
        if self.extra.is_dir():
            names += sorted(p.name for p in self.extra.iterdir() if p.is_dir() and NAME_RE.match(p.name))
        return [self.describe(n) for n in names]

    def save(self, name: str, fname: str, stream, length: int) -> dict:
        """Stream an uploaded file to disk without holding it in memory."""
        if name == "default" or not NAME_RE.match(name):
            raise ValueError("dataset name must be 1-40 letters, digits, '-' or '_' (not 'default')")
        if fname not in FILES:
            raise ValueError(f"file must be one of {', '.join(FILES)}")
        if not 0 < length <= MAX_UPLOAD:
            raise ValueError(f"file must be between 1 byte and {MAX_UPLOAD // 2**20} MB")
        d = self.folder(name)
        d.mkdir(parents=True, exist_ok=True)
        tmp = d / (fname + ".part")
        left = length
        with open(tmp, "wb") as fh:
            while left:
                chunk = stream.read(min(1 << 20, left))
                if not chunk:
                    break
                fh.write(chunk)
                left -= len(chunk)
        if left:
            tmp.unlink(missing_ok=True)
            raise ValueError("upload ended early")
        tmp.replace(d / fname)
        return self.describe(name)


class LiveRunner:
    """Runs one pipeline at a time in a background thread and publishes snapshots."""

    def __init__(self, root: Path, out_dir: Path) -> None:
        self.datasets = Datasets(root)
        self.out = out_dir
        self.cond = threading.Condition()
        self.seq = 0
        self.state: dict = {"phase": "idle"}
        self.thread: threading.Thread | None = None

    def _publish(self, state: dict) -> None:
        with self.cond:
            self.seq += 1
            self.state = {**state, "seq": self.seq}
            self.cond.notify_all()

    def busy(self) -> bool:
        return self.thread is not None and self.thread.is_alive()

    def start(self, dataset: str, workers: int = 4, pace: int | None = None) -> dict:
        if self.busy():
            raise RuntimeError("a run is already in progress")
        info = self.datasets.describe(dataset)          # KeyError for a bad name
        if not info["ready"]:
            missing = [f for f, v in info["files"].items() if v is None]
            raise ValueError(f"dataset '{dataset}' is missing {', '.join(missing)}")
        workers = max(1, min(int(workers), 8))
        pace = int(pace) if pace else None
        if pace is not None and pace < 100:
            raise ValueError("pace must be at least 100 rows/s")
        job = {"dataset": dataset, "workers": workers, "pace": pace}
        self._publish({"phase": "starting", **job})
        self.thread = threading.Thread(target=self._run, args=(job,), daemon=True)
        self.thread.start()
        return job

    def _run(self, job: dict) -> None:
        from .pipeline import run   # import here: pipeline imports this module
        d = self.datasets.folder(job["dataset"])
        try:
            report = run(d / "kpi_5min.csv", d / "cells.csv", d / "maintenance.csv", Config(),
                         workers=job["workers"], pace=job["pace"],
                         progress=lambda snap: self._publish({**snap, **job}))
            timeline = report.pop("timeline")
            # Same layout as a normal run, so the full console can open it:
            #   python -m noc.serve --out out/datasets/<name> --port 8001
            dest = self.out / "datasets" / job["dataset"] / "baseline"
            dest.mkdir(parents=True, exist_ok=True)
            (dest / "report.json").write_text(json.dumps(report, indent=1), encoding="utf-8")
            (dest / "timeline.json").write_text(json.dumps(timeline, separators=(",", ":")),
                                                encoding="utf-8")
            last = self.state
            self._publish({**{k: last[k] for k in last if k != "seq"}, **job, "phase": "done",
                           "answers": report["answers"], "incidents": report["incidents"],
                           "sleeping": report["sleeping"], "prb_units": report.get("prb_units"),
                           "config": report["config"], "metrics": report["metrics"],
                           "stats": report["stats"], "saved_to": str(dest.relative_to(self.out.parent))})
        except BaseException as exc:   # SystemExit from a bad header too
            traceback.print_exc()
            self._publish({"phase": "error", **job, "error": str(exc) or type(exc).__name__})

    def wait(self, after: int, timeout: float = 15.0) -> dict | None:
        """Block until a snapshot newer than `after` exists; None on timeout."""
        deadline = time.monotonic() + timeout
        with self.cond:
            while self.seq <= after:
                left = deadline - time.monotonic()
                if left <= 0:
                    return None
                self.cond.wait(left)
            return self.state
