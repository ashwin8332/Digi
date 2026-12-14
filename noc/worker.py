"""Worker process: owns a subset of cells and turns raw rows into clean timelines.

Every row of a given cell is routed to the same worker, so per-cell state is
private to one process and needs no locks.

Per cell the worker keeps only a small buffer of *pending* intervals (at most
~2 hours' worth, because of R2). When the reader's watermark passes an interval,
the interval can no longer change, so it is *finalised*: duplicates are already
resolved (R1), traffic is computed from the running counter in time order (R3),
raw PRB is stored (R7 scaling happens once the vendor units are known) and the reading is written into a fixed 576-slot timeline.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field

MISSING = -1

# Column positions in kpi_5min.csv
SEQ, TS, CELL, BYTES, PRB, RRC, DROPS, ATTEMPTS, AVAIL = range(9)


@dataclass(frozen=True, slots=True)
class Reading:
    seq: int
    ts: str
    cell: str
    bytes: int
    prb: float | None
    users: int
    drops: int
    attempts: int
    avail: int


@dataclass
class CellState:
    n: int
    vendor: str
    decom_idx: int | None
    pending: dict[int, Reading] = field(default_factory=dict)
    last_bytes: int | None = None
    avail: list[int] = field(init=False)
    traffic: list[int] = field(init=False)
    prb: list[float] = field(init=False)
    users: list[int] = field(init=False)
    drops: list[int] = field(init=False)
    attempts: list[int] = field(init=False)
    seq: list[int] = field(init=False)       # winning ingest_seq per slot (R1), kept for late rows
    bytes: list[int] = field(init=False)     # raw counter per slot, so R3 can be redone

    def __post_init__(self) -> None:
        self.avail = [MISSING] * self.n
        self.traffic = [MISSING] * self.n
        self.prb = [-1.0] * self.n
        self.users = [MISSING] * self.n
        self.drops = [MISSING] * self.n
        self.attempts = [MISSING] * self.n
        self.seq = [MISSING] * self.n
        self.bytes = [MISSING] * self.n


@dataclass
class Stats:
    rows: int = 0
    duplicates_dropped: int = 0      # R1 losers
    too_late: int = 0                # broke R2: arrived after its interval was final
    out_of_range: int = 0            # timestamp outside the 48 h feed
    after_decommission: int = 0
    unknown_cell: int = 0
    malformed: int = 0               # wrong field count, non-numeric or out-of-range values
    clean: int = 0                  # A1
    traffic_bytes: int = 0           # A2
    prb_sum: float = 0.0             # A4, filled in by the pipeline once units are known
    prb_n: int = 0
    resets: int = 0


class CellProcessor:
    """Pure, process-agnostic logic. The worker loop below just feeds it."""

    def __init__(self, cell_meta: dict[str, tuple[str, int | None]], n_intervals: int,
                 feed_start_epoch: int, interval_sec: int, track_down_at: int | None = None) -> None:
        self.n = n_intervals
        self.start = feed_start_epoch
        self.step = interval_sec
        self.meta = cell_meta
        self.cells: dict[str, CellState] = {}
        self.stats = Stats()
        self.final_upto = -1  # every interval <= this is final for all cells here
        self._ts_cache: dict[str, int] = {}
        # Raw PRB per vendor: [sum, count, max]. The max tells a 0-1 ratio vendor apart.
        self.prb_vendor: dict[str, list[float]] = {}
        # Live mode only: what changed since the last progress message.
        self.track_down_at = track_down_at
        self.d_traffic: dict[int, int] = {}
        self.d_down: list[tuple[str, int]] = []

    # -- parsing -----------------------------------------------------------
    def ts_index(self, ts: str) -> int:
        idx = self._ts_cache.get(ts)
        if idx is None:
            from .reference import parse_utc  # local import keeps workers light
            idx = (int(parse_utc(ts).timestamp()) - self.start) // self.step
            self._ts_cache[ts] = idx
        return idx

    def state(self, cell: str) -> CellState | None:
        st = self.cells.get(cell)
        if st is None:
            meta = self.meta.get(cell)
            if meta is None:
                return None
            st = CellState(self.n, meta[0], meta[1])
            self.cells[cell] = st
        return st

    # -- ingest ------------------------------------------------------------
    @staticmethod
    def parse(line: str) -> Reading | None:
        """Validate and convert one CSV line. None means the line is malformed.

        Validating here, before R1, matters: a broken row must never win a
        duplicate contest against a good one just because its ingest_seq is higher.
        """
        f = line.rstrip("\r\n").split(",")
        if len(f) != 9:
            return None
        try:
            r = Reading(
                seq=int(f[SEQ]), ts=f[TS], cell=f[CELL], bytes=int(f[BYTES]),
                prb=float(f[PRB]) if f[PRB] else None,
                users=int(f[RRC]) if f[RRC] else MISSING,
                drops=int(f[DROPS]) if f[DROPS] else MISSING,
                attempts=int(f[ATTEMPTS]) if f[ATTEMPTS] else MISSING,
                avail=int(f[AVAIL]),
            )
        except ValueError:
            return None
        if r.bytes < 0 or not 0 <= r.avail <= 300:
            return None
        return r

    def add_line(self, line: str) -> None:
        s = self.stats
        s.rows += 1
        r = self.parse(line)
        if r is None:
            s.malformed += 1
            return
        st = self.state(r.cell)
        if st is None:
            s.unknown_cell += 1
            return
        try:
            idx = self.ts_index(r.ts)
        except ValueError:
            s.malformed += 1
            return
        if not 0 <= idx < self.n:
            s.out_of_range += 1
            return
        if st.decom_idx is not None and idx >= st.decom_idx:
            s.after_decommission += 1
            return
        if idx <= self.final_upto:
            s.too_late += 1
            return
        prev = st.pending.get(idx)
        if prev is None:
            st.pending[idx] = r
        else:
            s.duplicates_dropped += 1          # R1: highest ingest_seq wins
            if r.seq > prev.seq:
                st.pending[idx] = r

    # -- finalise ----------------------------------------------------------
    def advance(self, watermark_idx: int) -> None:
        """Finalise every pending interval <= watermark_idx, in time order."""
        if watermark_idx <= self.final_upto:
            return
        for st in self.cells.values():
            if not st.pending:
                continue
            ready = sorted(i for i in st.pending if i <= watermark_idx)
            for idx in ready:
                self._finalise(st, idx, st.pending.pop(idx))
        self.final_upto = watermark_idx

    def _finalise(self, st: CellState, idx: int, r: Reading) -> None:
        s = self.stats
        s.clean += 1
        b = r.bytes
        if st.last_bytes is None:
            vol = 0                                  # R3: first reading counts as zero
        elif b >= st.last_bytes:
            vol = b - st.last_bytes
        else:
            vol = b                                  # R3: counter restarted
            s.resets += 1
        st.last_bytes = b
        st.seq[idx] = r.seq
        st.bytes[idx] = b
        st.traffic[idx] = vol
        s.traffic_bytes += vol

        if r.prb is not None:                        # R7: empty values left out
            st.prb[idx] = r.prb
            s.prb_n += 1
            v = self.prb_vendor.get(st.vendor)
            if v is None:
                v = self.prb_vendor[st.vendor] = [0.0, 0, r.prb]
            v[0] += r.prb
            v[1] += 1
            if r.prb > v[2]:
                v[2] = r.prb
        if self.track_down_at is not None:
            self.d_traffic[idx] = self.d_traffic.get(idx, 0) + vol
            if r.avail <= self.track_down_at:
                self.d_down.append((r.cell, idx))
        st.avail[idx] = r.avail
        st.users[idx] = r.users
        st.drops[idx] = r.drops
        st.attempts[idx] = r.attempts

    def result(self) -> dict:
        self.advance(self.n)  # end of stream: everything left is final
        return {
            "stats": self.stats.__dict__,
            "prb_vendor": self.prb_vendor,
            "cells": {
                cid: {"avail": st.avail, "traffic": st.traffic, "prb": st.prb,
                      "users": st.users, "drops": st.drops, "attempts": st.attempts,
                      "seq": st.seq, "bytes": st.bytes}
                for cid, st in self.cells.items()
            },
        }


    def take_progress(self) -> dict:
        """Live mode: counters so far plus what was finalised since the last call."""
        msg = {"stats": dict(self.stats.__dict__), "final_upto": self.final_upto,
               "traffic": self.d_traffic, "down": self.d_down}
        self.d_traffic, self.d_down = {}, []
        return msg


PROGRESS_EVERY_SEC = 0.25


def worker_main(in_q, out_q, cell_meta, n_intervals, feed_start_epoch, interval_sec,
                wid: int = 0, live_down_at: int | None = None) -> None:
    """Process entry point. Messages in: (watermark_idx, [lines]) or None to stop.

    Messages out: ("result", wid, result) once at the end and, in live mode only,
    ("progress", wid, snapshot) about four times a second.
    """
    proc = CellProcessor(cell_meta, n_intervals, feed_start_epoch, interval_sec, live_down_at)
    live = live_down_at is not None
    last = time.monotonic()
    while True:
        msg = in_q.get()
        if msg is None:
            break
        watermark, lines = msg
        for line in lines:
            proc.add_line(line)
        proc.advance(watermark)
        if live and time.monotonic() - last >= PROGRESS_EVERY_SEC:
            out_q.put(("progress", wid, proc.take_progress()))
            last = time.monotonic()
    res = proc.result()
    if live:
        out_q.put(("progress", wid, proc.take_progress()))
    out_q.put(("result", wid, res))
