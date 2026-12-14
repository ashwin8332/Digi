"""Detection on the clean per-cell timelines: incidents and sleeping cells.

Works on the compact timelines the workers produce (480 cells x 576 slots), not
on raw rows, so it runs in the main process after the stream has finished.
"""
from __future__ import annotations

from datetime import datetime, timedelta

from .config import Config
from .reference import Cell, Window
from .worker import MISSING

# Status codes used in the heatmap
ST_MISSING, ST_UP, ST_PARTIAL, ST_DOWN, ST_DECOM = 0, 1, 2, 3, 4


def slot_time(cfg: Config, idx: int) -> datetime:
    return cfg.feed_start + timedelta(seconds=idx * cfg.interval_sec)


def iso(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------- incidents
def is_down(avail: int, cfg: Config) -> bool:
    """R4: down only when we have a reading and avail_sec is 0. Missing is not down."""
    return avail != MISSING and avail <= cfg.down_max_avail_sec


def down_runs(avail: list[int], cfg: Config) -> list[tuple[int, int]]:
    """R5 (per cell): runs of >= min_down_run consecutive down slots, as [start, end)."""
    runs, start = [], None
    for i, a in enumerate(avail + [MISSING]):          # sentinel closes a trailing run
        if is_down(a, cfg):
            if start is None:
                start = i
        elif start is not None:
            if i - start >= cfg.min_down_run:
                runs.append((start, i))
            start = None
    return runs


def find_incidents(timelines: dict[str, dict], cells: dict[str, Cell],
                   windows: list[Window], cfg: Config) -> list[dict]:
    by_site: dict[str, list[tuple[int, int, str]]] = {}
    for cid, tl in timelines.items():
        for s, e in down_runs(tl["avail"], cfg):
            by_site.setdefault(cells[cid].site_id, []).append((s, e, cid))

    site_windows: dict[str, list[Window]] = {}
    for w in windows:
        site_windows.setdefault(w.site_id, []).append(w)

    incidents = []
    for site, runs in by_site.items():
        runs.sort()
        groups: list[list[tuple[int, int, str]]] = []
        end = -1
        for r in runs:
            if groups and r[0] < end:                     # R5: overlaps -> same incident
                groups[-1].append(r)
                end = max(end, r[1])
            else:
                groups.append([r])
                end = r[1]
        for g in groups:
            s, e = min(r[0] for r in g), max(r[1] for r in g)
            t0, t1 = slot_time(cfg, s), slot_time(cfg, e)
            win = next((w for w in site_windows.get(site, [])
                        if w.start <= t0 and t1 <= w.end), None)   # R6: fully inside
            touching = [w.ticket for w in site_windows.get(site, [])
                        if w.start < t1 and t0 < w.end]
            incidents.append({
                "site_id": site,
                "start": iso(t0), "end": iso(t1),
                "start_idx": s, "end_idx": e,
                "minutes": (e - s) * cfg.interval_sec // 60,
                "cells": sorted({r[2] for r in g}),
                "cell_runs": [{"cell_id": c, "start": iso(slot_time(cfg, a)),
                               "end": iso(slot_time(cfg, b))} for a, b, c in sorted(g, key=lambda x: x[2])],
                "vendor": cells[g[0][2]].vendor,
                "cluster": cells[g[0][2]].cluster,
                "planned": win is not None,
                "ticket": win.ticket if win else None,
                "activity": win.activity if win else None,
                "overlapping_tickets": touching,
            })
    incidents.sort(key=lambda x: (x["start_idx"], x["site_id"]))
    for n, inc in enumerate(incidents, 1):
        inc["id"] = f"INC-{n:03d}"
    return incidents


# ---------------------------------------------------------- sleeping cells
def asleep_slots(tl: dict, cfg: Config) -> list[bool]:
    """Day-2 slot i is 'asleep' when the cell reports itself available, carries
    (almost) nothing, and the same slot on day 1 carried real traffic.

    Comparing a cell with *itself* at the same time of day means a cell that is
    quiet at night every night is never flagged.
    """
    n, d = cfg.n_intervals, cfg.day2_start_idx
    traffic, avail = tl["traffic"], tl["avail"]
    flags = [False] * n
    for i in range(d, n):
        j = i - d
        today, base = traffic[i], traffic[j]
        if today == MISSING or base == MISSING or avail[i] in (MISSING, 0):
            continue
        if (base >= cfg.sleep_baseline_min_bytes and today <= cfg.sleep_idle_bytes
                and today < cfg.sleep_baseline_ratio * base):
            flags[i] = True
    return flags


def longest_run(flags: list[bool], traffic: list[int]) -> tuple[int, int]:
    """Longest stretch of asleep slots; a missing reading neither breaks nor extends it."""
    best = (0, 0)
    start, last = None, None
    for i, f in enumerate(flags + [False]):
        missing = i < len(traffic) and traffic[i] == MISSING
        if f:
            if start is None:
                start = i
            last = i
        elif missing and start is not None:
            continue
        elif start is not None:
            if last + 1 - start > best[1] - best[0]:
                best = (start, last + 1)
            start = None
    return best


def hourly(values: list[int | float], lo: int, hi: int, per: int = 12,
           agg: str = "sum") -> list[float | None]:
    out = []
    for h in range(lo, hi, per):
        chunk = [v for v in values[h:h + per] if v != MISSING and v != -1.0]
        if not chunk:
            out.append(None)
        elif agg == "sum":
            out.append(sum(chunk))
        else:
            out.append(round(sum(chunk) / len(chunk), 2))
    return out


def find_sleeping(timelines: dict[str, dict], cells: dict[str, Cell], cfg: Config) -> list[dict]:
    d = cfg.day2_start_idx
    out = []
    for cid, tl in timelines.items():
        if cells[cid].status != "active":
            continue
        flags = asleep_slots(tl, cfg)
        s, e = longest_run(flags, tl["traffic"])
        if e - s < cfg.sleep_min_run:
            continue
        span = range(s, e)
        today = sum(tl["traffic"][i] for i in span if tl["traffic"][i] != MISSING)
        base = sum(tl["traffic"][i - d] for i in span if tl["traffic"][i - d] != MISSING)
        avail = [tl["avail"][i] for i in span if tl["avail"][i] != MISSING]
        users_today = [tl["users"][i] for i in span if tl["users"][i] != MISSING]
        users_base = [tl["users"][i - d] for i in span if tl["users"][i - d] != MISSING]
        c = cells[cid]
        out.append({
            "cell_id": cid, "site_id": c.site_id, "vendor": c.vendor, "cluster": c.cluster,
            "band_mhz": c.band_mhz,
            "start": iso(slot_time(cfg, s)), "end": iso(slot_time(cfg, e)),
            "start_idx": s, "end_idx": e, "minutes": (e - s) * cfg.interval_sec // 60,
            "evidence": {
                "asleep_slots": sum(flags),
                "traffic_mb_day2": round(today / 1e6, 2),
                "traffic_mb_day1_same_slots": round(base / 1e6, 2),
                "avg_avail_sec": round(sum(avail) / len(avail), 1) if avail else None,
                "avg_users_day2": round(sum(users_today) / len(users_today), 2) if users_today else None,
                "avg_users_day1": round(sum(users_base) / len(users_base), 2) if users_base else None,
                "hourly_gb_day1": [None if v is None else round(v / 1e9, 3)
                                   for v in hourly(tl["traffic"], 0, d)],
                "hourly_gb_day2": [None if v is None else round(v / 1e9, 3)
                                   for v in hourly(tl["traffic"], d, cfg.n_intervals)],
            },
        })
    out.sort(key=lambda x: (-x["minutes"], x["cell_id"]))
    return out


# --------------------------------------------------------------- the report
def status_code(avail: int, idx: int, cell: Cell, cfg: Config) -> int:
    if cell.decommissioned_at is not None and slot_time(cfg, idx) >= cell.decommissioned_at:
        return ST_DECOM
    if avail == MISSING:
        return ST_MISSING
    if is_down(avail, cfg):
        return ST_DOWN
    return ST_UP if avail >= 300 else ST_PARTIAL


def build_report(timelines: dict[str, dict], stats: dict, cells: dict[str, Cell],
                 windows: list[Window], cfg: Config) -> dict:
    incidents = find_incidents(timelines, cells, windows, cfg)
    sleeping = find_sleeping(timelines, cells, cfg)
    unplanned = [i for i in incidents if not i["planned"]]

    order = sorted(cells, key=lambda c: (cells[c].cluster, cells[c].site_id, c))
    n = cfg.n_intervals
    network = [0] * n
    for tl in timelines.values():
        for i, v in enumerate(tl["traffic"]):
            if v != MISSING:
                network[i] += v

    timeline = {
        "feed_start": iso(cfg.feed_start),
        "interval_sec": cfg.interval_sec,
        "cells": [{"id": c, "site": cells[c].site_id, "vendor": cells[c].vendor,
                   "cluster": cells[c].cluster, "status": cells[c].status} for c in order],
        "status": [[status_code(a, i, cells[c], cfg)
                    for i, a in enumerate(timelines.get(c, {}).get("avail", [MISSING] * n))]
                   for c in order],
        "traffic_mb": [[-1 if v == MISSING else round(v / 1e6)
                        for v in timelines.get(c, {}).get("traffic", [MISSING] * n)]
                       for c in order],
        "prb": [[-1 if v < 0 else round(v) for v in timelines.get(c, {}).get("prb", [-1.0] * n)]
                for c in order],
        "users": [timelines.get(c, {}).get("users", [MISSING] * n) for c in order],
    }

    prb_mean = stats["prb_sum"] / stats["prb_n"] if stats["prb_n"] else 0.0
    answers = {
        "A1_clean_readings": int(stats["clean"]),
        "A2_total_traffic_gb": round(stats["traffic_bytes"] / cfg.bytes_per_gb, 2),
        "A3_unplanned_incidents": len(unplanned),
        "A4_mean_prb_pct": round(prb_mean, 2),
        "A5_sleeping_cells": ",".join(s["cell_id"] for s in sorted(sleeping, key=lambda s: s["cell_id"])),
    }
    return {
        "answers": answers,
        "stats": {k: (round(v, 4) if isinstance(v, float) else int(v)) for k, v in stats.items()},
        "incidents": incidents,
        "sleeping": sleeping,
        "windows": [{"ticket": w.ticket, "site_id": w.site_id, "activity": w.activity,
                     "start": iso(w.start), "end": iso(w.end),
                     "happened": any(i["site_id"] == w.site_id and w.ticket in i["overlapping_tickets"]
                                     for i in incidents)} for w in windows],
        "network_gb": [round(v / 1e9, 3) for v in network],
        "config": cfg.to_dict(),
        "timeline": timeline,
    }
