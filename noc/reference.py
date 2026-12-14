"""Small reference files: the cell inventory and the maintenance windows.

These are tiny (480 and 10 rows), so they are loaded whole. Only kpi_5min.csv is
streamed.
"""
from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .config import UTC, Config


@dataclass(frozen=True)
class Cell:
    cell_id: str
    site_id: str
    cluster: str
    vendor: str
    band_mhz: int
    status: str
    decommissioned_at: datetime | None


@dataclass(frozen=True)
class Window:
    ticket: str
    site_id: str
    activity: str
    start: datetime  # UTC
    end: datetime    # UTC


def parse_utc(ts: str) -> datetime:
    """Parse '2026-12-07T00:00:00Z' style timestamps."""
    return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(UTC)


def load_cells(path: Path) -> dict[str, Cell]:
    cells: dict[str, Cell] = {}
    with open(path, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            dec = r.get("decommissioned_at") or ""
            cells[r["cell_id"]] = Cell(
                cell_id=r["cell_id"],
                site_id=r["site_id"],
                cluster=r["cluster"],
                vendor=r["vendor"],
                band_mhz=int(r["band_mhz"]),
                status=r["status"],
                decommissioned_at=parse_utc(dec) if dec else None,
            )
    return cells


def load_windows(path: Path, cfg: Config) -> list[Window]:
    tz = timezone(timedelta(minutes=cfg.maintenance_tz_offset_min))
    out: list[Window] = []
    with open(path, newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            def conv(s: str) -> datetime:
                return datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=tz).astimezone(UTC)

            out.append(Window(r["ticket"], r["site_id"], r["activity"],
                              conv(r["start_ist"]), conv(r["end_ist"])))
    return out
