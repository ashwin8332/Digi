"""Every rule knob in one place.

The rules on the brief (R1-R7) map to fields here. The change request is handled
by changing a field (or passing a CLI flag) and re-running, never by editing code
paths, so the "before" and "after" numbers come from the same pipeline.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone

UTC = timezone.utc
IST = timezone(timedelta(hours=5, minutes=30))


@dataclass(frozen=True)
class Config:
    # Feed shape. feed_start=None means "detect it from the first rows of the
    # feed" (see pipeline.detect_feed_start), so other datasets work unchanged.
    feed_start: datetime | None = None
    interval_sec: int = 300
    n_intervals: int = 576            # 48 h of 5-minute slots
    day2_start_idx: int = 288

    # R2: a row arrives at most this long after its interval starts.
    max_lateness_sec: int = 2 * 3600

    # R3
    bytes_per_gb: int = 1_000_000_000

    # R4: a cell is down when avail_sec <= this value (brief: only when it is 0).
    down_max_avail_sec: int = 0

    # R5: minimum consecutive down intervals for one cell to be an incident.
    min_down_run: int = 2

    # R7: vendors whose prb_util arrives as a 0-1 ratio and must be scaled to %.
    # The dictionary says BRAVO; the data shows CHARLIE (see README). None means
    # "trust the data": a vendor whose values never exceed 1 is sending a ratio.
    prb_ratio_vendors: tuple[str, ...] | None = None

    # Maintenance window timezone (dictionary: India time).
    maintenance_tz_offset_min: int = 330

    # Drop readings at or after a cell's decommission time.
    drop_after_decommission: bool = True

    # Sleeping-cell detection (our own method, see noc/detect.py).
    sleep_min_run: int = 12                 # 1 hour of consecutive "asleep" slots
    sleep_idle_bytes: int = 1_000_000       # at most 1 MB in 5 min counts as idle
    sleep_baseline_min_bytes: int = 50_000_000  # day-1 same slot must have >= 50 MB
    sleep_baseline_ratio: float = 0.02      # and day-2 must be < 2% of day-1

    extra: dict = field(default_factory=dict)

    @property
    def lateness_intervals(self) -> int:
        return self.max_lateness_sec // self.interval_sec

    def to_dict(self) -> dict:
        d = asdict(self)
        d["feed_start"] = self.feed_start.isoformat() if self.feed_start else None
        if self.prb_ratio_vendors is not None:
            d["prb_ratio_vendors"] = list(self.prb_ratio_vendors)
        return d
