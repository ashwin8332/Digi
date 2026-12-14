"""Make a second dataset from data/ to prove the pipeline is not tied to one file.

    python -m noc.make_sample                 # -> datasets/march-swapped/

Every date moves from December 2026 to March 2027 (both months have 31 days,
so day and time stay the same) and the PRB units swap: CHARLIE now sends a
percentage and BRAVO a 0-1 ratio. Nothing else changes, so a correct pipeline
must detect the new start date and the new ratio vendor by itself and give the
same five answers as for data/.
"""
from __future__ import annotations

import argparse
import csv
import re
from pathlib import Path

DATE = re.compile(r"2026-12-(\d\d)")


def shift(text: str) -> str:
    return DATE.sub(r"2027-03-\1", text)


def make(src: Path, dest: Path) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    for name in ("cells.csv", "maintenance.csv"):
        (dest / name).write_text(shift((src / name).read_text(encoding="utf-8")), encoding="utf-8")
    with open(src / "cells.csv", encoding="utf-8", newline="") as fh:
        vendor = {r["cell_id"]: r["vendor"] for r in csv.DictReader(fh)}
    with open(src / "kpi_5min.csv", encoding="utf-8", newline="") as fin, \
         open(dest / "kpi_5min.csv", "w", encoding="utf-8", newline="") as fout:
        fout.write(fin.readline())
        for line in fin:                      # streamed, never loaded whole
            f = shift(line).rstrip("\r\n").split(",")
            if len(f) == 9 and f[4]:
                v = vendor.get(f[2])
                if v == "CHARLIE":
                    f[4] = f"{float(f[4]) * 100:.4g}"
                elif v == "BRAVO":
                    f[4] = f"{float(f[4]) / 100:.6g}"
            fout.write(",".join(f) + "\n")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--src", type=Path, default=Path("data"))
    ap.add_argument("--name", default="march-swapped")
    a = ap.parse_args()
    dest = Path("datasets") / a.name
    make(a.src, dest)
    print(f"wrote {dest}/  (run it: python -m noc.pipeline --data {dest} --out out/datasets/{a.name})")


if __name__ == "__main__":
    main()
