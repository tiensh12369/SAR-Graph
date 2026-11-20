# CSV helpers shared by the experiment and analysis scripts.
from __future__ import annotations

import csv
from pathlib import Path
from typing import Dict, List


def write_csv(path: Path, rows: List[Dict]) -> None:
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def read_csv(path: Path) -> List[Dict]:
    with open(path, encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))
