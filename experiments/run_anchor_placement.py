# Runs the anchor placement experiment and writes per-query replay costs and the anchor points of every policy.
from __future__ import annotations

import argparse
from pathlib import Path

from sargraph.csvio import write_csv
from sargraph.runners import run_anchor_placement


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare five partition-local anchor placement policies.")
    parser.add_argument("--out-dir", type=Path, default=Path("outputs/runs"), help="directory for the output csv files")
    args = parser.parse_args()
    args.out_dir.mkdir(parents=True, exist_ok=True)

    detail_rows, anchor_rows = run_anchor_placement()
    write_csv(args.out_dir / "anchor_placement_runs.csv", detail_rows)
    write_csv(args.out_dir / "anchor_points.csv", anchor_rows)
    print(f"wrote {args.out_dir / 'anchor_placement_runs.csv'} ({len(detail_rows)} rows)")
    print(f"wrote {args.out_dir / 'anchor_points.csv'} ({len(anchor_rows)} rows)")


if __name__ == "__main__":
    main()
