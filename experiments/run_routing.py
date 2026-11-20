# Runs the routing experiment and writes one row per query and method to routing_runs.csv.
from __future__ import annotations

import argparse
from pathlib import Path

from sargraph.csvio import write_csv
from sargraph.runners import run_routing


def main() -> None:
    parser = argparse.ArgumentParser(description="Selectivity-aware routing versus log-scan baselines on six query types.")
    parser.add_argument("--out-dir", type=Path, default=Path("outputs/runs"), help="directory for routing_runs.csv")
    args = parser.parse_args()
    args.out_dir.mkdir(parents=True, exist_ok=True)

    rows = run_routing()
    out_path = args.out_dir / "routing_runs.csv"
    write_csv(out_path, rows)

    print(f"wrote {out_path} ({len(rows)} rows)")
    print("query_id, query_type, method, chosen_strategy, examined, scanned_events, equivalent")
    for r in rows:
        print(r["query_id"], r["query_type"], r["method"], r["chosen_strategy"], r["routing_examined_units"], r["scanned_events"], r["equivalent_to_rr_full"])


if __name__ == "__main__":
    main()
