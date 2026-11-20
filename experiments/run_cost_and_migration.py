# Repeats the workload-cost and online-migration measurements (warm-up runs, then measured runs) and writes per-run rows.
from __future__ import annotations

import argparse
import json
import os
import platform
import time
from pathlib import Path
from typing import Dict, List

from sargraph.csvio import write_csv
from sargraph.runners import build_environment, run_migration_interval, run_query_costs

NUM_WORKERS = 8
NUM_PARTITIONS = 24
BLOCK_SIZE = 50
MIGRATION_INTERVALS = [1, 3, 5, 10, 999]
NUM_BATCHES = 10
BATCH_EVENTS = 2500


def environment_info(repeat: int, warmup: int) -> Dict:
    cpu = platform.processor()
    try:
        import winreg
        with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0") as k:
            cpu = winreg.QueryValueEx(k, "ProcessorNameString")[0].strip()
    except Exception:
        pass
    return {
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "python": f"{platform.python_implementation()} {platform.python_version()}",
        "platform": platform.platform(),
        "cpu": cpu,
        "logical_cpus": os.cpu_count(),
        "warmup_runs": warmup,
        "measured_runs": repeat,
        "timer": "time.perf_counter",
    }


def measure(out_dir: Path, repeat: int, warmup: int) -> None:
    network_runs: List[Dict] = []
    build_runs: List[Dict] = []
    migration_runs: List[Dict] = []
    online_runs: List[Dict] = []
    for i in range(warmup + repeat):
        measured = i >= warmup
        tag = i - warmup + 1
        _, workers, _, directory, build_stats = build_environment(NUM_WORKERS, NUM_PARTITIONS, BLOCK_SIZE)
        query_rows = run_query_costs(workers, directory, NUM_WORKERS)
        for interval in MIGRATION_INTERVALS:
            summary, _, _, qrows = run_migration_interval(interval, NUM_BATCHES, BATCH_EVENTS, NUM_WORKERS, NUM_PARTITIONS, BLOCK_SIZE)
            if measured:
                migration_runs.append({"run": tag, **summary})
                online_runs.extend({"run": tag, **r} for r in qrows)
        if measured:
            build_runs.append({"run": tag, **build_stats})
            network_runs.extend({"run": tag, **r} for r in query_rows)
        print(f"run {i + 1}/{warmup + repeat} {'measured' if measured else 'warm-up'} done", flush=True)
    write_csv(out_dir / "workload_cost_runs.csv", network_runs)
    write_csv(out_dir / "build_runs.csv", build_runs)
    write_csv(out_dir / "migration_runs.csv", migration_runs)
    write_csv(out_dir / "online_query_runs.csv", online_runs)
    with open(out_dir / "environment.json", "w", encoding="utf-8") as f:
        json.dump(environment_info(repeat, warmup), f, indent=2)


def main() -> None:
    parser = argparse.ArgumentParser(description="Repeated timing of the workload-cost and online-migration experiments.")
    parser.add_argument("--out-dir", type=Path, default=Path("outputs/runs"), help="directory for the per-run csv files")
    parser.add_argument("--repeat", type=int, default=10, help="number of measured runs (at least 2 for run-to-run statistics)")
    parser.add_argument("--warmup", type=int, default=1, help="number of discarded warm-up runs")
    args = parser.parse_args()
    if args.repeat < 2:
        parser.error("--repeat must be at least 2: quartiles and standard deviation need two or more runs")
    args.out_dir.mkdir(parents=True, exist_ok=True)
    measure(args.out_dir, args.repeat, args.warmup)
    print(f"wrote per-run files to {args.out_dir}")


if __name__ == "__main__":
    main()
