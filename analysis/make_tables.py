# Builds the summary tables under results/tables from the per-run files under results/runs.
from __future__ import annotations

import argparse
import json
from collections import defaultdict
from pathlib import Path
from typing import Dict, List

from sargraph.anchors import summarize_anchor_rows
from sargraph.csvio import read_csv, write_csv
from sargraph.stats import aggregate, workload_cost_summary

WORKLOAD_QUERIES = 50

NETWORK_MS_FIELDS = ["route_ms", "materialize_ms", "cc_ms", "compute_ms", "total_cost_est_ms"]
BUILD_MS_FIELDS = ["generate_ms", "naive_log_build_ms", "shard_build_ms", "directory_build_ms", "index_build_ms"]
MIGRATION_MS_FIELDS = ["total_update_ms", "total_migration_ms", "total_directory_rebuild_ms", "mean_online_query_ms"]
ONLINE_MS_FIELDS = ["online_query_ms", "reference_full_scan_ms"]

ROUTING_METHODS = ["rr_full_log_scan", "rr_time_ordered_scan", "time_first", "attribute_first", "selectivity_aware"]


def read_runs(path: Path) -> List[List[Dict]]:
    """Read a *_runs.csv back into one row list per run."""
    by_run: Dict[str, List[Dict]] = defaultdict(list)
    for r in read_csv(path):
        by_run[r["run"]].append(r)
    return [by_run[k] for k in sorted(by_run, key=int)]


def routing_summary(rows: List[Dict]) -> List[Dict]:
    """One row per query: candidate counts, chosen direction, and scanned-event reduction against the time-ordered scan."""
    by = {(r["query_id"], r["method"]): r for r in rows}
    out = []
    for qid in sorted({r["query_id"] for r in rows}, key=int):
        rr = by[(qid, "rr_time_ordered_scan")]
        sa = by[(qid, "selectivity_aware")]
        rr_events = int(rr["scanned_events"])
        sa_events = int(sa["scanned_events"])
        out.append({
            "query_id": qid,
            "query_type": sa["query_type"],
            "time_candidates": sa["time_candidate_count"],
            "attribute_candidates": sa["attr_candidate_count"],
            "selectivity_aware_choice": sa["chosen_strategy"].split(":")[1],
            "time_first_examined": by[(qid, "time_first")]["routing_examined_units"],
            "attribute_first_examined": by[(qid, "attribute_first")]["routing_examined_units"],
            "selectivity_aware_examined": sa["routing_examined_units"],
            "rr_time_ordered_scanned_events": rr_events,
            "selectivity_aware_scanned_events": sa_events,
            "event_reduction_vs_rr_time_ordered_pct": round(100 * (rr_events - sa_events) / rr_events, 2),
            "equivalent": all(by[(qid, m)]["equivalent_to_rr_full"] == "True" for m in ROUTING_METHODS),
        })
    return out


def constructed_graph(routing_rows: List[Dict], cost_per_query: List[Dict]) -> List[Dict]:
    """Size of the constructed graph per query and the measured construction time of the batched method."""
    timing = {r["query_id"]: r for r in cost_per_query if r["method"] == "selectivity_aware_batched"}
    out = []
    for r in routing_rows:
        if r["method"] != "selectivity_aware":
            continue
        t = timing[r["query_id"]]
        out.append({
            "query_id": r["query_id"],
            "query_type": r["query_type"],
            "edges": r["materialized_edges"],
            "vertices": r["materialized_vertices"],
            "components": r["components"],
            "construction_ms": t["compute_ms"],
            "construction_ms_q1": t["compute_ms_q1"],
            "construction_ms_q3": t["compute_ms_q3"],
            "runs": t["runs"],
        })
    return out


def configuration(build: Dict, migration: List[Dict], environment: Dict) -> List[Dict]:
    """Experiment configuration as parameter/value rows."""
    first = migration[0]
    pairs = [
        ("events", build["generated_events"]),
        ("logical_workers", build["num_workers"]),
        ("vertex_home_partitions", build["num_partitions"]),
        ("time_block_size", build["block_size"]),
        ("shards", build["num_shards"]),
        ("directory_size_bytes", build["directory_size_bytes"]),
        ("shard_bytes", build["shard_bytes"]),
        ("update_batches", first["num_batches"]),
        ("events_per_update_batch", first["batch_events"]),
        ("migration_intervals", " ".join(r["migration_interval"] for r in migration)),
        ("measured_runs", environment["measured_runs"]),
        ("warmup_runs", environment["warmup_runs"]),
        ("python", environment["python"]),
        ("platform", environment["platform"]),
        ("cpu", environment["cpu"]),
    ]
    return [{"parameter": k, "value": v} for k, v in pairs]


def main() -> None:
    parser = argparse.ArgumentParser(description="Build summary tables from per-run result files.")
    parser.add_argument("--runs-dir", type=Path, default=Path("results/runs"), help="directory with the per-run files")
    parser.add_argument("--out-dir", type=Path, default=Path("results/tables"), help="directory for the summary tables")
    args = parser.parse_args()
    runs, out = args.runs_dir, args.out_dir
    out.mkdir(parents=True, exist_ok=True)

    routing_rows = read_csv(runs / "routing_runs.csv")
    network_runs = read_runs(runs / "workload_cost_runs.csv")
    build_runs = read_runs(runs / "build_runs.csv")
    migration_runs = read_runs(runs / "migration_runs.csv")
    online_runs = read_runs(runs / "online_query_runs.csv")
    with open(runs / "environment.json", encoding="utf-8") as f:
        environment = json.load(f)

    cost_per_query = aggregate(network_runs, ["query_id", "method"], NETWORK_MS_FIELDS)
    build_summary = aggregate(build_runs, [], BUILD_MS_FIELDS)
    migration_summary = aggregate(migration_runs, ["migration_interval"], MIGRATION_MS_FIELDS)
    online_summary = aggregate(online_runs, ["migration_interval", "query_id"], ONLINE_MS_FIELDS)

    tables = {
        "configuration.csv": configuration(build_summary[0], migration_summary, environment),
        "routing_summary.csv": routing_summary(routing_rows),
        "workload_cost_summary.csv": workload_cost_summary(network_runs, build_runs, WORKLOAD_QUERIES),
        "workload_cost_per_query.csv": cost_per_query,
        "build_summary.csv": build_summary,
        "migration_summary.csv": migration_summary,
        "online_query_summary.csv": online_summary,
        "anchor_placement_summary.csv": summarize_anchor_rows(read_csv(runs / "anchor_placement_runs.csv")),
        "constructed_graph.csv": constructed_graph(routing_rows, cost_per_query),
    }
    for name, rows in tables.items():
        write_csv(out / name, rows)
        print(f"wrote {out / name} ({len(rows)} rows)")


if __name__ == "__main__":
    main()
