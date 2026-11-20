# Run-to-run statistics: median, quartiles, and aggregation of repeated measurements.
from __future__ import annotations

import statistics
from collections import defaultdict
from typing import Dict, List


def stats(xs: List[float]) -> Dict[str, float]:
    q1, med, q3 = statistics.quantiles(xs, n=4, method="inclusive")
    return {
        "mean": round(statistics.fmean(xs), 4),
        "std": round(statistics.stdev(xs), 4),
        "median": round(med, 4),
        "q1": round(q1, 4),
        "q3": round(q3, 4),
    }


def aggregate(runs: List[List[Dict]], key_fields: List[str], ms_fields: List[str]) -> List[Dict]:
    """Summarize ms_fields over runs. Every other field must be identical across runs."""
    groups: Dict[tuple, List[Dict]] = defaultdict(list)
    for run_rows in runs:
        for r in run_rows:
            groups[tuple(r[k] for k in key_fields)].append(r)
    out = []
    for key, rows in groups.items():
        base = dict(rows[0])
        base.pop("run", None)
        for f in list(base.keys()):
            if f in ms_fields:
                continue
            values = {str(r[f]) for r in rows}
            if len(values) != 1:
                raise ValueError(f"non-deterministic field {f} for {key}: {values}")
        for f in ms_fields:
            s = stats([float(r[f]) for r in rows])
            base[f] = s["median"]
            for name in ("mean", "std", "q1", "q3"):
                base[f + "_" + name] = s[name]
        base["runs"] = len(rows)
        out.append(base)
    return out


def workload_cost_summary(network_runs: List[List[Dict]], build_runs: List[List[Dict]], num_queries: int) -> List[Dict]:
    """Per run: workload mean over the six queries and total = build + N x mean; then summarize over runs."""
    methods = ["rr_time_ordered_scan", "selectivity_aware_unbatched", "selectivity_aware_batched"]
    per_run: Dict[str, Dict[str, List[float]]] = {m: {"mean": [], "total": []} for m in methods}
    for rows, build in zip(network_runs, build_runs):
        build_ms = float(build[0]["index_build_ms"])
        for m in methods:
            costs = [float(r["total_cost_est_ms"]) for r in rows if r["method"] == m]
            mean = sum(costs) / len(costs)
            per_run[m]["mean"].append(mean)
            per_run[m]["total"].append(num_queries * mean + (0.0 if m.startswith("rr_") else build_ms))
    build_median = stats([float(b[0]["index_build_ms"]) for b in build_runs])["median"]
    ref_total = stats(per_run["rr_time_ordered_scan"]["total"])["median"]
    ref_derived = num_queries * stats(per_run["rr_time_ordered_scan"]["mean"])["median"]
    out = []
    for m in methods:
        row: Dict = {"method": m, "num_queries": num_queries}
        for what in ("mean", "total"):
            s = stats(per_run[m][what])
            prefix = "mean_query_cost_est_ms" if what == "mean" else "total_workload_cost_est_ms"
            row[prefix] = s["median"]
            for name in ("mean", "std", "q1", "q3"):
                row[prefix + "_" + name] = s[name]
        row["relative_to_rr_time_ordered"] = round(row["total_workload_cost_est_ms"] / ref_total, 4)
        # Derived total: N x per-query median + build median (proposed method only).
        derived = num_queries * row["mean_query_cost_est_ms"] + (0.0 if m.startswith("rr_") else build_median)
        row["total_derived_ms"] = round(derived, 4)
        row["relative_derived"] = round(derived / ref_derived, 4)
        out.append(row)
    return out
