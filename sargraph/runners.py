# Experiment runners: routing, workload cost, online migration, and anchor placement.
from __future__ import annotations

import time
from typing import Dict, List, Tuple

from .anchors import build_anchor_plan, evaluate_anchor_plan
from .cost_model import (
    NetworkCostParams,
    estimate_directory_size_bytes,
    estimate_naive_log_access,
    estimate_shard_access,
)
from .delta_buffer import CurrentDeltaBuffer
from .migration import BackgroundMigrator
from .online_query import OnlineQueryEngine
from .routing import RoutingDirectory
from .scan_baselines import distribute_events, round_robin_scan
from .shards import HistoricalShardStore
from .synthetic import build_anchor_event_stream, generate_events, generate_update_batch
from .window_graph import component_signature, connected_components_undirected, materialize_window_graph
from .workloads import anchor_windows, online_queries, routing_queries


def run_routing(num_workers: int = 8, num_partitions: int = 24, block_size: int = 50) -> List[Dict]:
    """Run the six routing queries with both scan baselines and the three routing strategies."""
    events = generate_events(num_vertices=800, num_events=50000, max_time=999, seed=42)

    workers = distribute_events(events, num_workers=num_workers, block_size=block_size, mode="time_block_round_robin")

    store = HistoricalShardStore(num_partitions=num_partitions, block_size=block_size, anchor_interval_blocks=5)
    store.add_events(events)
    directory = RoutingDirectory(store.all_shards())

    methods = [
        "rr_full_log_scan",
        "rr_time_ordered_scan",
        "time_first",
        "attribute_first",
        "selectivity_aware",
    ]

    rows = []
    for qid, (qtype, q, description) in enumerate(routing_queries(), start=1):
        ref_sig = None
        for method in methods:
            t0 = time.perf_counter()
            if method == "rr_full_log_scan":
                scan = round_robin_scan(workers, q, scan_mode="full_log_scan")
                route_ms = 0.0
                route_strategy = "naive_full"
                time_candidate_count = ""
                attr_candidate_count = ""
                routing_examined_units = len(workers)
                candidate_units = len(workers)
                scanned_events = scan.scanned_events
                transferred_bytes = scan.transferred_bytes
                delta_replay = 0
                edges = scan.edges
                materialize_ms = (time.perf_counter() - t0) * 1000
            elif method == "rr_time_ordered_scan":
                scan = round_robin_scan(workers, q, scan_mode="time_ordered_until_end")
                route_ms = 0.0
                route_strategy = "naive_time_ordered"
                time_candidate_count = ""
                attr_candidate_count = ""
                routing_examined_units = len(workers)
                candidate_units = len(workers)
                scanned_events = scan.scanned_events
                transferred_bytes = scan.transferred_bytes
                delta_replay = 0
                edges = scan.edges
                materialize_ms = (time.perf_counter() - t0) * 1000
            else:
                route_start = time.perf_counter()
                result = directory.route_with_plan(q, method)
                route_ms = (time.perf_counter() - route_start) * 1000
                route_strategy = result.strategy
                time_candidate_count = result.time_candidate_count
                attr_candidate_count = result.attr_candidate_count
                routing_examined_units = result.routing_examined_units
                shards = result.shards
                candidate_units = len(shards)
                scanned_events = sum(len(s.events) for s in shards)
                transferred_bytes = sum(s.recon.byte_size for s in shards)
                delta_replay = sum(s.recon.delta_count for s in shards)
                mat_start = time.perf_counter()
                edges = materialize_window_graph(shards, q)
                materialize_ms = (time.perf_counter() - mat_start) * 1000

            cc_start = time.perf_counter()
            comps = connected_components_undirected(edges)
            cc_ms = (time.perf_counter() - cc_start) * 1000
            sig = component_signature(comps)
            if method == "rr_full_log_scan":
                ref_sig = sig
            equivalent = sig == ref_sig

            rows.append({
                "query_id": qid,
                "query_type": qtype,
                "query_description": description,
                "method": method,
                "chosen_strategy": route_strategy,
                "time_candidate_count": time_candidate_count,
                "attr_candidate_count": attr_candidate_count,
                "routing_examined_units": routing_examined_units,
                "candidate_units": candidate_units,
                "scanned_events": scanned_events,
                "transferred_bytes": transferred_bytes,
                "delta_replay_length": delta_replay,
                "materialized_edges": len(edges),
                "materialized_vertices": len({x for e in edges for x in e}),
                "components": len(comps),
                "route_ms": round(route_ms, 4),
                "materialize_ms": round(materialize_ms, 4),
                "cc_ms": round(cc_ms, 4),
                "total_ms": round(route_ms + materialize_ms + cc_ms, 4),
                "equivalent_to_rr_full": equivalent,
            })
    return rows


def build_environment(num_workers: int, num_partitions: int, block_size: int):
    t0 = time.perf_counter()
    events = generate_events(num_vertices=800, num_events=50000, max_time=999, seed=42)
    generate_ms = (time.perf_counter() - t0) * 1000

    t0 = time.perf_counter()
    workers = distribute_events(events, num_workers=num_workers, block_size=block_size, mode="time_block_round_robin")
    naive_build_ms = (time.perf_counter() - t0) * 1000

    t0 = time.perf_counter()
    store = HistoricalShardStore(num_partitions=num_partitions, block_size=block_size, anchor_interval_blocks=5)
    store.add_events(events)
    shard_build_ms = (time.perf_counter() - t0) * 1000

    t0 = time.perf_counter()
    directory = RoutingDirectory(store.all_shards())
    directory_build_ms = (time.perf_counter() - t0) * 1000

    return events, workers, store, directory, {
        "generated_events": len(events),
        "num_workers": num_workers,
        "num_partitions": num_partitions,
        "block_size": block_size,
        "num_shards": len(store.all_shards()),
        "generate_ms": round(generate_ms, 4),
        "naive_log_build_ms": round(naive_build_ms, 4),
        "shard_build_ms": round(shard_build_ms, 4),
        "directory_build_ms": round(directory_build_ms, 4),
        "index_build_ms": round(shard_build_ms + directory_build_ms, 4),
        "directory_size_bytes": estimate_directory_size_bytes(store.all_shards()),
        "shard_bytes": sum(s.recon.byte_size for s in store.all_shards()),
    }


def run_query_costs(workers, directory, num_workers: int) -> List[Dict]:
    """Run every query and method once and attach the estimated access cost."""
    params = NetworkCostParams()
    methods = [
        ("rr_full_log_scan", None, False),
        ("rr_time_ordered_scan", None, False),
        ("time_first_unbatched", "time_first", False),
        ("attribute_first_unbatched", "attribute_first", False),
        ("selectivity_aware_unbatched", "selectivity_aware", False),
        ("selectivity_aware_batched", "selectivity_aware", True),
    ]
    rows = []
    for qid, (qtype, q, _description) in enumerate(routing_queries(), start=1):
        ref_sig = None
        for method_name, route_strategy, batching in methods:
            if method_name == "rr_full_log_scan":
                t0 = time.perf_counter()
                scan = round_robin_scan(workers, q, scan_mode="full_log_scan")
                materialize_ms = (time.perf_counter() - t0) * 1000
                edges = scan.edges
                scanned_events = scan.scanned_events
                matched_events = scan.matched_events
                access = estimate_naive_log_access(scanned_events, len(edges), num_workers, params=params)
                chosen_strategy = "naive_full"
                time_candidates = ""
                attr_candidates = ""
                final_candidates = ""
                routing_examined = num_workers
                route_ms = 0.0
            elif method_name == "rr_time_ordered_scan":
                t0 = time.perf_counter()
                scan = round_robin_scan(workers, q, scan_mode="time_ordered_until_end")
                materialize_ms = (time.perf_counter() - t0) * 1000
                edges = scan.edges
                scanned_events = scan.scanned_events
                matched_events = scan.matched_events
                access = estimate_naive_log_access(scanned_events, len(edges), num_workers, params=params)
                chosen_strategy = "naive_time_ordered"
                time_candidates = ""
                attr_candidates = ""
                final_candidates = ""
                routing_examined = num_workers
                route_ms = 0.0
            else:
                route_t0 = time.perf_counter()
                rr = directory.route_with_plan(q, route_strategy)
                route_ms = (time.perf_counter() - route_t0) * 1000
                mat_t0 = time.perf_counter()
                edges = materialize_window_graph(rr.shards, q)
                materialize_ms = (time.perf_counter() - mat_t0) * 1000
                scanned_events = sum(len(s.events) for s in rr.shards)
                matched_events = len(edges)
                access = estimate_shard_access(
                    rr.shards,
                    num_workers=num_workers,
                    matched_edge_count=len(edges),
                    batching=batching,
                    params=params,
                    worker_assignment="partition_home",
                    transfer_mode="filtered_edges",
                )
                chosen_strategy = rr.strategy
                time_candidates = rr.time_candidate_count
                attr_candidates = rr.attr_candidate_count
                final_candidates = rr.final_candidate_count
                routing_examined = rr.routing_examined_units

            cc_t0 = time.perf_counter()
            comps = connected_components_undirected(edges)
            cc_ms = (time.perf_counter() - cc_t0) * 1000
            sig = component_signature(comps)
            if method_name == "rr_full_log_scan":
                ref_sig = sig
            equivalent = sig == ref_sig
            compute_ms = route_ms + materialize_ms + cc_ms
            total_cost_est_ms = compute_ms + access.network_cost_est_ms

            rows.append({
                "query_id": qid,
                "query_type": qtype,
                "method": method_name,
                "chosen_strategy": chosen_strategy,
                "time_candidate_count": time_candidates,
                "attr_candidate_count": attr_candidates,
                "final_candidate_count": final_candidates,
                "routing_examined_units": routing_examined,
                "scanned_events": scanned_events,
                "matched_events": matched_events,
                "participating_workers": access.participating_workers,
                "request_count": access.request_count,
                "candidate_shards": access.candidate_shards,
                "read_bytes": access.read_bytes,
                "transfer_bytes": access.transfer_bytes,
                "max_worker_read_bytes": access.max_worker_read_bytes,
                "max_worker_transfer_bytes": access.max_worker_transfer_bytes,
                "worker_skew_ratio": access.worker_skew_ratio,
                "network_cost_est_ms": access.network_cost_est_ms,
                "route_ms": round(route_ms, 4),
                "materialize_ms": round(materialize_ms, 4),
                "cc_ms": round(cc_ms, 4),
                "compute_ms": round(compute_ms, 4),
                "total_cost_est_ms": round(total_cost_est_ms, 4),
                "equivalent_to_rr_full": equivalent,
            })
    return rows


def build_initial_environment(num_partitions: int, block_size: int):
    events = generate_events(num_vertices=800, num_events=50000, max_time=999, seed=42)
    stable_store = HistoricalShardStore(num_partitions=num_partitions, block_size=block_size, anchor_interval_blocks=5)
    stable_store.add_events(events)
    stable_directory = RoutingDirectory(stable_store.all_shards())
    return events, stable_store, stable_directory


def run_migration_interval(migration_interval: int, num_batches: int, batch_events: int, num_workers: int, num_partitions: int, block_size: int):
    initial_events, stable_store, stable_directory = build_initial_environment(num_partitions, block_size)
    all_events = list(initial_events)
    buffer = CurrentDeltaBuffer(num_partitions=num_partitions, block_size=block_size)
    migrator = BackgroundMigrator(stable_store, buffer)

    update_rows: List[Dict] = []
    migration_rows: List[Dict] = []
    total_update_ms = 0.0
    total_migration_ms = 0.0
    total_directory_rebuild_ms = 0.0

    for batch_id in range(1, num_batches + 1):
        start_t = 1000 + (batch_id - 1) * block_size
        batch = generate_update_batch(
            batch_id=batch_id,
            start_t=start_t,
            num_vertices=800,
            num_events=batch_events,
            span=block_size,
            seed=1900 + migration_interval,
        )
        all_events.extend(batch)
        before_buffer_events = buffer.event_count
        t0 = time.perf_counter()
        num_events, touched_shards, new_shards = buffer.append_events(batch)
        append_ms = (time.perf_counter() - t0) * 1000
        total_update_ms += append_ms
        update_rows.append({
            "migration_interval": migration_interval,
            "batch_id": batch_id,
            "num_events": num_events,
            "touched_buffer_shards": touched_shards,
            "new_buffer_shards": new_shards,
            "buffer_events_before": before_buffer_events,
            "buffer_events_after": buffer.event_count,
            "append_ms": round(append_ms, 4),
            "lightweight_metadata_bytes": 64 * touched_shards + 12 * num_events,
        })

        if migration_interval > 0 and batch_id % migration_interval == 0:
            mig, stable_directory = migrator.migrate_all(batch_id=batch_id)
            total_migration_ms += mig.migration_ms
            total_directory_rebuild_ms += mig.directory_rebuild_ms
            migration_rows.append({
                "migration_interval": migration_interval,
                **mig.__dict__,
            })

    buffer_directory = RoutingDirectory(buffer.all_shards())
    stable_directory = RoutingDirectory(stable_store.all_shards())
    final_update_time = 1000 + (num_batches - 1) * block_size + block_size - 1
    naive_workers = distribute_events(all_events, num_workers=num_workers, block_size=block_size, mode="time_block_round_robin")
    engine = OnlineQueryEngine(stable_directory, buffer_directory, num_workers=num_workers)

    query_rows: List[Dict] = []
    equivalents = []
    for qid, (qtype, q) in enumerate(online_queries(final_update_time), start=1):
        # Full distributed log scan over initial + updates is the correctness reference.
        ref_t0 = time.perf_counter()
        ref = round_robin_scan(naive_workers, q, scan_mode="full_log_scan")
        ref_ms = (time.perf_counter() - ref_t0) * 1000
        ref_sig = component_signature(connected_components_undirected(ref.edges))
        ref_access = estimate_naive_log_access(ref.scanned_events, len(ref.edges), num_workers=num_workers)

        q_t0 = time.perf_counter()
        online = engine.query(q, strategy="selectivity_aware", batching=True)
        online_ms = (time.perf_counter() - q_t0) * 1000
        equivalent = online.component_signature == ref_sig
        equivalents.append(equivalent)

        query_rows.append({
            "migration_interval": migration_interval,
            "query_id": qid,
            "query_type": qtype,
            "stable_shards": online.stable_shards,
            "buffer_shards": online.buffer_shards,
            "stable_choice": online.stable_route.strategy,
            "buffer_choice": online.buffer_route.strategy,
            "stable_time_candidates": online.stable_route.time_candidate_count,
            "stable_attr_candidates": online.stable_route.attr_candidate_count,
            "buffer_time_candidates": online.buffer_route.time_candidate_count,
            "buffer_attr_candidates": online.buffer_route.attr_candidate_count,
            "scanned_stable_events": online.scanned_stable_events,
            "scanned_buffer_events": online.scanned_buffer_events,
            "scanned_total_events": online.scanned_stable_events + online.scanned_buffer_events,
            "matched_edges": online.matched_edges,
            "request_count": online.combined_access.request_count,
            "participating_workers": online.combined_access.participating_workers,
            "read_bytes": online.combined_access.read_bytes,
            "transfer_bytes": online.combined_access.transfer_bytes,
            "network_cost_est_ms": online.combined_access.network_cost_est_ms,
            "online_query_ms": round(online_ms, 4),
            "reference_full_scan_ms": round(ref_ms, 4),
            "reference_scanned_events": ref.scanned_events,
            "reference_read_bytes": ref_access.read_bytes,
            "equivalent_to_full_scan": equivalent,
        })

    summary = {
        "migration_interval": migration_interval,
        "num_batches": num_batches,
        "batch_events": batch_events,
        "total_events_after_updates": len(all_events),
        "stable_shards": len(stable_store.all_shards()),
        "stable_events": sum(len(s.events) for s in stable_store.all_shards()),
        "current_buffer_shards": len(buffer.all_shards()),
        "current_buffer_events": buffer.event_count,
        "stable_directory_size_bytes": estimate_directory_size_bytes(stable_store.all_shards()),
        "buffer_directory_size_bytes": estimate_directory_size_bytes(buffer.all_shards()),
        "total_update_ms": round(total_update_ms, 4),
        "total_migration_ms": round(total_migration_ms, 4),
        "total_directory_rebuild_ms": round(total_directory_rebuild_ms, 4),
        "mean_online_query_ms": round(sum(float(r["online_query_ms"]) for r in query_rows) / len(query_rows), 4),
        "mean_network_cost_est_ms": round(sum(float(r["network_cost_est_ms"]) for r in query_rows) / len(query_rows), 4),
        "mean_scanned_total_events": round(sum(int(r["scanned_total_events"]) for r in query_rows) / len(query_rows), 2),
        "all_queries_equivalent": all(equivalents),
    }
    return summary, update_rows, migration_rows, query_rows


def build_anchor_plans(events: List, num_partitions: int, block_size: int, max_time: int, query_boundaries: List[int]) -> Dict:
    """Anchor plans for the five policies of the anchor-placement experiment, keyed by strategy name."""
    strategy_params = {
        "fixed_time": {},
        "fixed_delta": {},
        "fixed_byte": {},
        "change_aware": {},
        "adaptive": {"query_boundaries": query_boundaries},
    }
    return {
        strategy: build_anchor_plan(
            events,
            num_partitions=num_partitions,
            block_size=block_size,
            strategy=strategy,
            max_time=max_time,
            fixed_time_interval=250,
            fixed_delta_threshold=1800,
            fixed_byte_threshold=180000,
            change_rate_threshold=0.42,
            min_delta_for_change_anchor=600,
            **params,
        )
        for strategy, params in strategy_params.items()
    }


def run_anchor_placement(num_partitions: int = 24, block_size: int = 50) -> Tuple[List[Dict], List[Dict]]:
    """Evaluate the five anchor policies on the anchor event stream; returns (per-query rows, anchor rows)."""
    events = build_anchor_event_stream()
    max_time = max(ev.t for ev in events)
    workload = anchor_windows(max_time)
    query_boundaries = sorted({t for _, s, e in workload for t in (s, e)})

    detail_rows: List[Dict] = []
    anchor_rows: List[Dict] = []

    for strategy, plan in build_anchor_plans(events, num_partitions, block_size, max_time, query_boundaries).items():
        detail_rows.extend(evaluate_anchor_plan(plan, workload, num_partitions=num_partitions))
        for a in plan.anchors():
            anchor_rows.append({
                "strategy": strategy,
                "partition_id": a.partition_id,
                "anchor_t": a.t,
                "reason": a.reason,
                "active_vertices": a.active_vertices,
                "active_edges": a.active_edges,
                "snapshot_bytes": a.snapshot_bytes,
                "events_since_previous": a.events_since_previous,
                "bytes_since_previous": a.bytes_since_previous,
            })
    return detail_rows, anchor_rows
