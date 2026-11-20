# Access-cost model for the logical distributed simulation and directory size estimate.
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Iterable, List

from .shards import Shard


@dataclass(frozen=True)
class NetworkCostParams:
    """Simple cost model for logical distributed simulation.

    The prototype does not open real sockets.  Instead it estimates distributed
    query cost from four quantities that matter in a real deployment:
    participating workers, request count, bytes read from storage, and bytes
    transferred to the coordinator.
    """

    worker_contact_ms: float = 0.20
    request_ms: float = 0.05
    per_kb_read_ms: float = 0.001
    per_kb_transfer_ms: float = 0.006


@dataclass(frozen=True)
class DistributedAccessStats:
    participating_workers: int
    request_count: int
    candidate_shards: int
    read_bytes: int
    transfer_bytes: int
    max_worker_read_bytes: int
    max_worker_transfer_bytes: int
    worker_skew_ratio: float
    network_cost_est_ms: float


def edge_transfer_bytes(num_edges: int) -> int:
    # A compact edge pair plus small metadata overhead.  This is intentionally
    # approximate; real systems should replace it with measured serialization size.
    return num_edges * 48


def shard_worker_id(shard: Shard, num_workers: int, mode: str = "partition_home") -> int:
    """Map a logical shard to a worker.

    partition_home is the default distributed-anchor layout: each worker owns one or
    more vertex-home partitions.  A time_block mode is kept for sensitivity tests.
    """
    if mode == "partition_home":
        return shard.partition_id % num_workers
    if mode == "time_block_round_robin":
        return shard.time_block_id % num_workers
    raise ValueError(f"unknown worker assignment mode: {mode}")


def group_shards_by_worker(shards: Iterable[Shard], num_workers: int, mode: str = "partition_home") -> Dict[int, List[Shard]]:
    grouped: Dict[int, List[Shard]] = {}
    for s in shards:
        wid = shard_worker_id(s, num_workers=num_workers, mode=mode)
        grouped.setdefault(wid, []).append(s)
    return grouped


def estimate_directory_size_bytes(shards: Iterable[Shard]) -> int:
    """Approximate metadata size for the global routing directory."""
    total = 0
    for s in shards:
        total += 96  # ids, time range, worker, anchor/delta refs
        total += 8 * len(s.synopsis.vertex_labels)
        total += 8 * len(s.synopsis.edge_types)
        total += 24 * len(s.synopsis.relation_signatures)
        total += 24 * len(s.synopsis.numeric_minmax)
        total += 16 * sum(len(vs) for vs in s.synopsis.categorical_values.values())
        total += 8 * len(s.boundary_partitions)
    return total


def estimate_shard_access(
    shards: Iterable[Shard],
    num_workers: int,
    matched_edge_count: int,
    batching: bool,
    params: NetworkCostParams | None = None,
    worker_assignment: str = "partition_home",
    transfer_mode: str = "filtered_edges",
) -> DistributedAccessStats:
    """Estimate network-aware access cost for selected shards.

    transfer_mode:
    - filtered_edges: workers filter locally and return only matched edges.
    - raw_shards: workers ship entire candidate shard bytes to the coordinator.
    """
    params = params or NetworkCostParams()
    shard_list = list(shards)
    grouped = group_shards_by_worker(shard_list, num_workers=num_workers, mode=worker_assignment)
    participating_workers = len(grouped)
    request_count = participating_workers if batching else len(shard_list)
    read_bytes_by_worker: Dict[int, int] = {
        wid: sum(s.recon.byte_size for s in worker_shards) for wid, worker_shards in grouped.items()
    }
    read_bytes = sum(read_bytes_by_worker.values())

    if transfer_mode == "filtered_edges":
        transfer_bytes = edge_transfer_bytes(matched_edge_count)
        # Distribute matched-edge bytes proportionally to read bytes for skew estimate.
        transfer_by_worker: Dict[int, int] = {}
        for wid, b in read_bytes_by_worker.items():
            transfer_by_worker[wid] = int(transfer_bytes * (b / read_bytes)) if read_bytes else 0
    elif transfer_mode == "raw_shards":
        transfer_bytes = read_bytes
        transfer_by_worker = dict(read_bytes_by_worker)
    else:
        raise ValueError(f"unknown transfer_mode: {transfer_mode}")

    max_worker_read = max(read_bytes_by_worker.values(), default=0)
    max_worker_transfer = max(transfer_by_worker.values(), default=0)
    avg_read = read_bytes / participating_workers if participating_workers else 0.0
    worker_skew_ratio = (max_worker_read / avg_read) if avg_read else 0.0

    network_cost = (
        participating_workers * params.worker_contact_ms
        + request_count * params.request_ms
        + (read_bytes / 1024.0) * params.per_kb_read_ms
        + (transfer_bytes / 1024.0) * params.per_kb_transfer_ms
    )

    return DistributedAccessStats(
        participating_workers=participating_workers,
        request_count=request_count,
        candidate_shards=len(shard_list),
        read_bytes=int(read_bytes),
        transfer_bytes=int(transfer_bytes),
        max_worker_read_bytes=int(max_worker_read),
        max_worker_transfer_bytes=int(max_worker_transfer),
        worker_skew_ratio=round(worker_skew_ratio, 4),
        network_cost_est_ms=round(network_cost, 4),
    )


def estimate_naive_log_access(
    scanned_events: int,
    matched_edges: int,
    num_workers: int,
    params: NetworkCostParams | None = None,
    avg_event_bytes: int = 96,
    transfer_mode: str = "filtered_edges",
) -> DistributedAccessStats:
    """Estimate distributed scan cost for naive worker-local temporal logs."""
    params = params or NetworkCostParams()
    read_bytes = scanned_events * avg_event_bytes
    transfer_bytes = edge_transfer_bytes(matched_edges) if transfer_mode == "filtered_edges" else read_bytes
    participating_workers = num_workers
    request_count = num_workers
    max_worker_read = int(read_bytes / num_workers) if num_workers else 0
    max_worker_transfer = int(transfer_bytes / num_workers) if num_workers else 0
    network_cost = (
        participating_workers * params.worker_contact_ms
        + request_count * params.request_ms
        + (read_bytes / 1024.0) * params.per_kb_read_ms
        + (transfer_bytes / 1024.0) * params.per_kb_transfer_ms
    )
    return DistributedAccessStats(
        participating_workers=participating_workers,
        request_count=request_count,
        candidate_shards=0,
        read_bytes=int(read_bytes),
        transfer_bytes=int(transfer_bytes),
        max_worker_read_bytes=max_worker_read,
        max_worker_transfer_bytes=max_worker_transfer,
        worker_skew_ratio=1.0,
        network_cost_est_ms=round(network_cost, 4),
    )
