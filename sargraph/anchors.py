# Partition-local anchor placement policies and replay-cost evaluation.
from __future__ import annotations

from dataclasses import dataclass, field
from bisect import bisect_right
from collections import defaultdict
from typing import Dict, Iterable, List, Optional, Tuple

from .events import Event, vertex_id_for_home
from .partitioning import HashVertexPartitioner, time_block


@dataclass(frozen=True)
class Anchor:
    partition_id: int
    t: int
    reason: str
    active_vertices: int
    active_edges: int
    snapshot_bytes: int
    events_since_previous: int
    bytes_since_previous: int


@dataclass
class AnchorPlan:
    strategy: str
    anchors_by_partition: Dict[int, List[Anchor]] = field(default_factory=dict)
    event_bytes_by_partition: Dict[int, List[Tuple[int, int]]] = field(default_factory=dict)
    block_stats_by_partition: Dict[int, Dict[int, Dict[str, float]]] = field(default_factory=dict)

    def anchors(self) -> List[Anchor]:
        out: List[Anchor] = []
        for anchors in self.anchors_by_partition.values():
            out.extend(anchors)
        return sorted(out, key=lambda a: (a.t, a.partition_id, a.reason))

    @property
    def anchor_count(self) -> int:
        return sum(len(v) for v in self.anchors_by_partition.values())

    @property
    def anchor_storage_bytes(self) -> int:
        return sum(a.snapshot_bytes for a in self.anchors())

    @property
    def delta_log_bytes(self) -> int:
        return sum(b for evs in self.event_bytes_by_partition.values() for _, b in evs)

    @property
    def total_storage_bytes(self) -> int:
        # Delta logs are stored once for all strategies. Anchor bytes vary.
        return self.delta_log_bytes + self.anchor_storage_bytes


def estimate_event_bytes(ev: Event) -> int:
    return 64 + sum(len(str(k)) + len(str(v)) for k, v in ev.attrs.items())


def estimate_snapshot_bytes(active_vertices: int, active_edges: int) -> int:
    # Lightweight proxy for partition-local anchor size. The point is not exact
    # serialization, but a consistent storage/query trade-off metric.
    return 256 + active_vertices * 32 + active_edges * 48


@dataclass
class _PartitionState:
    active_vertices: set = field(default_factory=set)
    active_edges: set = field(default_factory=set)
    events_since_anchor: int = 0
    bytes_since_anchor: int = 0

    def apply(self, ev: Event) -> None:
        if ev.is_vertex_event():
            if ev.op == "ADDV":
                self.active_vertices.add(ev.object_id)
            elif ev.op == "DELV":
                self.active_vertices.discard(ev.object_id)
        if ev.is_edge_event():
            if ev.src:
                self.active_vertices.add(ev.src)
            if ev.dst:
                self.active_vertices.add(ev.dst)
            if ev.op == "ADDE":
                self.active_edges.add(ev.object_id)
            elif ev.op == "DELE":
                self.active_edges.discard(ev.object_id)
        b = estimate_event_bytes(ev)
        self.events_since_anchor += 1
        self.bytes_since_anchor += b

    def snapshot_bytes(self) -> int:
        return estimate_snapshot_bytes(len(self.active_vertices), len(self.active_edges))

    def reset_since_anchor(self) -> None:
        self.events_since_anchor = 0
        self.bytes_since_anchor = 0


def _partition_events(events: Iterable[Event], num_partitions: int) -> Dict[int, List[Event]]:
    partitioner = HashVertexPartitioner(num_partitions)
    by_p: Dict[int, List[Event]] = defaultdict(list)
    for ev in events:
        by_p[partitioner.home(vertex_id_for_home(ev))].append(ev)
    for p in range(num_partitions):
        by_p[p].sort(key=lambda e: (e.t, e.object_id, e.op))
    return by_p


def _block_stats(events: List[Event], block_size: int) -> Dict[int, Dict[str, float]]:
    stats: Dict[int, Dict[str, float]] = defaultdict(lambda: {
        "events": 0,
        "bytes": 0,
        "edge_events": 0,
        "delete_events": 0,
        "update_events": 0,
        "numeric_updates": 0,
    })
    for ev in events:
        b = time_block(ev.t, block_size)
        s = stats[b]
        s["events"] += 1
        s["bytes"] += estimate_event_bytes(ev)
        if ev.is_edge_event():
            s["edge_events"] += 1
        if ev.op in {"DELE", "DELV"}:
            s["delete_events"] += 1
        if ev.op in {"UPDE", "UPDV"}:
            s["update_events"] += 1
        s["numeric_updates"] += sum(1 for v in ev.attrs.values() if isinstance(v, (int, float)))
    for b, s in stats.items():
        denom = max(1.0, s["events"])
        # Proxy for how much the local graph state is changing in the block.
        s["change_rate"] = (s["delete_events"] + s["update_events"] + 0.25 * s["edge_events"]) / denom
    return dict(stats)


def _make_anchor(p: int, t: int, reason: str, st: _PartitionState) -> Anchor:
    return Anchor(
        partition_id=p,
        t=t,
        reason=reason,
        active_vertices=len(st.active_vertices),
        active_edges=len(st.active_edges),
        snapshot_bytes=st.snapshot_bytes(),
        events_since_previous=st.events_since_anchor,
        bytes_since_previous=st.bytes_since_anchor,
    )


def build_anchor_plan(
    events: List[Event],
    num_partitions: int,
    block_size: int,
    strategy: str,
    *,
    max_time: Optional[int] = None,
    fixed_time_interval: int = 250,
    fixed_delta_threshold: int = 1800,
    fixed_byte_threshold: int = 180_000,
    change_rate_threshold: float = 0.42,
    min_delta_for_change_anchor: int = 600,
    query_boundaries: Optional[List[int]] = None,
) -> AnchorPlan:
    """Create partition-local anchor placement plans.

    Strategies:
    - fixed_time: anchor every fixed time interval.
    - fixed_delta: anchor after enough delta events since the previous anchor.
    - fixed_byte: anchor after enough delta bytes since the previous anchor.
    - change_aware: anchor when a block is structurally volatile and enough deltas accumulated.
    - adaptive: combines byte/delta/change triggers and optional workload boundary anchors.
    """
    if strategy not in {"fixed_time", "fixed_delta", "fixed_byte", "change_aware", "adaptive"}:
        raise ValueError(f"unknown anchor strategy: {strategy}")

    by_p = _partition_events(events, num_partitions)
    if max_time is None:
        max_time = max((ev.t for ev in events), default=0)
    query_boundary_set = set(query_boundaries or [])

    plan = AnchorPlan(strategy=strategy)

    for p in range(num_partitions):
        evs = by_p.get(p, [])
        plan.event_bytes_by_partition[p] = [(ev.t, estimate_event_bytes(ev)) for ev in evs]
        bstats = _block_stats(evs, block_size)
        plan.block_stats_by_partition[p] = bstats
        st = _PartitionState()
        anchors: List[Anchor] = []
        last_anchor_t = 0
        next_fixed_t = fixed_time_interval

        # Always create an initial partition-local anchor.  In a deployed system,
        # this is produced by offline bulk loading or by the first stable snapshot.
        anchors.append(_make_anchor(p, 0, "initial", st))
        st.reset_since_anchor()

        for ev in evs:
            st.apply(ev)
            b = time_block(ev.t, block_size)
            block_change = bstats.get(b, {}).get("change_rate", 0.0)
            reason: Optional[str] = None

            if strategy == "fixed_time":
                if ev.t >= next_fixed_t:
                    reason = "fixed_time"
                    while ev.t >= next_fixed_t:
                        last_anchor_t = next_fixed_t
                        next_fixed_t += fixed_time_interval
            elif strategy == "fixed_delta":
                if st.events_since_anchor >= fixed_delta_threshold:
                    reason = "fixed_delta"
            elif strategy == "fixed_byte":
                if st.bytes_since_anchor >= fixed_byte_threshold:
                    reason = "fixed_byte"
            elif strategy == "change_aware":
                if st.events_since_anchor >= min_delta_for_change_anchor and block_change >= change_rate_threshold:
                    reason = "change_aware"
            elif strategy == "adaptive":
                # Hybrid trigger: do not let replay grow too long, anchor volatile
                # blocks earlier, and optionally place anchors near frequent query boundaries.
                if st.bytes_since_anchor >= fixed_byte_threshold * 1.15:
                    reason = "adaptive_byte"
                elif st.events_since_anchor >= fixed_delta_threshold * 1.15:
                    reason = "adaptive_delta"
                elif st.events_since_anchor >= min_delta_for_change_anchor and block_change >= change_rate_threshold:
                    reason = "adaptive_change"
                elif any(abs(ev.t - qb) <= block_size // 2 for qb in query_boundary_set) and st.events_since_anchor >= min_delta_for_change_anchor:
                    reason = "adaptive_query_boundary"

            if reason is not None and ev.t > anchors[-1].t:
                anchors.append(_make_anchor(p, ev.t, reason, st))
                last_anchor_t = ev.t
                st.reset_since_anchor()
                if strategy == "fixed_time":
                    # Avoid duplicate time-trigger anchors close to each other.
                    next_fixed_t = max(next_fixed_t, last_anchor_t + fixed_time_interval)

        # Optional final anchor for strategies that leave an excessively long tail.
        if strategy == "adaptive" and st.events_since_anchor >= fixed_delta_threshold * 0.8 and max_time > anchors[-1].t:
            anchors.append(_make_anchor(p, max_time, "adaptive_tail", st))
            st.reset_since_anchor()

        plan.anchors_by_partition[p] = anchors

    return plan


def nearest_anchor_before(plan: AnchorPlan, partition_id: int, t: int) -> Anchor:
    anchors = plan.anchors_by_partition.get(partition_id, [])
    times = [a.t for a in anchors]
    idx = bisect_right(times, t) - 1
    if idx < 0:
        return anchors[0]
    return anchors[idx]


def replay_cost_for_interval(plan: AnchorPlan, partition_id: int, start_t: int, end_t: int) -> Tuple[int, int, int]:
    """Return (anchor_t, replay_events, replay_bytes) for one partition.

    We reconstruct the state from the nearest anchor at or before start_t and replay
    deltas until end_t.  This models evolving-property graph semantics where the
    state at the start of the query window matters.
    """
    anchor = nearest_anchor_before(plan, partition_id, start_t)
    replay_events = 0
    replay_bytes = 0
    for t, b in plan.event_bytes_by_partition.get(partition_id, []):
        if anchor.t < t <= end_t:
            replay_events += 1
            replay_bytes += b
    return anchor.t, replay_events, replay_bytes


def evaluate_anchor_plan(
    plan: AnchorPlan,
    queries: List[Tuple[str, int, int]],
    num_partitions: int,
    *,
    anchor_write_cost_ms: float = 0.015,
    event_replay_cost_ms: float = 0.00045,
    byte_read_cost_ms: float = 0.000002,
) -> List[Dict[str, object]]:
    rows: List[Dict[str, object]] = []
    for qid, (qtype, start_t, end_t) in enumerate(queries, start=1):
        total_replay_events = 0
        total_replay_bytes = 0
        anchor_times: List[int] = []
        for p in range(num_partitions):
            anchor_t, replay_events, replay_bytes = replay_cost_for_interval(plan, p, start_t, end_t)
            total_replay_events += replay_events
            total_replay_bytes += replay_bytes
            anchor_times.append(anchor_t)
        rows.append({
            "strategy": plan.strategy,
            "query_id": qid,
            "query_type": qtype,
            "start_t": start_t,
            "end_t": end_t,
            "anchor_count": plan.anchor_count,
            "anchor_storage_bytes": plan.anchor_storage_bytes,
            "delta_log_bytes": plan.delta_log_bytes,
            "total_storage_bytes": plan.total_storage_bytes,
            "avg_anchor_age": round(sum(max(0, start_t - a) for a in anchor_times) / max(1, len(anchor_times)), 2),
            "min_anchor_t": min(anchor_times) if anchor_times else 0,
            "max_anchor_t": max(anchor_times) if anchor_times else 0,
            "replay_events": total_replay_events,
            "replay_bytes": total_replay_bytes,
            "estimated_replay_ms": round(total_replay_events * event_replay_cost_ms + total_replay_bytes * byte_read_cost_ms, 4),
            "estimated_anchor_write_ms": round(plan.anchor_count * anchor_write_cost_ms, 4),
        })
    return rows


def summarize_anchor_rows(rows: List[Dict[str, object]]) -> List[Dict[str, object]]:
    by_strategy: Dict[str, List[Dict[str, object]]] = defaultdict(list)
    for r in rows:
        by_strategy[str(r["strategy"])].append(r)
    out: List[Dict[str, object]] = []
    for strategy, rs in sorted(by_strategy.items()):
        n = max(1, len(rs))
        out.append({
            "strategy": strategy,
            "anchor_count": rs[0]["anchor_count"],
            "anchor_storage_bytes": rs[0]["anchor_storage_bytes"],
            "delta_log_bytes": rs[0]["delta_log_bytes"],
            "total_storage_bytes": rs[0]["total_storage_bytes"],
            "mean_replay_events": round(sum(int(r["replay_events"]) for r in rs) / n, 2),
            "mean_replay_bytes": round(sum(int(r["replay_bytes"]) for r in rs) / n, 2),
            "mean_estimated_replay_ms": round(sum(float(r["estimated_replay_ms"]) for r in rs) / n, 4),
            "mean_anchor_age": round(sum(float(r["avg_anchor_age"]) for r in rs) / n, 2),
            "estimated_anchor_write_ms": rs[0]["estimated_anchor_write_ms"],
        })
    return out
