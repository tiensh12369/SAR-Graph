# Query engine over stable shards plus the current delta buffer.
from __future__ import annotations

from dataclasses import dataclass

from .cost_model import DistributedAccessStats, NetworkCostParams, estimate_shard_access
from .routing import Query, RouteResult, RoutingDirectory
from .window_graph import component_signature, connected_components_undirected, materialize_window_graph


@dataclass(frozen=True)
class OnlineQueryResult:
    stable_route: RouteResult
    buffer_route: RouteResult
    stable_shards: int
    buffer_shards: int
    scanned_stable_events: int
    scanned_buffer_events: int
    matched_edges: int
    component_signature: str
    stable_access: DistributedAccessStats
    buffer_access: DistributedAccessStats
    combined_access: DistributedAccessStats
    total_network_cost_est_ms: float


class OnlineQueryEngine:
    """Query engine over stable historical shards plus current delta buffer.

    Correctness rule: every query consults both routing directories. This prevents
    not-yet-migrated current-buffer events from being missed.
    """

    def __init__(self, stable_directory: RoutingDirectory, buffer_directory: RoutingDirectory, num_workers: int):
        self.stable_directory = stable_directory
        self.buffer_directory = buffer_directory
        self.num_workers = num_workers

    def query(self, q: Query, strategy: str = "selectivity_aware", batching: bool = True) -> OnlineQueryResult:
        params = NetworkCostParams()
        stable_route = self.stable_directory.route_with_plan(q, strategy)
        buffer_route = self.buffer_directory.route_with_plan(q, strategy)
        stable_edges = materialize_window_graph(stable_route.shards, q)
        buffer_edges = materialize_window_graph(buffer_route.shards, q)
        # Edge set semantics for the projected window graph.
        edges = sorted(set(stable_edges) | set(buffer_edges))
        comps = connected_components_undirected(edges)
        sig = component_signature(comps)

        stable_access = estimate_shard_access(
            stable_route.shards,
            num_workers=self.num_workers,
            matched_edge_count=len(stable_edges),
            batching=batching,
            params=params,
            worker_assignment="partition_home",
            transfer_mode="filtered_edges",
        )
        buffer_access = estimate_shard_access(
            buffer_route.shards,
            num_workers=self.num_workers,
            matched_edge_count=len(buffer_edges),
            batching=batching,
            params=params,
            worker_assignment="partition_home",
            transfer_mode="filtered_edges",
        )
        combined_access = estimate_shard_access(
            list(stable_route.shards) + list(buffer_route.shards),
            num_workers=self.num_workers,
            matched_edge_count=len(edges),
            batching=batching,
            params=params,
            worker_assignment="partition_home",
            transfer_mode="filtered_edges",
        )

        return OnlineQueryResult(
            stable_route=stable_route,
            buffer_route=buffer_route,
            stable_shards=len(stable_route.shards),
            buffer_shards=len(buffer_route.shards),
            scanned_stable_events=sum(len(s.events) for s in stable_route.shards),
            scanned_buffer_events=sum(len(s.events) for s in buffer_route.shards),
            matched_edges=len(edges),
            component_signature=sig,
            stable_access=stable_access,
            buffer_access=buffer_access,
            combined_access=combined_access,
            total_network_cost_est_ms=combined_access.network_cost_est_ms,
        )
