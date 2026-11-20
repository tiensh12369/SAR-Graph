# Query workloads of the routing, online migration, and anchor placement experiments.
from __future__ import annotations

from typing import List, Tuple

from .routing import Query


def routing_queries() -> List[Tuple[str, Query, str]]:
    """Six query types that vary temporal and predicate selectivity."""
    return [
        (
            "T_narrow_A_broad",
            Query(start_t=100, end_t=125, edge_type="TRANSFER"),
            "Narrow time window and broad attribute/type predicate. Time-first should be efficient.",
        ),
        (
            "T_broad_A_narrow",
            Query(start_t=0, end_t=999, edge_type="TRANSFER", numeric_ranges={"amount": (30000, None)}),
            "Broad time window and narrow numeric attribute predicate. Attribute-first should be efficient.",
        ),
        (
            "T_narrow_A_narrow",
            Query(start_t=410, end_t=450, relation=("Account", "TRANSFER", "Merchant"), numeric_ranges={"amount": (18000, None)}),
            "Both time and attribute predicates are selective. Either path can work, adaptive should choose the smaller one.",
        ),
        (
            "T_broad_A_broad",
            Query(start_t=0, end_t=999, edge_type="TRANSFER"),
            "Broad time window and common edge type. Routing benefit is expected to be limited.",
        ),
        (
            "T_mid_A_category",
            Query(start_t=300, end_t=700, edge_type="TRANSFER", categorical_equals={"country": "KR"}),
            "Middle-sized time window with categorical equality.",
        ),
        (
            "T_mid_A_relation",
            Query(start_t=200, end_t=800, relation=("User", "FOLLOWS", "User")),
            "Relation-signature predicate without numeric restriction.",
        ),
    ]


def online_queries(final_update_time: int) -> List[Tuple[str, Query]]:
    """Queries that force the engine to consider both stable shards and current buffer."""
    return [
        ("historical_only", Query(start_t=100, end_t=125, edge_type="TRANSFER")),
        ("recent_only", Query(start_t=1000, end_t=final_update_time, edge_type="TRANSFER", numeric_ranges={"amount": (22000, None)})),
        ("cross_stable_current", Query(start_t=900, end_t=final_update_time, relation=("Account", "TRANSFER", "Merchant"), numeric_ranges={"amount": (12000, None)})),
        ("broad_all", Query(start_t=0, end_t=final_update_time, edge_type="TRANSFER")),
    ]


def anchor_windows(max_time: int) -> List[Tuple[str, int, int]]:
    return [
        ("short_recent", max(0, max_time - 80), max_time),
        ("medium_recent", max(0, max_time - 250), max_time),
        ("short_middle", 420, 520),
        ("medium_middle", 350, 650),
        ("long_broad", 100, max_time),
        ("early_short", 10, 120),
        ("cross_burst", 880, 1120),
        ("post_update", 1000, max_time),
    ]
