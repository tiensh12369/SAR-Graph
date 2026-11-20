# Query model and the selectivity-aware routing directory over shard synopses.
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from .shards import Shard


@dataclass
class Query:
    start_t: int
    end_t: int
    vertex_label: Optional[str] = None
    edge_type: Optional[str] = None
    relation: Optional[Tuple[str, str, str]] = None
    numeric_ranges: Dict[str, Tuple[Optional[float], Optional[float]]] = field(default_factory=dict)
    categorical_equals: Dict[str, str] = field(default_factory=dict)

    def has_attribute_predicate(self) -> bool:
        return bool(
            self.vertex_label
            or self.edge_type
            or self.relation
            or self.numeric_ranges
            or self.categorical_equals
        )


@dataclass
class RouteResult:
    shards: List[Shard]
    strategy: str
    time_candidate_count: int
    attr_candidate_count: int
    final_candidate_count: int
    routing_examined_units: int
    estimated_route_cost: float
    estimated_data_cost: float


class RoutingDirectory:
    """Metadata index over distributed historical shards.

    The directory provides two logical access paths:
    1) time-oriented access: temporal block -> candidate shard list
    2) attribute-oriented access: shard synopsis -> candidate shard list

    The implementation in this prototype keeps the index in memory.  It is
    intentionally simple: the goal is to test whether selectivity-aware routing
    can reduce the routing/materialization search space before comparing with
    specialized temporal graph systems.
    """

    def __init__(self, shards: List[Shard]):
        self.shards = shards
        self._by_block: Dict[int, List[Shard]] = {}
        for s in shards:
            self._by_block.setdefault(s.time_block_id, []).append(s)

    @staticmethod
    def _time_overlap(shard: Shard, q: Query) -> bool:
        return not (shard.end_t < q.start_t or shard.start_t > q.end_t)

    @staticmethod
    def _numeric_possible(shard: Shard, key: str, q_range: Tuple[Optional[float], Optional[float]]) -> bool:
        if key not in shard.synopsis.numeric_minmax:
            return False
        lo, hi = shard.synopsis.numeric_minmax[key]
        q_lo, q_hi = q_range
        if q_lo is not None and hi < q_lo:
            return False
        if q_hi is not None and lo > q_hi:
            return False
        return True

    @staticmethod
    def _categorical_possible(shard: Shard, key: str, value: str) -> bool:
        return value in shard.synopsis.categorical_values.get(key, set())

    def _type_relation_possible(self, shard: Shard, q: Query) -> bool:
        if q.vertex_label and q.vertex_label not in shard.synopsis.vertex_labels:
            # Edge-only queries may not require local vertex labels, so do not prune
            # too aggressively when an edge relation is present.
            if not q.relation:
                return False
        if q.edge_type and q.edge_type not in shard.synopsis.edge_types:
            return False
        if q.relation and q.relation not in shard.synopsis.relation_signatures:
            return False
        return True

    def _attribute_possible(self, shard: Shard, q: Query) -> bool:
        if not q.has_attribute_predicate():
            return True
        if not self._type_relation_possible(shard, q):
            return False
        for key, rng in q.numeric_ranges.items():
            if not self._numeric_possible(shard, key, rng):
                return False
        for key, value in q.categorical_equals.items():
            if not self._categorical_possible(shard, key, value):
                return False
        return True

    def time_candidates(self, q: Query) -> List[Shard]:
        # The prototype still checks overlap on each shard because temporal blocks
        # can be arbitrary.  In a deployed system this is backed by a time index.
        return [s for s in self.shards if self._time_overlap(s, q)]

    def attribute_candidates(self, q: Query) -> List[Shard]:
        return [s for s in self.shards if self._attribute_possible(s, q)]

    @staticmethod
    def _data_cost(shards: List[Shard]) -> float:
        # Estimated materialization cost after routing.
        return sum(s.recon.byte_size for s in shards) + 16.0 * sum(s.recon.delta_count for s in shards)

    @staticmethod
    def _route_cost(shards: List[Shard]) -> float:
        # Estimated metadata/routing work.  It counts candidate units and lightly
        # weights metadata byte/delta summaries.  This is not a learned optimizer;
        # it is a simple selectivity-aware heuristic.
        return len(shards) + 0.00001 * sum(s.recon.byte_size for s in shards) + 0.0001 * sum(s.recon.delta_count for s in shards)

    def route_with_plan(self, q: Query, strategy: str) -> RouteResult:
        """Return candidate shards and routing metadata.

        Strategies:
        - time_first: build CT first, then filter by attributes.
        - attribute_first: build CA first, then filter by time.
        - selectivity_aware: compare CT and CA costs, then choose the cheaper path.
        """
        ct = self.time_candidates(q)
        ca = self.attribute_candidates(q)
        ct_ids: Set[str] = {s.shard_id for s in ct}
        ca_ids: Set[str] = {s.shard_id for s in ca}

        if strategy == "time_first":
            # Time index first, then attribute filtering over CT.
            shards = [s for s in ct if s.shard_id in ca_ids]
            examined = len(ct)
            route_cost = self._route_cost(ct)
            chosen = "time_first"

        elif strategy == "attribute_first":
            # Attribute synopsis first, then time filtering over CA.
            shards = [s for s in ca if s.shard_id in ct_ids]
            examined = len(ca)
            route_cost = self._route_cost(ca)
            chosen = "attribute_first"

        elif strategy == "selectivity_aware":
            time_cost = self._route_cost(ct)
            attr_cost = self._route_cost(ca)
            if time_cost <= attr_cost:
                shards = [s for s in ct if s.shard_id in ca_ids]
                examined = len(ct)
                route_cost = time_cost
                chosen = "selectivity_aware:time_first"
            else:
                shards = [s for s in ca if s.shard_id in ct_ids]
                examined = len(ca)
                route_cost = attr_cost
                chosen = "selectivity_aware:attribute_first"
        else:
            raise ValueError(f"unknown routing strategy: {strategy}")

        shards.sort(key=lambda s: (s.time_block_id, s.partition_id))
        return RouteResult(
            shards=shards,
            strategy=chosen,
            time_candidate_count=len(ct),
            attr_candidate_count=len(ca),
            final_candidate_count=len(shards),
            routing_examined_units=examined,
            estimated_route_cost=route_cost,
            estimated_data_cost=self._data_cost(shards),
        )
