# Window graph materialization from shards and undirected connected components.
from __future__ import annotations

from collections import defaultdict, deque
from typing import Dict, Iterable, List, Set, Tuple

from .events import Event
from .routing import Query
from .shards import Shard


Edge = Tuple[str, str]


def event_matches_query(ev: Event, q: Query) -> bool:
    if not (q.start_t <= ev.t <= q.end_t):
        return False
    if not ev.is_edge_event():
        return False
    if ev.op not in {"ADDE", "UPDE"}:
        return False
    if q.edge_type and ev.edge_type != q.edge_type:
        return False
    if q.relation:
        src_label, edge_type, dst_label = q.relation
        if ev.edge_type != edge_type:
            return False
        if str(ev.attrs.get("src_label", "*")) != src_label:
            return False
        if str(ev.attrs.get("dst_label", "*")) != dst_label:
            return False
    for key, (lo, hi) in q.numeric_ranges.items():
        value = ev.attrs.get(key)
        if not isinstance(value, (int, float)):
            return False
        if lo is not None and value < lo:
            return False
        if hi is not None and value > hi:
            return False
    for key, value in q.categorical_equals.items():
        if str(ev.attrs.get(key)) != value:
            return False
    return True


def materialize_window_graph(shards: Iterable[Shard], q: Query) -> Set[Edge]:
    edges: Set[Edge] = set()
    for shard in shards:
        for ev in shard.events:
            if event_matches_query(ev, q) and ev.src and ev.dst:
                edges.add((ev.src, ev.dst))
    return edges


def connected_components_undirected(edges: Set[Edge]) -> List[Set[str]]:
    adj: Dict[str, Set[str]] = defaultdict(set)
    for u, v in edges:
        adj[u].add(v)
        adj[v].add(u)
    seen: Set[str] = set()
    comps: List[Set[str]] = []
    for start in list(adj.keys()):
        if start in seen:
            continue
        comp: Set[str] = set()
        dq: deque[str] = deque([start])
        seen.add(start)
        while dq:
            u = dq.popleft()
            comp.add(u)
            for v in adj[u]:
                if v not in seen:
                    seen.add(v)
                    dq.append(v)
        comps.append(comp)
    return comps


def component_signature(comps: List[Set[str]]) -> Tuple[Tuple[str, ...], ...]:
    return tuple(sorted(tuple(sorted(c)) for c in comps))
