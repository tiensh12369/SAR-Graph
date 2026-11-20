# Round-robin log-scan baselines over worker-local temporal logs.
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable, List, Literal, Sequence, Set

from .events import Event
from .partitioning import time_block
from .routing import Query
from .window_graph import Edge, event_matches_query

DistributionMode = Literal["event_round_robin", "time_block_round_robin"]
ScanMode = Literal["full_log_scan", "time_ordered_until_end"]


@dataclass
class WorkerLog:
    """A simple distributed worker log used for naive baselines.

    Each worker stores temporal graph events in timestamp order. The worker has
    no shard-level synopsis and no routing directory, so query execution scans
    the worker-local log and filters events after reading them.
    """

    worker_id: int
    events: List[Event] = field(default_factory=list)

    def finalize(self) -> None:
        self.events.sort(key=lambda e: e.t)


def distribute_events(
    events: Sequence[Event],
    num_workers: int,
    block_size: int,
    mode: DistributionMode = "time_block_round_robin",
) -> List[WorkerLog]:
    """Distribute events over worker-local temporal logs.

    Modes
    -----
    event_round_robin:
        Event i is assigned to worker i mod num_workers. This represents a very
        simple load-balancing ingestion policy.
    time_block_round_robin:
        Temporal block T_i is assigned to worker i mod num_workers. This keeps
        time-adjacent events together at the block level and is closer to a
        naive distributed temporal storage layout.
    """

    workers = [WorkerLog(worker_id=i) for i in range(num_workers)]
    for idx, ev in enumerate(events):
        if mode == "event_round_robin":
            wid = idx % num_workers
        elif mode == "time_block_round_robin":
            wid = time_block(ev.t, block_size) % num_workers
        else:
            raise ValueError(f"Unknown distribution mode: {mode}")
        workers[wid].events.append(ev)
    for w in workers:
        w.finalize()
    return workers


@dataclass
class NaiveScanResult:
    edges: Set[Edge]
    scanned_events: int
    matched_events: int
    worker_rounds: int
    transferred_bytes: int


def round_robin_scan(
    workers: Iterable[WorkerLog],
    q: Query,
    scan_mode: ScanMode = "time_ordered_until_end",
) -> NaiveScanResult:
    """Execute a naive distributed scan baseline.

    The coordinator visits each worker in a round-robin order. Since workers do
    not have shard synopses, they must inspect their local log records. In
    time_ordered_until_end mode, a worker can stop once the log timestamp passes
    q.end_t because local logs are time-sorted. It still cannot jump directly to
    q.start_t without an index.
    """

    edges: Set[Edge] = set()
    scanned_events = 0
    matched_events = 0
    transferred_bytes = 0
    worker_rounds = 0

    for worker in workers:
        worker_rounds += 1
        for ev in worker.events:
            if scan_mode == "time_ordered_until_end" and ev.t > q.end_t:
                break
            scanned_events += 1
            if event_matches_query(ev, q) and ev.src and ev.dst:
                matched_events += 1
                edges.add((ev.src, ev.dst))
                transferred_bytes += 64 + sum(len(str(k)) + len(str(v)) for k, v in ev.attrs.items())
            elif scan_mode == "full_log_scan":
                # full_log_scan intentionally reads the whole local log.
                pass
    return NaiveScanResult(
        edges=edges,
        scanned_events=scanned_events,
        matched_events=matched_events,
        worker_rounds=worker_rounds,
        transferred_bytes=transferred_bytes,
    )
