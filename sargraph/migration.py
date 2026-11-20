# Background migration of buffered events into stable shards.
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import List

from .delta_buffer import CurrentDeltaBuffer
from .events import Event
from .routing import RoutingDirectory
from .shards import HistoricalShardStore


@dataclass(frozen=True)
class MigrationResult:
    batch_id: int
    migrated_events: int
    migrated_buffer_shards: int
    stable_shards_before: int
    stable_shards_after: int
    migration_ms: float
    directory_rebuild_ms: float
    migration_scope: str = "worker_local_logical"


class BackgroundMigrator:
    """Worker-local background migration/compaction simulation.

    Migration is deliberately modelled as worker-local: current delta buffer shards
    are folded into stable DeltaShard(T_i,P_j) objects owned by the same
    partition/worker. Inter-worker repartitioning is excluded from this prototype.
    """

    def __init__(self, stable_store: HistoricalShardStore, buffer: CurrentDeltaBuffer):
        self.stable_store = stable_store
        self.buffer = buffer

    def migrate_all(self, batch_id: int) -> tuple[MigrationResult, RoutingDirectory]:
        events: List[Event] = self.buffer.all_events()
        migrated_buffer_shards = len(self.buffer.all_shards())
        stable_before = len(self.stable_store.all_shards())

        t0 = time.perf_counter()
        self.stable_store.add_events(events)
        self.buffer.clear()
        migration_ms = (time.perf_counter() - t0) * 1000

        t1 = time.perf_counter()
        directory = RoutingDirectory(self.stable_store.all_shards())
        directory_rebuild_ms = (time.perf_counter() - t1) * 1000
        stable_after = len(self.stable_store.all_shards())

        return (
            MigrationResult(
                batch_id=batch_id,
                migrated_events=len(events),
                migrated_buffer_shards=migrated_buffer_shards,
                stable_shards_before=stable_before,
                stable_shards_after=stable_after,
                migration_ms=round(migration_ms, 4),
                directory_rebuild_ms=round(directory_rebuild_ms, 4),
            ),
            directory,
        )
