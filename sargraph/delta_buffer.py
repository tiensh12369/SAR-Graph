# Current delta buffer that holds recent events before background migration.
from __future__ import annotations

from typing import Dict, Iterable, List, Tuple

from .events import Event, vertex_id_for_home
from .partitioning import HashVertexPartitioner, time_block
from .shards import ReconstructionMetadata, Shard


class CurrentDeltaBuffer:
    """Foreground append buffer for not-yet-migrated temporal events.

    This class models the online part of the system. New events are appended
    here first, and only lightweight per-buffer-shard synopses are updated on
    the foreground path. A background migrator later folds these buffer shards
    into stable historical shards.
    """

    def __init__(self, num_partitions: int, block_size: int):
        self.partitioner = HashVertexPartitioner(num_partitions)
        self.block_size = block_size
        self.shards: Dict[Tuple[int, int], Shard] = {}

    def _buffer_ref(self, block_id: int, partition_id: int) -> str:
        return f"BUF_P{partition_id}_T{block_id}"

    def append_events(self, events: Iterable[Event]) -> Tuple[int, int, int]:
        event_list = list(events)
        before = set(self.shards.keys())
        touched: set[Tuple[int, int]] = set()
        for ev in event_list:
            p = self.partitioner.home(vertex_id_for_home(ev))
            b = time_block(ev.t, self.block_size)
            key = (b, p)
            touched.add(key)
            if key not in self.shards:
                self.shards[key] = Shard(
                    time_block_id=b,
                    partition_id=p,
                    start_t=b * self.block_size,
                    end_t=(b + 1) * self.block_size - 1,
                    recon=ReconstructionMetadata(anchor_ref=self._buffer_ref(b, p)),
                )
            self.shards[key].add_event(ev, self.partitioner)
        new_shards = len(set(self.shards.keys()) - before)
        return len(event_list), len(touched), new_shards

    def all_shards(self) -> List[Shard]:
        return list(self.shards.values())

    def all_events(self) -> List[Event]:
        out: List[Event] = []
        for shard in self.shards.values():
            out.extend(shard.events)
        return out

    def clear(self) -> None:
        self.shards.clear()

    @property
    def event_count(self) -> int:
        return sum(len(s.events) for s in self.shards.values())

    @property
    def byte_size(self) -> int:
        return sum(s.recon.byte_size for s in self.shards.values())
