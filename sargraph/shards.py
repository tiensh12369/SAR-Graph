# Time x partition delta shards, shard synopses, and the historical shard store.
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Set, Tuple

from .events import Event, vertex_id_for_home
from .partitioning import HashVertexPartitioner, time_block


@dataclass
class ShardSynopsis:
    vertex_labels: Set[str] = field(default_factory=set)
    edge_types: Set[str] = field(default_factory=set)
    relation_signatures: Set[Tuple[str, str, str]] = field(default_factory=set)
    numeric_minmax: Dict[str, Tuple[float, float]] = field(default_factory=dict)
    categorical_values: Dict[str, Set[str]] = field(default_factory=dict)

    def update_numeric(self, key: str, value: Any) -> None:
        if not isinstance(value, (int, float)):
            return
        if key not in self.numeric_minmax:
            self.numeric_minmax[key] = (float(value), float(value))
        else:
            lo, hi = self.numeric_minmax[key]
            self.numeric_minmax[key] = (min(lo, float(value)), max(hi, float(value)))

    def update_categorical(self, key: str, value: Any) -> None:
        if isinstance(value, str):
            self.categorical_values.setdefault(key, set()).add(value)


@dataclass
class ReconstructionMetadata:
    anchor_ref: str
    delta_count: int = 0
    byte_size: int = 0


@dataclass
class Shard:
    time_block_id: int
    partition_id: int
    start_t: int
    end_t: int
    events: List[Event] = field(default_factory=list)
    synopsis: ShardSynopsis = field(default_factory=ShardSynopsis)
    boundary_partitions: Set[int] = field(default_factory=set)
    recon: ReconstructionMetadata = field(default_factory=lambda: ReconstructionMetadata(anchor_ref=""))

    @property
    def shard_id(self) -> str:
        return f"T{self.time_block_id}_P{self.partition_id}"

    def add_event(self, event: Event, partitioner: HashVertexPartitioner) -> None:
        self.events.append(event)
        self.recon.delta_count += 1
        # Approximate serialized event size for smoke-test metrics.
        self.recon.byte_size += 64 + sum(len(str(k)) + len(str(v)) for k, v in event.attrs.items())

        if event.is_vertex_event():
            if event.label:
                self.synopsis.vertex_labels.add(event.label)
            for k, v in event.attrs.items():
                self.synopsis.update_numeric(k, v)
                self.synopsis.update_categorical(k, v)

        if event.is_edge_event():
            if event.edge_type:
                self.synopsis.edge_types.add(event.edge_type)
            src_label = str(event.attrs.get("src_label", "*"))
            dst_label = str(event.attrs.get("dst_label", "*"))
            if event.edge_type:
                self.synopsis.relation_signatures.add((src_label, event.edge_type, dst_label))
            for k, v in event.attrs.items():
                self.synopsis.update_numeric(k, v)
                self.synopsis.update_categorical(k, v)
            if event.dst is not None:
                dst_p = partitioner.home(event.dst)
                if dst_p != self.partition_id:
                    self.boundary_partitions.add(dst_p)


class HistoricalShardStore:
    def __init__(self, num_partitions: int, block_size: int, anchor_interval_blocks: int = 5):
        self.partitioner = HashVertexPartitioner(num_partitions)
        self.block_size = block_size
        self.anchor_interval_blocks = anchor_interval_blocks
        self.shards: Dict[Tuple[int, int], Shard] = {}

    def _anchor_ref(self, block_id: int, partition_id: int) -> str:
        anchor_block = (block_id // self.anchor_interval_blocks) * self.anchor_interval_blocks
        anchor_time = anchor_block * self.block_size
        return f"A_P{partition_id}_t{anchor_time}"

    def add_events(self, events: Iterable[Event]) -> None:
        for ev in events:
            p = self.partitioner.home(vertex_id_for_home(ev))
            b = time_block(ev.t, self.block_size)
            key = (b, p)
            if key not in self.shards:
                self.shards[key] = Shard(
                    time_block_id=b,
                    partition_id=p,
                    start_t=b * self.block_size,
                    end_t=(b + 1) * self.block_size - 1,
                    recon=ReconstructionMetadata(anchor_ref=self._anchor_ref(b, p)),
                )
            self.shards[key].add_event(ev, self.partitioner)

    def all_shards(self) -> List[Shard]:
        return list(self.shards.values())
