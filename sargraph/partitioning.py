# Hash-based vertex-home partitioning and time-block assignment.
from __future__ import annotations

import hashlib


class HashVertexPartitioner:
    def __init__(self, num_partitions: int):
        if num_partitions <= 0:
            raise ValueError("num_partitions must be positive")
        self.num_partitions = num_partitions

    def home(self, vertex_id: str) -> int:
        digest = hashlib.md5(vertex_id.encode("utf-8")).hexdigest()
        return int(digest, 16) % self.num_partitions


def time_block(t: int, block_size: int) -> int:
    if block_size <= 0:
        raise ValueError("block_size must be positive")
    return t // block_size
