# Temporal property graph event model.
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional


@dataclass(frozen=True)
class Event:
    """Temporal property graph event.

    Only valid-time events are supported.
    Edge events are stored at the source-home partition.
    """

    t: int
    op: str
    object_id: str
    src: Optional[str] = None
    dst: Optional[str] = None
    label: Optional[str] = None
    edge_type: Optional[str] = None
    attrs: Dict[str, Any] = field(default_factory=dict)

    def is_vertex_event(self) -> bool:
        return self.op in {"ADDV", "DELV", "UPDV"}

    def is_edge_event(self) -> bool:
        return self.op in {"ADDE", "DELE", "UPDE"}


def vertex_id_for_home(event: Event) -> str:
    if event.is_vertex_event():
        return event.object_id
    if event.is_edge_event() and event.src is not None:
        return event.src
    raise ValueError(f"Cannot determine home vertex for event: {event}")
