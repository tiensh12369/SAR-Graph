# Seeded synthetic evolving property graph generator.
from __future__ import annotations

import random
from typing import List

from .events import Event


def generate_events(num_vertices=800, num_events=50000, max_time=999, seed=7) -> List[Event]:
    rng = random.Random(seed)
    labels = ["Account", "Merchant", "Device", "User"]
    edge_types = ["TRANSFER", "OWNS", "USES", "FOLLOWS"]
    countries = ["KR", "US", "JP", "CN", "SG"]
    vertices = [f"v{i}" for i in range(num_vertices)]

    events: List[Event] = []

    # Initial vertex events.
    for v in vertices:
        label = rng.choice(labels)
        country = rng.choice(countries)
        events.append(Event(t=0, op="ADDV", object_id=v, label=label, attrs={"label": label, "country": country}))

    for i in range(num_events):
        t = rng.randint(1, max_time)
        src = rng.choice(vertices)
        dst = rng.choice(vertices)
        while dst == src:
            dst = rng.choice(vertices)
        src_label = rng.choice(labels)
        dst_label = rng.choice(labels)
        edge_type = rng.choices(edge_types, weights=[0.35, 0.15, 0.2, 0.3], k=1)[0]
        amount = int(rng.expovariate(1 / 4000)) + rng.randint(0, 2000)
        country = rng.choice(countries)
        events.append(
            Event(
                t=t,
                op="ADDE",
                object_id=f"e{i}",
                src=src,
                dst=dst,
                edge_type=edge_type,
                attrs={
                    "src_label": src_label,
                    "dst_label": dst_label,
                    "amount": amount,
                    "country": country,
                },
            )
        )
        if i % 11 == 0:
            # Attribute updates generate additional noise.
            events.append(
                Event(
                    t=min(max_time, t + rng.randint(0, 5)),
                    op="UPDE",
                    object_id=f"e{i}",
                    src=src,
                    dst=dst,
                    edge_type=edge_type,
                    attrs={
                        "src_label": src_label,
                        "dst_label": dst_label,
                        "amount": amount + rng.randint(100, 9000),
                        "country": country,
                    },
                )
            )
        if i % 29 == 0:
            events.append(Event(t=min(max_time, t + rng.randint(1, 20)), op="DELE", object_id=f"e{i}", src=src, dst=dst, edge_type=edge_type))

    return sorted(events, key=lambda e: e.t)


def generate_update_batch(
    batch_id: int,
    start_t: int,
    num_vertices: int = 800,
    num_events: int = 5000,
    span: int = 50,
    seed: int = 100,
) -> List[Event]:
    """Generate append-heavy update events after the historical bulk load."""
    rng = random.Random(seed + batch_id)
    labels = ["Account", "Merchant", "Device", "User"]
    edge_types = ["TRANSFER", "OWNS", "USES", "FOLLOWS"]
    countries = ["KR", "US", "JP", "CN", "SG"]
    vertices = [f"v{i}" for i in range(num_vertices)]
    events: List[Event] = []
    for i in range(num_events):
        t = start_t + rng.randint(0, span - 1)
        src = rng.choice(vertices)
        dst = rng.choice(vertices)
        while dst == src:
            dst = rng.choice(vertices)
        src_label = rng.choice(labels)
        dst_label = rng.choice(labels)
        edge_type = rng.choices(edge_types, weights=[0.35, 0.15, 0.2, 0.3], k=1)[0]
        amount = int(rng.expovariate(1 / 4000)) + rng.randint(0, 3000)
        country = rng.choice(countries)
        if i % 17 == 0:
            op = "UPDE"
        elif i % 43 == 0:
            op = "DELE"
        else:
            op = "ADDE"
        events.append(
            Event(
                t=t,
                op=op,
                object_id=f"ub{batch_id}_e{i}",
                src=src,
                dst=dst,
                edge_type=edge_type,
                attrs={"src_label": src_label, "dst_label": dst_label, "amount": amount, "country": country},
            )
        )
    return sorted(events, key=lambda e: e.t)


def build_anchor_event_stream() -> List[Event]:
    # Stable historical load + append-heavy update batches.  This lets anchor
    # strategies see both old history and a bursty recent tail.
    events = generate_events(num_vertices=1000, num_events=60000, max_time=999, seed=77)
    for batch_id in range(1, 9):
        start_t = 1000 + (batch_id - 1) * 50
        events.extend(generate_update_batch(
            batch_id=batch_id,
            start_t=start_t,
            num_vertices=1000,
            num_events=3500,
            span=50,
            seed=3100 + batch_id,
        ))
    return sorted(events, key=lambda e: (e.t, e.object_id, e.op))
