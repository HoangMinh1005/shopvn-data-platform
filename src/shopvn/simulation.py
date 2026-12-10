"""Deterministic synthetic traffic profiles for the isolated v1 order stream."""

import random
from collections.abc import Iterator
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from shopvn.contracts.simulated_orders import STATUS, event_id

VN = ZoneInfo("Asia/Ho_Chi_Minh")
WEEKLY_VOLUMES = (60, 72, 68, 210, 82, 74, 65)
CHANNEL_SCALE_ORDERS = 128_000
MAX_ORDERS = 150_000


def events(seed, orders, now, *, exercise=False, first=0, scenario=False, spread=False) -> Iterator[dict]:
    randomizer = random.Random(f"{seed}:{first}" if spread else seed)
    min_price, max_price = (45, 1800) if scenario else (100, 10000)
    for i in range(first, first + orders):
        oid = f"sim-{seed}-{i}"
        items = [{"product_id": p, "quantity": randomizer.randint(1, 5),
                  "unit_price_vnd": randomizer.randint(min_price, max_price) * 1000}
                 for p in randomizer.sample(range(1, 2001), randomizer.randint(1, 4))]
        sequence = (1, 3, 2) if exercise and i == first else (1, 2, 3)
        # Keep the original hourly profile byte-compatible. The channel-scale profile
        # spreads completions over local business hours without crossing midnight.
        shift = timedelta(minutes=i % 660) if spread else timedelta()
        for v in sequence:
            value = dict(schema_version=1, event_id=event_id(oid, v), event_type="order_snapshot",
                         order_id=oid, version=v, status=STATUS[v], data_origin="simulated",
                         source_system="simulator/shopvn", event_at=(now - timedelta(hours=4-v) - shift).isoformat(),
                         produced_at=now.isoformat(), items=items)
            yield value
            if exercise and i == first and v == 2:
                yield value
            if exercise and i == first + 1 and v == 3:
                yield dict(value, items=[dict(items[0], quantity=items[0]["quantity"] + 1), *items[1:]])


def weekly_events(seed, end, *, exercise=False):
    first = 0
    for index, count in enumerate(WEEKLY_VOLUMES):
        yield from events(seed, count, end - timedelta(days=6-index), exercise=exercise and index == 3,
                          first=first, scenario=True)
        first += count


def channel_volumes(total: int) -> tuple[int, ...]:
    """Allocate an exact 30-day total; preserve weekday variation and a triple peak."""
    if not 300 <= total <= MAX_ORDERS:
        raise ValueError(f"Channel profile requires 300–{MAX_ORDERS:,} orders")
    weights = [90, 100, 96, 110, 106, 92, 88] * 4 + [105, 93]
    weights[6] = 300
    divisor = sum(weights)
    counts = [total * w // divisor for w in weights]
    remainder = total - sum(counts)
    priorities = sorted(range(30), key=lambda i: (-(total * weights[i] % divisor), i))
    for index in priorities[:remainder]:
        counts[index] += 1
    return tuple(counts)


def channel_events(seed: int, end: datetime, total: int):
    first = 0
    end = end.astimezone(VN).replace(hour=22, minute=0, second=0, microsecond=0)
    for index, count in enumerate(channel_volumes(total)):
        # Different random draws each day; the public v1 ID still uses the supplied seed.
        yield from events(seed, count, end - timedelta(days=29-index), first=first, scenario=True, spread=True)
        first += count
