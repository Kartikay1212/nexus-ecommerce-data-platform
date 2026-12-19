"""Deterministic synthetic order events for development and tests."""
from datetime import datetime, timedelta, timezone
import random
from typing import Iterator
from uuid import NAMESPACE_URL, uuid5

DEFAULT_START = datetime(2025, 1, 1, tzinfo=timezone.utc)


def generate_orders(count: int, seed: int = 42, start: datetime = DEFAULT_START) -> Iterator[dict]:
    if count < 0:
        raise ValueError("count must be nonnegative")
    if start.utcoffset() is None:
        raise ValueError("start must be timezone-aware")
    start = start.astimezone(timezone.utc)
    rng = random.Random(seed)
    for index in range(count):
        quantity = rng.randint(1, 5)
        unit_price = rng.randint(100, 100_000)
        event_id = str(uuid5(NAMESPACE_URL, f"nexus/order/{seed}/{start.isoformat()}/{index}"))
        yield {
            "event_id": event_id,
            "event_type": "order_created",
            "schema_version": 1,
            "event_time": (start + timedelta(seconds=index)).isoformat(),
            "order_id": f"ORD-{event_id}",
            "customer_id": f"CUS-{rng.randint(1, 1000):04d}",
            "product_id": f"SKU-{rng.randint(1, 250):04d}",
            "quantity": quantity,
            "unit_price_minor": unit_price,
            "total_minor": unit_price * quantity,
            "currency": "INR",
        }
