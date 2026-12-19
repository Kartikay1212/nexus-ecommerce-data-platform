"""Publish synthetic orders and consume them with at-least-once delivery."""
import argparse
import base64
from datetime import datetime, timezone
import json
import os
import time

from nexus.events import generate_orders
from nexus.ingest import INSERT, validate

ORDERS = "nexus.orders"
DLQ = "nexus.orders.dlq"


def publish(producer, topic, records, timeout=30):
    """Queue records and require an acknowledged delivery for every record."""
    errors = []
    acknowledged = 0

    def delivered(error, message):
        nonlocal acknowledged
        if error is not None:
            errors.append(str(error))
        else:
            acknowledged += 1

    count = 0
    for key, value in records:
        deadline = time.monotonic() + timeout
        while True:
            try:
                producer.produce(topic, key=key, value=value, on_delivery=delivered)
                count += 1
                break
            except BufferError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Kafka producer queue remained full")
                producer.poll(0.2)
        producer.poll(0)
        if errors:
            raise RuntimeError(f"Kafka delivery failed: {errors[0]}")
    remaining = producer.flush(timeout)
    if remaining or errors or acknowledged != count:
        raise RuntimeError(f"Kafka delivery incomplete: {acknowledged}/{count}, {errors[:1]}")
    return acknowledged


def order_records(count, seed, start):
    for event in generate_orders(count, seed, start):
        yield event["order_id"], json.dumps(event, separators=(",", ":"))


def process_message(connection, dlq_producer, message):
    """Persist valid events or acknowledge a DLQ record before returning."""
    raw = message.value()
    try:
        row = validate(json.loads(raw))
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        origin = f"{message.topic()}:{message.partition()}:{message.offset()}"
        envelope = {
            "source_topic": message.topic(),
            "source_partition": message.partition(),
            "source_offset": message.offset(),
            "reason": str(exc),
            "payload_base64": base64.b64encode(raw).decode("ascii") if raw is not None else None,
        }
        publish(dlq_producer, DLQ, [(origin, json.dumps(envelope))])
        return "rejected"
    with connection.transaction(), connection.cursor() as cur:
        cur.execute(INSERT, row)
        inserted = cur.rowcount == 1
    return "inserted" if inserted else "duplicate"


def consume(consumer, connection, dlq_producer, max_messages=None, idle_timeout=30):
    stats = dict(inserted=0, duplicate=0, rejected=0)
    consumer.subscribe([ORDERS])
    deadline = time.monotonic() + idle_timeout
    try:
        while max_messages is None or sum(stats.values()) < max_messages:
            message = consumer.poll(1.0)
            if message is None:
                if max_messages is not None and time.monotonic() >= deadline:
                    raise TimeoutError(f"Consumer stopped before target: {stats}")
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            outcome = process_message(connection, dlq_producer, message)
            offsets = consumer.commit(message=message, asynchronous=False)
            if not offsets or any(offset.error is not None for offset in offsets):
                raise RuntimeError(f"Offset commit failed: {offsets}")
            stats[outcome] += 1
            deadline = time.monotonic() + idle_timeout
            print(json.dumps({"partition": message.partition(), "offset": message.offset(),
                              "outcome": outcome}), flush=True)
    finally:
        consumer.close()
    return stats


def main():
    from confluent_kafka import Consumer, Producer
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default=os.getenv("NEXUS_KAFKA_BOOTSTRAP", "localhost:9092"))
    sub = parser.add_subparsers(dest="command", required=True)
    produce = sub.add_parser("produce")
    produce.add_argument("--count", type=int, default=10)
    produce.add_argument("--seed", type=int, default=42)
    produce.add_argument("--start", help="Timezone-aware ISO timestamp; reuse to replay a batch")
    load = sub.add_parser("consume")
    load.add_argument("--group", default="nexus-postgres-v1")
    load.add_argument("--max-messages", type=int)
    args = parser.parse_args()
    config = {"bootstrap.servers": args.bootstrap}
    producer = Producer({**config, "enable.idempotence": True, "acks": "all",
                         "message.timeout.ms": 30000})
    if args.command == "produce":
        if args.count < 0:
            parser.error("--count must be nonnegative")
        start = datetime.fromisoformat(args.start) if args.start else datetime.now(timezone.utc)
        count = publish(producer, ORDERS, order_records(args.count, args.seed, start))
        print(json.dumps({"acknowledged": count, "topic": ORDERS, "start": start.isoformat()}))
    else:
        import psycopg
        if args.max_messages is not None and args.max_messages < 1:
            parser.error("--max-messages must be positive")
        with psycopg.connect(os.environ["NEXUS_DATABASE_URL"]) as conn:
            consumer = Consumer({**config, "group.id": args.group, "auto.offset.reset": "earliest",
                                 "enable.auto.commit": False, "enable.auto.offset.store": False})
            try:
                print(json.dumps(consume(consumer, conn, producer, args.max_messages)))
            except KeyboardInterrupt:
                print("Consumer stopped; uncommitted messages can be replayed.")


if __name__ == "__main__":
    main()
