"""Incrementally merge Olist order snapshots, without assuming a source update timestamp."""
import argparse
import csv
from datetime import datetime
import json
import os
from pathlib import Path

FIELDS = ('order_id', 'customer_id', 'order_status', 'order_purchase_timestamp')
UPSERT = """INSERT INTO raw.olist_orders AS target
(order_id,customer_id,order_status,purchased_at,payload)
VALUES (%s,%s,%s,%s,%s::jsonb)
ON CONFLICT (order_id) DO UPDATE SET
customer_id=EXCLUDED.customer_id, order_status=EXCLUDED.order_status,
purchased_at=EXCLUDED.purchased_at, payload=EXCLUDED.payload, updated_at=CURRENT_TIMESTAMP
WHERE target.payload IS DISTINCT FROM EXCLUDED.payload"""


def parse_order(row):
    if None in row or any(value is None for value in row.values()):
        raise ValueError('malformed CSV row')
    if any(not row.get(field, '').strip() for field in FIELDS):
        raise ValueError('missing required field')
    stamp = datetime.fromisoformat(row['order_purchase_timestamp'])
    if stamp.tzinfo is not None:
        raise ValueError('expected source-local timestamp')
    return (row['order_id'], row['customer_id'], row['order_status'], stamp,
            json.dumps(row, sort_keys=True, ensure_ascii=False))


def load_orders(conn, source: Path):
    stats = dict(read=0, changed=0, unchanged=0)
    with source.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream)
        if not reader.fieldnames or not set(FIELDS).issubset(reader.fieldnames):
            raise ValueError('missing required CSV columns')
        if len(set(reader.fieldnames)) != len(reader.fieldnames):
            raise ValueError('duplicate CSV columns')
        with conn.transaction(), conn.cursor() as cur:
            for row in reader:
                stats['read'] += 1
                try:
                    values = parse_order(row)
                except (ValueError, TypeError) as exc:
                    raise ValueError(f'CSV line {reader.line_num}: {exc}') from exc
                cur.execute(UPSERT, values)
                stats['changed' if cur.rowcount else 'unchanged'] += 1
    return stats


def main():
    import psycopg
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('source', type=Path)
    args = parser.parse_args()
    with psycopg.connect(os.environ['NEXUS_DATABASE_URL']) as conn:
        print(json.dumps(load_orders(conn, args.source)))


if __name__ == '__main__':
    main()
