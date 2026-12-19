"""Validate JSONL order events and load them transactionally into PostgreSQL."""
import json
from datetime import datetime
from pathlib import Path
from uuid import UUID

INSERT = '''INSERT INTO raw.order_events (event_id,event_time,schema_version,payload)
VALUES (%s,%s,%s,%s::jsonb) ON CONFLICT (event_id) DO NOTHING'''


def validate(event):
    if not isinstance(event, dict):
        raise ValueError('expected object')
    if event.get('event_type') != 'order_created' or type(event.get('schema_version')) is not int or event['schema_version'] != 1:
        raise ValueError('unsupported event contract')
    UUID(event['event_id'])
    stamp = datetime.fromisoformat(event['event_time'].replace('Z', '+00:00'))
    if stamp.utcoffset() is None:
        raise ValueError('timezone required')
    for field in ('order_id', 'customer_id', 'product_id'):
        if not isinstance(event.get(field), str) or not event[field].strip():
            raise ValueError(f'invalid {field}')
    for field in ('quantity', 'unit_price_minor', 'total_minor'):
        if type(event.get(field)) is not int or event[field] <= 0:
            raise ValueError(f'invalid {field}')
    if event['total_minor'] != event['quantity'] * event['unit_price_minor'] or event.get('currency') != 'INR':
        raise ValueError('invalid amount or currency')
    return event['event_id'], stamp, 1, json.dumps(event, allow_nan=False)


def ingest(connection, source: Path, quarantine: Path):
    if source.resolve() == quarantine.resolve():
        raise ValueError('source and quarantine must differ')
    quarantine.parent.mkdir(parents=True, exist_ok=True)
    stats = dict(read=0, inserted=0, duplicates=0, rejected=0)
    with source.open(encoding='utf-8') as stream, quarantine.open('w', encoding='utf-8') as bad, connection.transaction(), connection.cursor() as cur:
        for number, line in enumerate(stream, 1):
            stats['read'] += 1
            try:
                row = validate(json.loads(line))
            except (ValueError, TypeError, KeyError, AttributeError) as exc:
                bad.write(json.dumps({'line': number, 'reason': str(exc), 'raw': line.rstrip('\n')}) + '\n')
                stats['rejected'] += 1
                continue
            cur.execute(INSERT, row)
            stats['inserted' if cur.rowcount == 1 else 'duplicates'] += 1
    return stats


def main():
    import argparse
    import os
    import psycopg
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('source', type=Path)
    parser.add_argument('--quarantine', type=Path, default=Path('data/quarantine/orders.jsonl'))
    args = parser.parse_args()
    with psycopg.connect(os.environ['NEXUS_DATABASE_URL']) as conn:
        print(json.dumps(ingest(conn, args.source, args.quarantine)))


if __name__ == '__main__':
    main()
