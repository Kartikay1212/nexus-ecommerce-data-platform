"""Run only against a dedicated disposable NEXUS test database."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
import psycopg
from nexus.events import generate_orders
from nexus.ingest import ingest
from nexus.historical import load_orders


class PostgresTests(unittest.TestCase):
    def setUp(self):
        self.conn = psycopg.connect(os.environ['NEXUS_TEST_DATABASE_URL'])
        self.addCleanup(self.conn.close)
        if self.conn.info.dbname != 'nexus_test':
            raise RuntimeError('integration tests require nexus_test')
        with self.conn.transaction():
            for path in sorted(Path('sql').glob('*.sql')):
                self.conn.execute(path.read_text())
            self.conn.execute('TRUNCATE raw.order_events, raw.olist_orders')

    def test_event_replay(self):
        with TemporaryDirectory() as tmp:
            source, bad = Path(tmp)/'orders.jsonl', Path(tmp)/'bad.jsonl'
            source.write_text(''.join(json.dumps(e)+'\n' for e in generate_orders(100))+'bad\n')
            self.assertEqual(ingest(self.conn, source, bad), dict(read=101,inserted=100,duplicates=0,rejected=1))
            self.assertEqual(ingest(self.conn, source, bad), dict(read=101,inserted=0,duplicates=100,rejected=1))
            self.assertEqual(self.conn.execute('SELECT count(*) FROM raw.order_events').fetchone()[0],100)

    def test_historical_incremental_merge(self):
        with TemporaryDirectory() as tmp:
            source = Path(tmp)/'orders.csv'
            header = 'order_id,customer_id,order_status,order_purchase_timestamp\n'
            source.write_text(header+'o1,c1,created,2018-01-01 09:30:00\n')
            self.assertEqual(load_orders(self.conn,source)['changed'],1)
            self.assertEqual(load_orders(self.conn,source)['unchanged'],1)
            source.write_text(header+'o1,c1,delivered,2018-01-01 09:30:00\no2,c2,created,2018-01-02 10:00:00\n')
            self.assertEqual(load_orders(self.conn,source)['changed'],2)
            self.assertEqual(self.conn.execute('SELECT order_status FROM raw.olist_orders WHERE order_id=%s',('o1',)).fetchone()[0],'delivered')
            self.assertEqual(self.conn.execute('SELECT count(*) FROM raw.olist_orders').fetchone()[0],2)

    def test_bad_snapshot_rolls_back(self):
        with TemporaryDirectory() as tmp:
            source = Path(tmp)/'orders.csv'
            source.write_text('order_id,customer_id,order_status,order_purchase_timestamp\no1,c1,created,2018-01-01 09:30:00\no2,c2,created,invalid\n')
            with self.assertRaises(ValueError):
                load_orders(self.conn,source)
            self.assertEqual(self.conn.execute('SELECT count(*) FROM raw.olist_orders').fetchone()[0],0)
