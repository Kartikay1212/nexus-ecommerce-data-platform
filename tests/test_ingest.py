import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import MagicMock
from nexus.events import generate_orders
from nexus.ingest import validate, ingest


class IngestionTests(unittest.TestCase):
    def test_valid(self):
        event = next(generate_orders(1))
        self.assertEqual(validate(event)[0], event['event_id'])

    def test_invalid_amount(self):
        event = next(generate_orders(1))
        event['total_minor'] += 1
        with self.assertRaises(ValueError):
            validate(event)

    def test_invalid_time(self):
        event = next(generate_orders(1))
        event['event_time'] = '2025-01-01T00:00:00'
        with self.assertRaises(ValueError):
            validate(event)

    def test_load_duplicate_and_quarantine(self):
        event = json.dumps(next(generate_orders(1)))
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        def execute(*args):
            cur.rowcount = int(cur.execute.call_count == 1)
        cur.execute.side_effect = execute
        with TemporaryDirectory() as tmp:
            src, bad = Path(tmp)/'source', Path(tmp)/'bad'
            src.write_text(event+'\n'+event+'\nnot json\n')
            self.assertEqual(ingest(conn, src, bad), dict(read=3, inserted=1, duplicates=1, rejected=1))
            self.assertEqual(json.loads(bad.read_text())['line'], 3)
