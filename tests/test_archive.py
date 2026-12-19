import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock
from nexus.archive import archive_file


class ArchiveTests(unittest.TestCase):
    def test_content_addressed_replay(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/'orders.jsonl'
            payload = b'{"order_id":"1"}\n'
            path.write_bytes(payload)
            client = Mock()
            bodies = []
            client.put_object.side_effect = lambda **kw: bodies.append(kw['Body'].read())
            first = archive_file(client, 'raw', path, '2025-01-01')
            second = archive_file(client, 'raw', path, '2025-01-01')
            self.assertEqual(first, second)
            self.assertEqual(first['sha256'], hashlib.sha256(payload).hexdigest())
            self.assertEqual(first['key'], 'raw/orders/dt=2025-01-01/'+first['sha256']+'.jsonl')
            self.assertEqual(bodies, [payload, payload])

    def test_invalid_partition(self):
        with self.assertRaises(ValueError):
            archive_file(Mock(), 'raw', Path('unused'), '../invalid')
