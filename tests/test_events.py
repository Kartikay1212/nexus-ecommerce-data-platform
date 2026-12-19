import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from nexus.events import generate_orders


class OrderEventsTests(unittest.TestCase):
    def test_reproducible(self):
        self.assertEqual(list(generate_orders(20)), list(generate_orders(20)))

    def test_different_seed_changes_identity(self):
        self.assertNotEqual(next(generate_orders(1, 1))["event_id"], next(generate_orders(1, 2))["event_id"])

    def test_unique_ids_and_amounts(self):
        events = list(generate_orders(1000))
        self.assertEqual(len({e["event_id"] for e in events}), 1000)
        for e in events:
            self.assertEqual(e["total_minor"], e["quantity"] * e["unit_price_minor"])
            self.assertGreater(e["total_minor"], 0)
            self.assertEqual(e["currency"], "INR")

    def test_event_times(self):
        events = list(generate_orders(3))
        times = [datetime.fromisoformat(e["event_time"]) for e in events]
        self.assertEqual(times[1] - times[0], timedelta(seconds=1))
        self.assertEqual(times[0].utcoffset(), timedelta(0))

    def test_invalid_arguments(self):
        with self.assertRaises(ValueError):
            list(generate_orders(-1))
        with self.assertRaises(ValueError):
            list(generate_orders(1, start=datetime(2025, 1, 1)))
        self.assertEqual(list(generate_orders(0)), [])

    def test_cli_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "nested" / "events.jsonl"
            subprocess.run([sys.executable, "-m", "nexus", "generate", "--count", "3", "--output", str(output)], check=True, capture_output=True, env=os.environ.copy())
            events = [json.loads(line) for line in output.read_text().splitlines()]
            self.assertEqual(len(events), 3)
            self.assertEqual(events, list(generate_orders(3)))


if __name__ == "__main__":
    unittest.main()
