import json
from unittest import TestCase
from unittest.mock import MagicMock, Mock
from nexus.events import generate_orders
from nexus.streaming import publish, process_message, consume, ORDERS, DLQ


def message(value):
    msg = Mock()
    msg.value.return_value = value
    msg.topic.return_value = ORDERS
    msg.partition.return_value = 0
    msg.offset.return_value = 7
    msg.error.return_value = None
    return msg


class StreamingTests(TestCase):
    def producer(self):
        producer = Mock()
        producer.produce.side_effect = lambda *a, **kw: kw["on_delivery"](None, None)
        producer.flush.return_value = 0
        return producer

    def test_acknowledgement(self):
        self.assertEqual(publish(self.producer(), ORDERS, [("key", "value")]), 1)

    def test_delivery_failure(self):
        producer = self.producer()
        producer.produce.side_effect = lambda *a, **kw: kw["on_delivery"]("failure", None)
        with self.assertRaises(RuntimeError):
            publish(producer, ORDERS, [("key", "value")])

    def test_valid_and_duplicate(self):
        conn = MagicMock()
        cur = conn.cursor.return_value.__enter__.return_value
        msg = message(json.dumps(next(generate_orders(1))).encode())
        cur.rowcount = 1
        self.assertEqual(process_message(conn, self.producer(), msg), "inserted")
        cur.rowcount = 0
        self.assertEqual(process_message(conn, self.producer(), msg), "duplicate")

    def test_invalid_goes_to_dlq(self):
        conn, producer = MagicMock(), self.producer()
        self.assertEqual(process_message(conn, producer, message(b"not-json")), "rejected")
        self.assertEqual(producer.produce.call_args.args[0], DLQ)
        conn.transaction.assert_not_called()

    def test_database_failure_does_not_commit(self):
        conn, consumer = MagicMock(), Mock()
        consumer.poll.return_value = message(json.dumps(next(generate_orders(1))).encode())
        conn.cursor.return_value.__enter__.return_value.execute.side_effect = RuntimeError("db unavailable")
        with self.assertRaises(RuntimeError):
            consume(consumer, conn, self.producer(), max_messages=1)
        consumer.commit.assert_not_called()
        consumer.close.assert_called_once()

    def test_success_commits(self):
        conn, consumer = MagicMock(), Mock()
        msg = message(json.dumps(next(generate_orders(1))).encode())
        consumer.poll.return_value = msg
        conn.cursor.return_value.__enter__.return_value.rowcount = 1
        consumer.commit.return_value = [Mock(error=None)]
        self.assertEqual(consume(consumer, conn, self.producer(), max_messages=1)["inserted"], 1)
        consumer.commit.assert_called_once_with(message=msg, asynchronous=False)
