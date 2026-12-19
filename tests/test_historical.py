import unittest
from nexus.historical import parse_order


class HistoricalTests(unittest.TestCase):
    def setUp(self):
        self.row = dict(order_id='o1', customer_id='c1', order_status='delivered',
                        order_purchase_timestamp='2018-01-01 09:30:00')

    def test_parse(self):
        result = parse_order(self.row)
        self.assertEqual(result[:3], ('o1','c1','delivered'))
        self.assertIsNone(result[3].tzinfo)

    def test_missing(self):
        self.row['order_id'] = ''
        with self.assertRaises(ValueError):
            parse_order(self.row)

    def test_invalid_time(self):
        self.row['order_purchase_timestamp'] = 'invalid'
        with self.assertRaises(ValueError):
            parse_order(self.row)
