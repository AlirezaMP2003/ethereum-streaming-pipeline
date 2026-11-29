import json
import unittest

from datetime import datetime, timezone
from producer.serializer import serialize_transaction


class TransactionSerializerTests(unittest.TestCase):

    def setUp(self):

        self.record = {
            "hash": "0x" + "a" * 64,
            "block_number": 123456,
            "block_timestamp": datetime(
                2021, 5, 1, 3, 9, 24
            ),
            "transaction_index": 0,
            "from_address": "0x" + "b" * 40,
            "to_address": "0x" + "c" * 40,
            "value": 1000000000000000000,
            "gas": 21000,
            "gas_price": 20000000000,
        }

    def test_returns_utf8_bytes(self):

        result = serialize_transaction(self.record)

        self.assertIsInstance(result, bytes)

        result.decode("utf-8")

    def test_valid_json_output(self):

        result = serialize_transaction(self.record)

        message = json.loads(result)

        self.assertIsInstance(message, dict)

    def test_value_precision(self):

        result = serialize_transaction(self.record)

        message = json.loads(result)

        self.assertEqual(
            message["value"],
            "1000000000000000000",
        )

    def test_transaction_index_excluded(self):

        result = serialize_transaction(self.record)

        message = json.loads(result)

        self.assertNotIn(
            "transaction_index",
            message,
        )

    def test_null_recipient(self):

        self.record["to_address"] = "None"

        result = serialize_transaction(self.record)

        message = json.loads(result)

        self.assertIsNone(
            message["to_address"]
        )

    def test_deterministic_output_with_fixed_time(self):

        fixed_time = datetime(
            2026, 11, 29, 12, 0, 0,
            tzinfo=timezone.utc,
        )

        first = serialize_transaction(
            self.record,
            ingestion_time=fixed_time,
        )

        second = serialize_transaction(
            self.record,
            ingestion_time=fixed_time,
        )

        self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()
