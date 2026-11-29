import unittest
from datetime import datetime, timezone
from producer.schema import build_transaction_message


class TransactionSchemaTests(unittest.TestCase):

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

    def test_required_fields(self):

        message = build_transaction_message(
            self.record
        )

        self.assertEqual(
            set(message.keys()),
            {
                "hash",
                "block_number",
                "block_timestamp",
                "from_address",
                "to_address",
                "value",
                "gas",
                "gas_price",
                "ingestion_time",
            },
        )

    def test_transaction_index_is_not_serialized(self):

        message = build_transaction_message(
            self.record
        )

        self.assertNotIn(
            "transaction_index",
            message,
        )

    def test_value_is_serialized_as_string(self):

        message = build_transaction_message(
            self.record
        )

        self.assertEqual(
            message["value"],
            "1000000000000000000",
        )

    def test_missing_recipient(self):

        self.record["to_address"] = "None"

        message = build_transaction_message(
            self.record
        )

        self.assertIsNone(
            message["to_address"]
        )

    def test_ingestion_time_is_utc(self):

        message = build_transaction_message(
            self.record
        )

        self.assertTrue(
            message["ingestion_time"].endswith("+00:00")
        )

    def test_original_timestamp_is_preserved(self):

        message = build_transaction_message(
            self.record
        )

        self.assertEqual(
            message["block_timestamp"],
            "2021-05-01T03:09:24",
        )


if __name__ == "__main__":
    unittest.main()
