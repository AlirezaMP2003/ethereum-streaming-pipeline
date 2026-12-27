import json
import unittest

from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from transaction_schema import parse_kafka_transactions


class TransactionSchemaTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = (
            SparkSession.builder
            .appName("EthereumTransactionSchemaTests")
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel("WARN")

        base = {
            "hash": "0x" + "a" * 64,
            "block_number": 12345787,
            "block_timestamp": "2021-05-01T03:09:24",
            "from_address": "0x" + "b" * 40,
            "to_address": "0x" + "c" * 40,
            "value": "20811209609999998976",
            "gas": 63000,
            "gas_price": 705900000000,
            "ingestion_time": (
                "2026-12-26T07:38:49.631794+00:00"
            ),
        }

        missing_recipient = dict(base)
        del missing_recipient["to_address"]

        cases = {
            "valid": base,
            "null_recipient": {
                **base,
                "to_address": None,
            },
            "missing_field": missing_recipient,
            "invalid_wei": {
                **base,
                "value": "12.5",
            },
            "negative_wei": {
                **base,
                "value": "-100",
            },
            "wei_overflow": {
                **base,
                "value": "9" * 29,
            },
            "invalid_event_time": {
                **base,
                "block_timestamp": "not-a-timestamp",
            },
            "invalid_recipient": {
                **base,
                "to_address": "None",
            },
            "invalid_gas_price": {
                **base,
                "gas_price": -1,
            },
            "malformed_json": "{invalid json",
        }

        records = []

        for offset, (name, payload) in enumerate(cases.items()):

            if isinstance(payload, dict):
                payload = json.dumps(payload)

            records.append((
                name.encode("utf-8"),
                payload.encode("utf-8"),
                "schema-test",
                0,
                offset,
                datetime.now(timezone.utc),
            ))

        kafka_df = cls.spark.createDataFrame(
            records,
            schema=(
                "key binary, value binary, "
                "topic string, partition int, "
                "offset long, timestamp timestamp"
            ),
        )

        parsed = parse_kafka_transactions(kafka_df)

        cls.parsed_schema = parsed.schema

        rows = (
            parsed
            .withColumn(
                "event_time_text",
                F.date_format(
                    "event_time",
                    "yyyy-MM-dd HH:mm:ss",
                ),
            )
            .collect()
        )

        cls.rows = {
            row["kafka_key"]: row
            for row in rows
        }

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_valid_transaction(self):
        self.assertTrue(self.rows["valid"]["is_valid"])

    def test_wei_decimal_type(self):
        self.assertEqual(
            self.parsed_schema["value_wei"].dataType,
            DecimalType(28, 0),
        )

    def test_wei_precision(self):
        self.assertEqual(
            self.rows["valid"]["value_wei"],
            Decimal("20811209609999998976"),
        )

    def test_event_time_conversion(self):
        self.assertEqual(
            self.rows["valid"]["event_time_text"],
            "2021-05-01 03:09:24",
        )

    def test_nullable_recipient(self):
        self.assertTrue(
            self.rows["null_recipient"]["is_valid"]
        )

    def test_missing_required_field(self):
        self.assertEqual(
            self.rows["missing_field"]["invalid_reason"],
            "missing_required_field",
        )

    def test_invalid_wei(self):
        self.assertEqual(
            self.rows["invalid_wei"]["invalid_reason"],
            "invalid_wei_value",
        )

    def test_negative_wei(self):
        self.assertFalse(
            self.rows["negative_wei"]["is_valid"]
        )

    def test_wei_overflow(self):
        self.assertEqual(
            self.rows["wei_overflow"]["invalid_reason"],
            "invalid_wei_value",
        )

    def test_invalid_event_time(self):
        self.assertEqual(
            self.rows["invalid_event_time"]["invalid_reason"],
            "invalid_event_time",
        )

    def test_invalid_recipient(self):
        self.assertEqual(
            self.rows["invalid_recipient"]["invalid_reason"],
            "invalid_recipient",
        )

    def test_invalid_gas_price(self):
        self.assertEqual(
            self.rows["invalid_gas_price"]["invalid_reason"],
            "invalid_gas_price",
        )

    def test_malformed_json(self):
        self.assertEqual(
            self.rows["malformed_json"]["invalid_reason"],
            "malformed_json",
        )

    def test_kafka_metadata_preserved(self):
        self.assertEqual(
            self.rows["valid"]["kafka_offset"],
            0,
        )
        self.assertEqual(
            self.rows["valid"]["kafka_topic"],
            "schema-test",
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)