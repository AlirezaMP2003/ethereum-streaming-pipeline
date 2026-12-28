import hashlib
import json
import unittest

from datetime import datetime, timedelta, timezone
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from advanced_window_analytics import (
    enrich_finalized_windows,
    build_advanced_kafka_output,
)

from window_aggregations import build_window_aggregates


A = "0x" + "a" * 40
B = "0x" + "b" * 40
X = "0x" + "c" * 40


def address(number):
    return f"0x{number:040x}"


def tx_hash(number):
    return f"0x{number:064x}"


class AdvancedWindowAnalyticsTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = (
            SparkSession.builder
            .appName("AdvancedWindowAnalyticsTests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel("ERROR")

        start = datetime(
            2021, 5, 1,
            tzinfo=timezone.utc,
        )

        middle = start + timedelta(seconds=10)
        end = middle + timedelta(seconds=10)

        first_transactions = []

        for i in range(12):

            first_transactions.append((
                tx_hash(i + 1),

                A if i < 3 else address(100 + i),

                X if i < 11 else None,

                Decimal(
                    "10000" if i == 0 else "100"
                ),

                1 if i == 0 else 1000,
            ))

        second_transactions = [
            (
                tx_hash(13),
                B,
                None,
                Decimal("0"),
                5,
            ),
            (
                tx_hash(14),
                B,
                None,
                Decimal("4"),
                7,
            ),
        ]

        records = [
            (
                start,
                middle,
                10,
                12,
                Decimal("11100"),
                Decimal("925.0000"),
                Decimal("916.7500"),
                1,
                1000,
                first_transactions,
            ),
            (
                middle,
                end,
                10,
                2,
                Decimal("4"),
                Decimal("2.0000"),
                Decimal("6.0000"),
                5,
                7,
                second_transactions,
            ),
        ]

        schema = """
            window_start timestamp,
            window_end timestamp,
            window_seconds int,
            tx_count long,
            total_value decimal(38,0),
            avg_value decimal(32,4),
            avg_gas_price decimal(24,4),
            min_gas_price long,
            max_gas_price long,
            transactions array<struct<
                hash:string,
                from_address:string,
                to_address:string,
                value_wei:decimal(28,0),
                gas_price:bigint
            >>
        """

        cls.finalized = cls.spark.createDataFrame(
            records,
            schema=schema,
        )

        cls.enriched = enrich_finalized_windows(
            cls.finalized
        ).cache()

        cls.results = {
            row.window_start.second: row

            for row in cls.enriched.collect()
        }

        output = build_advanced_kafka_output(
            cls.enriched,
            run_id="integration-test",
        ).collect()

        cls.messages = {
            json.loads(row.value)["window_start"]: (
                row.key,
                json.loads(row.value),
            )

            for row in output
        }

    @classmethod
    def tearDownClass(cls):

        cls.enriched.unpersist()

        cls.spark.stop()

    def test_base_aggregates_preserved(self):

        first = self.results[0]

        self.assertEqual(len(self.results), 2)
        self.assertEqual(first.tx_count, 12)

        self.assertEqual(
            first.total_value,
            Decimal("11100"),
        )

        self.assertEqual(
            first.avg_value,
            Decimal("925.0000"),
        )

        self.assertEqual(
            first.avg_gas_price,
            Decimal("916.7500"),
        )

        self.assertEqual(first.min_gas_price, 1)
        self.assertEqual(first.max_gas_price, 1000)

    def test_address_activity_integration(self):

        first = self.results[0]

        self.assertEqual(
            first.top_senders[0].address,
            A,
        )

        self.assertEqual(
            first.top_senders[0].tx_count,
            3,
        )

        self.assertEqual(
            first.top_recipients[0].address,
            X,
        )

        self.assertEqual(
            first.top_recipients[0].tx_count,
            11,
        )

    def test_anomaly_detection_integration(self):

        anomalies = self.results[0].anomalies

        value = anomalies["transaction_value"]

        self.assertEqual(value["count"], 1)

        self.assertEqual(
            value["samples"][0].observed_value,
            "10000",
        )

        gas = anomalies["gas_price"]

        self.assertEqual(gas["count"], 1)

        self.assertEqual(
            gas["samples"][0].direction,
            "low",
        )

    def test_null_recipients(self):

        second = self.results[10]

        self.assertEqual(
            second.top_recipients,
            [],
        )

        self.assertEqual(
            second.top_senders[0].tx_count,
            2,
        )

        self.assertEqual(
            second.anomalies[
                "transaction_value"
            ]["count"],
            0,
        )

    def test_json_contract(self):

        key, message = self.messages[
            "2021-05-01T00:00:00Z"
        ]

        self.assertEqual(
            message["schema_version"],
            2,
        )

        self.assertEqual(
            message["analysis_type"],
            "advanced_window_summary",
        )

        self.assertEqual(
            message["total_value"],
            "11100",
        )

        self.assertEqual(
            message["avg_value"],
            "925.0000",
        )

        self.assertEqual(
            message["avg_gas_price"],
            "916.7500",
        )

        self.assertIn("top_senders", message)
        self.assertIn("top_recipients", message)
        self.assertIn("anomalies", message)

        self.assertEqual(
            key,
            message["result_id"],
        )

        self.assertNotIn(
            "transactions",
            message,
        )

    def test_result_id(self):

        key, message = self.messages[
            "2021-05-01T00:00:00Z"
        ]

        identity = (
            "integration-test"
            "|advanced_window_summary"
            "|10"
            "|2021-05-01T00:00:00Z"
        )

        expected = hashlib.sha256(
            identity.encode("utf-8")
        ).hexdigest()

        self.assertEqual(key, expected)

        self.assertEqual(
            message["result_id"],
            expected,
        )

    def test_transaction_count_mismatch(self):

        invalid = self.finalized.withColumn(
            "tx_count",
            F.lit(999).cast("long"),
        )

        with self.assertRaises(ValueError):

            enrich_finalized_windows(
                invalid
            )

    def test_missing_columns(self):

        incomplete = self.finalized.drop(
            "transactions"
        )

        with self.assertRaises(ValueError):

            enrich_finalized_windows(
                incomplete
            )

    def test_window_aggregation_observations(self):

        transactions = (
            self.finalized
            .select(
                F.col("window_start")
                .alias("event_time"),

                F.explode("transactions")
                .alias("transaction"),
            )
            .select(
                "event_time",
                "transaction.*",
            )
            .withColumn(
                "is_valid",
                F.lit(True),
            )
        )

        invalid = (
            transactions
            .limit(1)
            .withColumn(
                "is_valid",
                F.lit(False),
            )
        )

        transactions = transactions.unionByName(
            invalid
        )

        standard = build_window_aggregates(
            transactions,
            window_seconds=10,
        )

        detailed = build_window_aggregates(
            transactions,
            window_seconds=10,
            include_transactions=True,
        )

        self.assertNotIn(
            "transactions",
            standard.columns,
        )

        standard_rows = {
            row.window_start: row.asDict()

            for row in standard.collect()
        }

        detailed_rows = detailed.collect()

        self.assertEqual(
            len(detailed_rows),
            2,
        )

        self.assertEqual(
            sum(
                row.tx_count
                for row in detailed_rows
            ),
            14,
        )

        for row in detailed_rows:

            self.assertEqual(
                len(row.transactions),
                row.tx_count,
            )

            actual = row.asDict()

            actual.pop("transactions")

            self.assertEqual(
                actual,
                standard_rows[row.window_start],
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)