import unittest

from datetime import datetime, timedelta, timezone
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from anomaly_detection import (
    compute_anomalies,
    METRICS,
)


HIGH_VALUE = Decimal("900719925474099312345")


def address(number):
    return f"0x{number:040x}"


def tx_hash(number):
    return f"0x{number:064x}"


ACTIVE_SENDER = address(0xABC)
ACTIVE_RECIPIENT = address(0xDEF)


class AnomalyDetectionTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = (
            SparkSession.builder
            .appName("AnomalyDetectionTests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel("ERROR")

        base = datetime(
            2021, 5, 1,
            tzinfo=timezone.utc,
        )

        records = []

        def add_record(
            start_second,
            sender,
            recipient,
            value,
            gas_price,
        ):

            start = base + timedelta(
                seconds=start_second
            )

            end = start + timedelta(seconds=10)

            records.append((
                start,
                end,
                tx_hash(len(records) + 1),
                sender,
                recipient,
                Decimal(value),
                gas_price,
            ))

        # Window 1:
        # High values, low gas price,
        # and highly active addresses.

        for i in range(40):

            sender = (
                ACTIVE_SENDER
                if i < 20
                else address(1000 + i)
            )

            if i == 0:
                sender = (
                    "0x" + sender[2:].upper()
                )

            if i < 19:
                recipient = ACTIVE_RECIPIENT
            elif i == 39:
                recipient = None
            else:
                recipient = address(2000 + i)

            value = (
                HIGH_VALUE
                if i < 2
                else Decimal("100")
            )

            gas_price = (
                1 if i == 2 else 1000
            )

            add_record(
                0,
                sender,
                recipient,
                value,
                gas_price,
            )

        # Window 2:
        # Insufficient observations.

        for i, value in enumerate(
            [1, 100, 10000]
        ):

            add_record(
                10,
                address(3000 + i),
                address(4000 + i),
                value,
                value,
            )

        # Window 3:
        # Unusually high gas price.

        for i in range(12):

            add_record(
                20,
                address(5000 + i),
                address(6000 + i),
                100,
                1000000 if i == 0 else 1000,
            )

        # Window 4:
        # Zero variance.

        for i in range(12):

            add_record(
                30,
                address(7000 + i),
                address(8000 + i),
                100,
                1000,
            )

        cls.transactions = cls.spark.createDataFrame(
            records,
            schema=(
                "window_start timestamp, "
                "window_end timestamp, "
                "hash string, "
                "from_address string, "
                "to_address string, "
                "value_wei decimal(28,0), "
                "gas_price long"
            ),
        )

        cls.results = {
            row.window_start.second: row

            for row in compute_anomalies(
                cls.transactions
            ).collect()
        }

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_high_value_anomalies(self):

        result = self.results[0].anomalies[
            "transaction_value"
        ]

        self.assertEqual(result["count"], 2)

        samples = result["samples"]

        self.assertEqual(
            [sample.subject_id for sample in samples],
            [tx_hash(1), tx_hash(2)],
        )

        for sample in samples:

            self.assertEqual(
                sample.observed_value,
                str(HIGH_VALUE),
            )

            self.assertGreaterEqual(
                sample.z_score,
                3.0,
            )

            self.assertEqual(
                sample.direction,
                "high",
            )

    def test_low_gas_price(self):

        result = self.results[0].anomalies[
            "gas_price"
        ]

        self.assertEqual(result["count"], 1)

        sample = result["samples"][0]

        self.assertEqual(
            sample.subject_id,
            tx_hash(3),
        )

        self.assertEqual(
            sample.observed_value,
            "1",
        )

        self.assertEqual(
            sample.direction,
            "low",
        )

        self.assertLessEqual(
            sample.z_score,
            -3.0,
        )

    def test_high_gas_price(self):

        result = self.results[20].anomalies[
            "gas_price"
        ]

        self.assertEqual(result["count"], 1)

        sample = result["samples"][0]

        self.assertEqual(
            sample.observed_value,
            "1000000",
        )

        self.assertEqual(
            sample.direction,
            "high",
        )

    def test_sender_activity(self):

        result = self.results[0].anomalies[
            "sender_activity"
        ]

        self.assertEqual(result["count"], 1)

        sample = result["samples"][0]

        self.assertEqual(
            sample.subject_id,
            ACTIVE_SENDER,
        )

        self.assertEqual(
            sample.observed_value,
            "20",
        )

    def test_recipient_activity(self):

        result = self.results[0].anomalies[
            "recipient_activity"
        ]

        self.assertEqual(result["count"], 1)

        sample = result["samples"][0]

        self.assertEqual(
            sample.subject_id,
            ACTIVE_RECIPIENT,
        )

        self.assertEqual(
            sample.observed_value,
            "19",
        )

    def test_small_population(self):

        small = self.transactions.filter(
            F.second("window_start") == 10
        )

        result = compute_anomalies(
            small,
            z_threshold=1.0,
            min_samples=10,
        ).collect()[0]

        for metric in METRICS:

            self.assertEqual(
                result.anomalies[metric]["count"],
                0,
            )

    def test_zero_variance(self):

        result = self.results[30]

        for metric in METRICS:

            self.assertEqual(
                result.anomalies[metric]["count"],
                0,
            )

            self.assertEqual(
                result.anomalies[metric]["samples"],
                [],
            )

    def test_sample_limit_does_not_change_count(self):

        result = compute_anomalies(
            self.transactions,
            sample_limit=1,
        ).filter(
            F.second("window_start") == 0
        ).collect()[0]

        values = result.anomalies[
            "transaction_value"
        ]

        self.assertEqual(
            values["count"],
            2,
        )

        self.assertEqual(
            len(values["samples"]),
            1,
        )

    def test_empty_batch(self):

        result = compute_anomalies(
            self.transactions.limit(0)
        )

        self.assertEqual(result.count(), 0)

    def test_invalid_parameters(self):

        invalid_options = [
            {"z_threshold": 0},
            {"z_threshold": -1},
            {"z_threshold": float("inf")},
            {"z_threshold": float("nan")},
            {"z_threshold": True},
            {"min_samples": 1},
            {"min_samples": True},
            {"sample_limit": 0},
            {"sample_limit": -1},
        ]

        for options in invalid_options:

            with self.subTest(options=options):

                with self.assertRaises(ValueError):

                    compute_anomalies(
                        self.transactions,
                        **options,
                    )

    def test_missing_columns(self):

        incomplete = self.transactions.drop(
            "value_wei"
        )

        with self.assertRaises(ValueError):

            compute_anomalies(
                incomplete
            )

    def test_streaming_input_rejected(self):

        streaming = (
            self.spark.readStream
            .format("rate")
            .load()
        )

        with self.assertRaises(ValueError):

            compute_anomalies(
                streaming
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)