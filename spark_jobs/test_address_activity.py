import unittest

from datetime import datetime, timezone

from pyspark.sql import SparkSession

from address_activity import compute_address_activity


A = "0x" + "a" * 40
B = "0x" + "b" * 40
C = "0x" + "c" * 40

X = "0x" + "d" * 40
Y = "0x" + "e" * 40
Z = "0x" + "f" * 40


class AddressActivityTests(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = (
            SparkSession.builder
            .appName("AddressActivityTests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel("ERROR")

        w1_start = datetime(
            2021, 5, 1, 0, 0, 0,
            tzinfo=timezone.utc,
        )

        w1_end = datetime(
            2021, 5, 1, 0, 0, 10,
            tzinfo=timezone.utc,
        )

        w2_start = w1_end

        w2_end = datetime(
            2021, 5, 1, 0, 0, 20,
            tzinfo=timezone.utc,
        )

        records = [
            (w1_start, w1_end, A, X),

            (
                w1_start,
                w1_end,
                "0x" + "A" * 40,
                Y,
            ),

            (w1_start, w1_end, A, None),
            (w1_start, w1_end, B, X),
            (w1_start, w1_end, B, Y),
            (w1_start, w1_end, C, Z),
            (w1_start, w1_end, C, None),

            (w2_start, w2_end, B, None),
            (w2_start, w2_end, B, None),
        ]

        cls.transactions = cls.spark.createDataFrame(
            records,
            schema=(
                "window_start timestamp, "
                "window_end timestamp, "
                "from_address string, "
                "to_address string"
            ),
        )

        cls.results = {
            row.window_start.second: row
            for row in compute_address_activity(
                cls.transactions
            ).collect()
        }

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_sender_counts(self):

        rows = self.results[0].top_senders

        actual = [
            (
                row.rank,
                row.address,
                row.tx_count,
            )
            for row in rows
        ]

        expected = [
            (1, A, 3),
            (2, B, 2),
            (3, C, 2),
        ]

        self.assertEqual(actual, expected)

    def test_recipient_counts(self):

        rows = self.results[0].top_recipients

        actual = [
            (
                row.rank,
                row.address,
                row.tx_count,
            )
            for row in rows
        ]

        expected = [
            (1, X, 2),
            (2, Y, 2),
            (3, Z, 1),
        ]

        self.assertEqual(actual, expected)

    def test_top_n_and_tie_order(self):

        result = (
            compute_address_activity(
                self.transactions,
                top_n=2,
            )
            .collect()
        )

        window = next(
            row
            for row in result
            if row.window_start.second == 0
        )

        self.assertEqual(
            [row.address for row in window.top_senders],
            [A, B],
        )

        self.assertEqual(
            [row.address for row in window.top_recipients],
            [X, Y],
        )

    def test_null_recipients(self):

        window = self.results[10]

        self.assertEqual(
            window.top_recipients,
            [],
        )

        self.assertEqual(
            window.top_senders[0].address,
            B,
        )

        self.assertEqual(
            window.top_senders[0].tx_count,
            2,
        )

    def test_window_isolation(self):

        self.assertEqual(
            len(self.results),
            2,
        )

        self.assertEqual(
            len(self.results[0].top_senders),
            3,
        )

        self.assertEqual(
            len(self.results[10].top_senders),
            1,
        )

    def test_invalid_top_n(self):

        for value in (0, -1, True, 2.5, "5"):

            with self.subTest(value=value):

                with self.assertRaises(ValueError):

                    compute_address_activity(
                        self.transactions,
                        top_n=value,
                    )

    def test_missing_columns(self):

        incomplete = self.transactions.drop(
            "to_address"
        )

        with self.assertRaises(ValueError):

            compute_address_activity(
                incomplete
            )

    def test_empty_batch(self):

        empty = self.transactions.limit(0)

        result = compute_address_activity(
            empty
        )

        self.assertEqual(
            result.count(),
            0,
        )

    def test_streaming_input_rejected(self):

        streaming = (
            self.spark.readStream
            .format("rate")
            .load()
        )

        with self.assertRaises(ValueError):

            compute_address_activity(
                streaming
            )


if __name__ == "__main__":
    unittest.main(verbosity=2)