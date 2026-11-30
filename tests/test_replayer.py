import json
import tempfile
import unittest

from datetime import datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from producer.relplayer import replay_dataset


class FakeMessage:
    pass


class FakeProducer:

    def __init__(self):
        self.sent = []
        self.flushed = False

    def send(self, key, value, on_delivery=None):

        self.sent.append((key, value))

        if on_delivery:
            on_delivery(None, FakeMessage())

    def flush(self, timeout=30):

        self.flushed = True
        return 0


class FakeRateController:

    def __init__(self):
        self.wait_calls = 0

    def wait(self):
        self.wait_calls += 1


def make_record(index, invalid_hash=False):

    return {
        "hash": None if invalid_hash else (
            "0x" + format(index, "064x")
        ),
        "block_number": 1000 + index,
        "block_timestamp": (
            datetime(2021, 5, 1)
            + timedelta(seconds=index)
        ),
        "from_address": "0x" + "a" * 40,
        "to_address": None if index == 1 else (
            "0x" + "b" * 40
        ),
        "value": index * 1000,
        "gas": 21000,
        "gas_price": 1000000000,
    }


class ReplayerTests(unittest.TestCase):

    def setUp(self):

        self.temp_dir = tempfile.TemporaryDirectory()

        self.dataset_path = (
            Path(self.temp_dir.name)
            / "test_transactions.parquet"
        )

        records = [
            make_record(0),
            make_record(1, invalid_hash=True),
            make_record(2),
            make_record(3),
        ]

        table = pa.Table.from_pylist(records)

        pq.write_table(
            table,
            self.dataset_path,
        )

        self.producer = FakeProducer()
        self.rate_controller = FakeRateController()

    def tearDown(self):

        self.temp_dir.cleanup()

    def test_limit_counts_valid_records(self):

        result = replay_dataset(
            dataset_path=self.dataset_path,
            rate=100,
            limit=2,
            producer=self.producer,
            rate_controller=self.rate_controller,
        )

        self.assertEqual(
            result["messages_attempted"],
            2,
        )

        self.assertEqual(
            result["messages_delivered"],
            2,
        )

        self.assertEqual(
            result["records_skipped"],
            1,
        )

        self.assertEqual(
            result["source_rows_scanned"],
            3,
        )

    def test_order_is_preserved(self):

        replay_dataset(
            dataset_path=self.dataset_path,
            rate=100,
            limit=3,
            producer=self.producer,
            rate_controller=self.rate_controller,
        )

        sent_keys = [
            item[0] for item in self.producer.sent
        ]

        self.assertEqual(
            sent_keys,
            [
                make_record(0)["hash"],
                make_record(2)["hash"],
                make_record(3)["hash"],
            ],
        )

    def test_serialized_messages_are_valid_json(self):

        replay_dataset(
            dataset_path=self.dataset_path,
            rate=100,
            limit=1,
            producer=self.producer,
            rate_controller=self.rate_controller,
        )

        payload = self.producer.sent[0][1]

        message = json.loads(
            payload.decode("utf-8")
        )

        self.assertIn("ingestion_time", message)

        self.assertEqual(
            message["value"],
            "0",
        )

    def test_rate_controller_called_for_each_sent_record(self):

        replay_dataset(
            dataset_path=self.dataset_path,
            rate=100,
            limit=3,
            producer=self.producer,
            rate_controller=self.rate_controller,
        )

        self.assertEqual(
            self.rate_controller.wait_calls,
            3,
        )

    def test_producer_is_flushed(self):

        replay_dataset(
            dataset_path=self.dataset_path,
            rate=100,
            limit=2,
            producer=self.producer,
            rate_controller=self.rate_controller,
        )

        self.assertTrue(
            self.producer.flushed
        )

    def test_missing_dataset(self):

        with self.assertRaises(FileNotFoundError):

            replay_dataset(
                dataset_path="missing.parquet",
                rate=100,
                limit=10,
            )

    def test_missing_required_column(self):

        bad_path = (
            Path(self.temp_dir.name)
            / "bad.parquet"
        )

        table = pa.table({
            "hash": ["0x123"],
        })

        pq.write_table(table, bad_path)

        with self.assertRaises(ValueError):

            replay_dataset(
                dataset_path=bad_path,
                rate=100,
                limit=1,
                producer=self.producer,
            )


if __name__ == "__main__":
    unittest.main()