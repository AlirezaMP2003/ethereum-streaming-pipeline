import unittest
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq

from scripts.validate_dataset import validate_dataset


class DatasetValidationTests(unittest.TestCase):

    def setUp(self):

        self.temp_directory = TemporaryDirectory()

        self.addCleanup(
            self.temp_directory.cleanup
        )

        root = Path(self.temp_directory.name)

        self.source_path = root / "source.parquet"
        self.output_path = root / "prepared.parquet"

        first_time = datetime(2021, 5, 1)

        self.records = []

        for index in range(3):

            self.records.append({
                "hash": f"0x{index + 1:064x}",
                "block_number": 100 + index,
                "block_timestamp": (
                    first_time + timedelta(seconds=index)
                ),
                "transaction_index": 0,
                "from_address": "0x" + "a" * 40,
                "to_address": "0x" + "b" * 40,
                "value": 1000.0,
                "gas": 21000,
                "gas_price": 20000000000,
            })

        self.write_records(
            self.source_path,
            self.records,
        )

    def write_records(self, path, records):

        table = pa.Table.from_pylist(records)

        pq.write_table(table, path)

    def test_valid_sorted_dataset(self):

        self.write_records(
            self.output_path,
            self.records,
        )

        report = validate_dataset(
            self.source_path,
            self.output_path,
        )

        self.assertTrue(
            report["validation_passed"]
        )

        self.assertEqual(
            report["processed_rows"], 3
        )

    def test_unsorted_dataset(self):

        unsorted_records = [
            self.records[2],
            self.records[0],
            self.records[1],
        ]

        self.write_records(
            self.output_path,
            unsorted_records,
        )

        report = validate_dataset(
            self.source_path,
            self.output_path,
        )

        self.assertFalse(
            report["validation_passed"]
        )

        self.assertEqual(
            report["ordering"]["ordering_violations"],
            1,
        )

    def test_missing_record(self):

        self.write_records(
            self.output_path,
            self.records[:2],
        )

        report = validate_dataset(
            self.source_path,
            self.output_path,
        )

        self.assertFalse(
            report["row_count_valid"]
        )

    def test_missing_dataset_file(self):

        with self.assertRaises(FileNotFoundError):

            validate_dataset(
                self.source_path,
                self.output_path,
            )


if __name__ == "__main__":
    unittest.main()
