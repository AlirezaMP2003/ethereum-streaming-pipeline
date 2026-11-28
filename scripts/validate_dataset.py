from pathlib import Path
from time import perf_counter
import json

import pyarrow.parquet as pq


PROJECT_ROOT = Path(__file__).resolve().parent.parent

SOURCE_PATH = (
    PROJECT_ROOT / "data" / "raw" / "ethereum_1.2M.parquet"
)

DATASET_PATH = (
    PROJECT_ROOT / "data" / "processed" / "ethereum_sorted.parquet"
)

REPORT_PATH = (
    PROJECT_ROOT / "outputs" / "dataset_validation.json"
)

BATCH_SIZE = 25_000

EXPECTED_COLUMNS = [
    "hash",
    "block_number",
    "block_timestamp",
    "transaction_index",
    "from_address",
    "to_address",
    "value",
    "gas",
    "gas_price",
]

ORDERING_COLUMNS = [
    "block_timestamp",
    "block_number",
    "transaction_index",
    "hash",
]


def validate_dataset(source_path, dataset_path):

    start_time = perf_counter()

    if not source_path.is_file():
        raise FileNotFoundError(source_path)

    if not dataset_path.is_file():
        raise FileNotFoundError(dataset_path)

    source_file = pq.ParquetFile(source_path)
    parquet_file = pq.ParquetFile(dataset_path)

    source_schema = source_file.schema_arrow
    output_schema = parquet_file.schema_arrow

    schema_valid = (
        output_schema.names == EXPECTED_COLUMNS
    )

    data_types_valid = schema_valid and all(
        output_schema.field(name).type
        == source_schema.field(name).type
        for name in EXPECTED_COLUMNS
    )

    if not schema_valid:
        raise ValueError("Unexpected dataset columns.")

    processed_rows = 0

    ordering_violations = 0
    timestamp_regressions = 0
    block_regressions = 0
    null_ordering_keys = 0

    previous_key = None

    first_timestamp = None
    last_timestamp = None

    for batch_number, batch in enumerate(
        parquet_file.iter_batches(
            batch_size=BATCH_SIZE,
            columns=ORDERING_COLUMNS,
        ),
        start=1,
    ):

        data = {
            name: batch.column(
                batch.schema.get_field_index(name)
            ).to_pylist()
            for name in ORDERING_COLUMNS
        }

        for index in range(batch.num_rows):

            current_key = tuple(
                data[name][index]
                for name in ORDERING_COLUMNS
            )

            if any(value is None for value in current_key):
                null_ordering_keys += 1
                continue

            timestamp, block_number, _, _ = current_key

            if first_timestamp is None:
                first_timestamp = timestamp

            if previous_key is not None:

                if current_key < previous_key:
                    ordering_violations += 1

                if timestamp < previous_key[0]:
                    timestamp_regressions += 1

                if block_number < previous_key[1]:
                    block_regressions += 1

            previous_key = current_key
            last_timestamp = timestamp

        processed_rows += batch.num_rows

        print(
            f"Validated batch {batch_number} | "
            f"Rows: {processed_rows:,}"
        )

    expected_rows = source_file.metadata.num_rows

    row_count_valid = (
        expected_rows > 0
        and processed_rows == expected_rows
        and processed_rows == parquet_file.metadata.num_rows
    )

    ordering_valid = (
        ordering_violations == 0
        and timestamp_regressions == 0
        and null_ordering_keys == 0
    )

    passed = (
        schema_valid
        and data_types_valid
        and row_count_valid
        and ordering_valid
    )

    elapsed_time = perf_counter() - start_time

    return {
        "dataset": dataset_path.name,
        "expected_rows": expected_rows,
        "processed_rows": processed_rows,
        "column_count": len(output_schema),
        "schema_valid": schema_valid,
        "data_types_valid": data_types_valid,
        "row_count_valid": row_count_valid,
        "ordering": {
            "sort_keys": ORDERING_COLUMNS,
            "ordering_violations": ordering_violations,
            "timestamp_regressions": timestamp_regressions,
            "block_number_regressions": block_regressions,
            "null_ordering_keys": null_ordering_keys,
            "ordering_valid": ordering_valid,
        },
        "timestamp_range": {
            "first": (
                first_timestamp.isoformat()
                if first_timestamp is not None
                else None
            ),
            "last": (
                last_timestamp.isoformat()
                if last_timestamp is not None
                else None
            ),
        },
        "elapsed_seconds": round(elapsed_time, 4),
        "validation_passed": passed,
    }


def main():

    report = validate_dataset(
        SOURCE_PATH,
        DATASET_PATH,
    )

    REPORT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with REPORT_PATH.open(
        "w",
        encoding="utf-8",
    ) as file:

        json.dump(
            report,
            file,
            indent=4,
        )

    print("\n" + "=" * 60)
    print("DATASET VALIDATION RESULTS")
    print("=" * 60)

    print(json.dumps(report, indent=4))

    print(f"\nReport saved to: {REPORT_PATH}")

    if not report["validation_passed"]:
        raise RuntimeError("Dataset validation failed.")

    print("\nALL VALIDATION CHECKS PASSED")


if __name__ == "__main__":
    main()
