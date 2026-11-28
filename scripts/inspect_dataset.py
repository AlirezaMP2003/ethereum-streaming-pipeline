from pathlib import Path
from datetime import datetime
import json
import math
import re

import pyarrow.parquet as pq


PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATASET_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "ethereum_1.2M.parquet"
)

OUTPUT_PATH = (
    PROJECT_ROOT
    / "outputs"
    / "dataset_profile.json"
)

BATCH_SIZE = 25_000

REQUIRED_COLUMNS = [
    "hash",
    "block_number",
    "block_timestamp",
    "from_address",
    "to_address",
    "value",
    "gas",
    "gas_price",
]

HASH_PATTERN = re.compile(r"^0x[a-fA-F0-9]{64}$")
ADDRESS_PATTERN = re.compile(r"^0x[a-fA-F0-9]{40}$")

SAFE_INTEGER_LIMIT = 2**53


# ============================================================
# Helper Functions
# ============================================================

def serialize_datetime(value):
    if value is None:
        return None

    return value.isoformat()


def create_numeric_stats():
    return {
        "count": 0,
        "min": None,
        "max": None,
    }


def update_numeric_stats(stats, value):
    if value is None:
        return

    stats["count"] += 1

    if stats["min"] is None or value < stats["min"]:
        stats["min"] = value

    if stats["max"] is None or value > stats["max"]:
        stats["max"] = value


# ============================================================
# Dataset Profiler
# ============================================================

def profile_dataset():

    if not DATASET_PATH.is_file():
        raise FileNotFoundError(
            f"Dataset not found: {DATASET_PATH}"
        )

    parquet_file = pq.ParquetFile(DATASET_PATH)

    metadata = parquet_file.metadata
    schema = parquet_file.schema_arrow

    column_names = schema.names

    missing_columns = [
        column
        for column in REQUIRED_COLUMNS
        if column not in column_names
    ]

    if missing_columns:
        raise ValueError(
            f"Required columns missing: {missing_columns}"
        )

    indexes = {
        name: schema.get_field_index(name)
        for name in column_names
    }

    # --------------------------------------------------------
    # Counters
    # --------------------------------------------------------

    null_counts = {
        name: 0 for name in column_names
    }

    empty_counts = {
        "hash": 0,
        "from_address": 0,
        "to_address": 0,
    }

    invalid_formats = {
        "hash": 0,
        "from_address": 0,
        "to_address": 0,
    }

    # Exact duplicate detection.
    seen_hashes = set()
    duplicate_hash_count = 0

    # Value statistics.
    value_stats = {
        "count": 0,
        "min": None,
        "max": None,
        "zero_count": 0,
        "negative_count": 0,
        "fractional_count": 0,
        "non_finite_count": 0,
        "precision_risk_count": 0,
    }

    numeric_columns = [
        "block_number",
        "transaction_index",
        "gas",
        "gas_price",
    ]

    numeric_stats = {
        name: create_numeric_stats()
        for name in numeric_columns
        if name in indexes
    }

    # Timestamp statistics.
    timestamp_columns = [
        name
        for name in [
            "block_timestamp",
            "event_time",
        ]
        if name in indexes
    ]

    timestamp_stats = {
        name: {
            "min": None,
            "max": None,
        }
        for name in timestamp_columns
    }

    timestamp_mismatch_count = 0

    # Ordering statistics.
    previous_block = None
    previous_timestamp = None
    previous_transaction_key = None

    block_regressions = 0
    timestamp_regressions = 0
    transaction_order_violations = 0

    processed_rows = 0

    # --------------------------------------------------------
    # Batch Processing
    # --------------------------------------------------------

    for batch_number, batch in enumerate(
        parquet_file.iter_batches(
            batch_size=BATCH_SIZE
        ),
        start=1,
    ):

        # Count null values for every column.
        for name in column_names:
            array = batch.column(indexes[name])
            null_counts[name] += array.null_count

        # Convert only the required columns to Python lists.
        data = {
            name: batch.column(indexes[name]).to_pylist()
            for name in REQUIRED_COLUMNS
        }

        optional_data = {
            name: (
                batch.column(indexes[name]).to_pylist()
                if name in indexes
                else [None] * batch.num_rows
            )
            for name in [
                "transaction_index",
                "event_time",
            ]
        }

        for row_index in range(batch.num_rows):

            hash_value = data["hash"][row_index]
            sender = data["from_address"][row_index]
            receiver = data["to_address"][row_index]

            block_number = data["block_number"][row_index]
            block_timestamp = data["block_timestamp"][row_index]

            transaction_index = (
                optional_data["transaction_index"][row_index]
            )

            event_time = (
                optional_data["event_time"][row_index]
            )

            value = data["value"][row_index]

            # --------------------------------------------
            # Hash Quality
            # --------------------------------------------

            if hash_value is not None:

                if hash_value == "":
                    empty_counts["hash"] += 1

                elif not HASH_PATTERN.fullmatch(hash_value):
                    invalid_formats["hash"] += 1

                if hash_value != "":
                    if hash_value in seen_hashes:
                        duplicate_hash_count += 1
                    else:
                        seen_hashes.add(hash_value)

            # --------------------------------------------
            # Address Quality
            # --------------------------------------------

            for name, address in [
                ("from_address", sender),
                ("to_address", receiver),
            ]:

                if address is None:
                    continue

                if address == "":
                    empty_counts[name] += 1

                elif not ADDRESS_PATTERN.fullmatch(address):
                    invalid_formats[name] += 1

            # --------------------------------------------
            # Value Statistics
            # --------------------------------------------

            if value is not None:

                numeric_value = float(value)

                if not math.isfinite(numeric_value):

                    value_stats["non_finite_count"] += 1

                else:

                    value_stats["count"] += 1

                    if (
                        value_stats["min"] is None
                        or numeric_value < value_stats["min"]
                    ):
                        value_stats["min"] = numeric_value

                    if (
                        value_stats["max"] is None
                        or numeric_value > value_stats["max"]
                    ):
                        value_stats["max"] = numeric_value

                    if numeric_value == 0:
                        value_stats["zero_count"] += 1

                    if numeric_value < 0:
                        value_stats["negative_count"] += 1

                    if not numeric_value.is_integer():
                        value_stats["fractional_count"] += 1

                    if abs(numeric_value) > SAFE_INTEGER_LIMIT:
                        value_stats["precision_risk_count"] += 1

            # --------------------------------------------
            # Integer Column Statistics
            # --------------------------------------------

            for name in numeric_stats:

                if name in data:
                    column_values = data[name]
                else:
                    column_values = optional_data[name]

                update_numeric_stats(
                    numeric_stats[name],
                    column_values[row_index],
            )


            # --------------------------------------------
            # Timestamp Statistics
            # --------------------------------------------

            for name in timestamp_columns:

                timestamp = (
                    block_timestamp
                    if name == "block_timestamp"
                    else event_time
                )

                if timestamp is None:
                    continue

                stats = timestamp_stats[name]

                if (
                    stats["min"] is None
                    or timestamp < stats["min"]
                ):
                    stats["min"] = timestamp

                if (
                    stats["max"] is None
                    or timestamp > stats["max"]
                ):
                    stats["max"] = timestamp

            # Compare the two timestamp columns.
            if (
                block_timestamp is not None
                and event_time is not None
                and block_timestamp != event_time
            ):
                timestamp_mismatch_count += 1

            # --------------------------------------------
            # Block Ordering
            # --------------------------------------------

            if block_number is not None:

                if (
                    previous_block is not None
                    and block_number < previous_block
                ):
                    block_regressions += 1

                previous_block = block_number

            # --------------------------------------------
            # Timestamp Ordering
            # --------------------------------------------

            if block_timestamp is not None:

                if (
                    previous_timestamp is not None
                    and block_timestamp < previous_timestamp
                ):
                    timestamp_regressions += 1

                previous_timestamp = block_timestamp

            # --------------------------------------------
            # Transaction Ordering
            # --------------------------------------------

            if (
                block_number is not None
                and transaction_index is not None
            ):

                current_key = (
                    block_number,
                    transaction_index,
                )

                if (
                    previous_transaction_key is not None
                    and current_key < previous_transaction_key
                ):
                    transaction_order_violations += 1

                previous_transaction_key = current_key

        processed_rows += batch.num_rows

        print(
            f"Processed batch {batch_number} | "
            f"Rows: {processed_rows:,}"
        )

    # ========================================================
    # Build Final Report
    # ========================================================

    null_report = {}

    for name in column_names:

        count = null_counts[name]

        null_report[name] = {
            "null_count": count,
            "null_percentage": round(
                count / metadata.num_rows * 100, 4
            ) if metadata.num_rows else 0,
        }

    for name in timestamp_stats:

        timestamp_stats[name]["min"] = serialize_datetime(
            timestamp_stats[name]["min"]
        )

        timestamp_stats[name]["max"] = serialize_datetime(
            timestamp_stats[name]["max"]
        )

    report = {

        "dataset": {
            "file_name": DATASET_PATH.name,
            "file_size_mib": round(
                DATASET_PATH.stat().st_size / (1024 ** 2),
                2,
            ),
            "total_rows": metadata.num_rows,
            "total_columns": len(schema),
            "row_groups": metadata.num_row_groups,
            "parquet_format": metadata.format_version,
            "created_by": metadata.created_by,
        },

        "schema": [
            {
                "name": field.name,
                "type": str(field.type),
                "nullable": field.nullable,
            }
            for field in schema
        ],

        "null_analysis": null_report,

        "string_quality": {
            "empty_counts": empty_counts,
            "invalid_formats": invalid_formats,
        },

        "hash_analysis": {
            "unique_hash_count": len(seen_hashes),
            "duplicate_hash_count": duplicate_hash_count,
        },

        "value_analysis": {
            **value_stats,
            "unit": "Not yet verified",
            "source_type": str(
                schema.field("value").type
            ),
            "precision_note": (
                "Values beyond 2^53 are flagged as precision-risk. "
                "Original precision cannot be reconstructed from "
                "a float64 value."
            ),
        },

        "integer_statistics": numeric_stats,

        "timestamp_analysis": {
            "ranges": timestamp_stats,
            "block_event_mismatch_count": (
                timestamp_mismatch_count
            ),
        },

        "ordering_analysis": {
            "block_number_regressions": block_regressions,
            "timestamp_regressions": timestamp_regressions,
            "transaction_order_violations": (
                transaction_order_violations
            ),
        },

        "processing": {
            "batch_size": BATCH_SIZE,
            "processed_rows": processed_rows,
            "complete": processed_rows == metadata.num_rows,
        },
    }

    # Save the report.
    OUTPUT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with OUTPUT_PATH.open(
        "w",
        encoding="utf-8",
    ) as file:

        json.dump(
            report,
            file,
            indent=4,
            ensure_ascii=False,
        )

    # Display summary.
    print("\n" + "=" * 65)
    print("DATASET PROFILING COMPLETED")
    print("=" * 65)

    print(f"Total rows: {processed_rows:,}")
    print(f"Unique hashes: {len(seen_hashes):,}")
    print(f"Duplicate hashes: {duplicate_hash_count:,}")

    print("\nValue Statistics:")
    print(json.dumps(value_stats, indent=4))

    print("\nTimestamp Analysis:")
    print(json.dumps(
        report["timestamp_analysis"],
        indent=4,
    ))

    print("\nOrdering Analysis:")
    print(json.dumps(
        report["ordering_analysis"],
        indent=4,
    ))

    print(f"\nReport saved to: {OUTPUT_PATH}")


if __name__ == "__main__":
    profile_dataset()
