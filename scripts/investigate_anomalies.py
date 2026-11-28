
from pathlib import Path
from collections import Counter
import json
import string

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
    / "anomaly_investigation.json"
)

BATCH_SIZE = 25_000
MAX_SAMPLES = 20

COLUMNS = [
    "hash",
    "to_address",
    "block_number",
    "transaction_index",
    "block_timestamp",
]


def timestamp_to_string(value):
    return value.isoformat() if value is not None else None


def validate_address(address):

    if address is None:
        return "null"

    if address == "":
        return "empty"

    if not address.startswith("0x"):
        return "missing_prefix"

    if len(address) != 42:
        return "invalid_length"

    if not all(char in string.hexdigits for char in address[2:]):
        return "non_hex"

    return "valid"


def main():

    if not DATASET_PATH.is_file():
        raise FileNotFoundError(DATASET_PATH)

    parquet_file = pq.ParquetFile(DATASET_PATH)

    address_counts = Counter()
    invalid_address_samples = []

    block_regressions = []
    timestamp_regressions = []
    transaction_violations = []

    block_regression_count = 0
    timestamp_regression_count = 0
    transaction_violation_count = 0

    previous = None
    processed_rows = 0

    for batch_number, batch in enumerate(
        parquet_file.iter_batches(
            batch_size=BATCH_SIZE,
            columns=COLUMNS,
        ),
        start=1,
    ):

        data = {
            name: batch.column(
                batch.schema.get_field_index(name)
            ).to_pylist()
            for name in COLUMNS
        }

        for i in range(batch.num_rows):

            row_number = processed_rows + i + 1

            current = {
                "row_number": row_number,
                "hash": data["hash"][i],
                "to_address": data["to_address"][i],
                "block_number": data["block_number"][i],
                "transaction_index": data["transaction_index"][i],
                "block_timestamp": data["block_timestamp"][i],
            }

            # ----------------------------------------
            # Address investigation
            # ----------------------------------------

            address_reason = validate_address(
                current["to_address"]
            )

            address_counts[address_reason] += 1

            if (
                address_reason != "valid"
                and len(invalid_address_samples) < MAX_SAMPLES
            ):
                invalid_address_samples.append({
                    "row_number": row_number,
                    "address": current["to_address"],
                    "length": (
                        len(current["to_address"])
                        if current["to_address"] is not None
                        else None
                    ),
                    "reason": address_reason,
                    "transaction_hash": current["hash"],
                })

            # ----------------------------------------
            # Ordering investigation
            # ----------------------------------------

            if previous is not None:

                # Block number regression
                if (
                    previous["block_number"] is not None
                    and current["block_number"] is not None
                    and current["block_number"]
                    < previous["block_number"]
                ):

                    block_regression_count += 1

                    if len(block_regressions) < MAX_SAMPLES:
                        block_regressions.append({
                            "previous_row": previous["row_number"],
                            "current_row": row_number,
                            "previous_block": previous["block_number"],
                            "current_block": current["block_number"],
                            "previous_hash": previous["hash"],
                            "current_hash": current["hash"],
                        })

                # Timestamp regression
                if (
                    previous["block_timestamp"] is not None
                    and current["block_timestamp"] is not None
                    and current["block_timestamp"]
                    < previous["block_timestamp"]
                ):

                    timestamp_regression_count += 1

                    if len(timestamp_regressions) < MAX_SAMPLES:
                        timestamp_regressions.append({
                            "previous_row": previous["row_number"],
                            "current_row": row_number,
                            "previous_timestamp": timestamp_to_string(
                                previous["block_timestamp"]
                            ),
                            "current_timestamp": timestamp_to_string(
                                current["block_timestamp"]
                            ),
                            "previous_block": previous["block_number"],
                            "current_block": current["block_number"],
                        })

                # Transaction ordering
                previous_key = (
                    previous["block_number"],
                    previous["transaction_index"],
                )

                current_key = (
                    current["block_number"],
                    current["transaction_index"],
                )

                if (
                    all(v is not None for v in previous_key)
                    and all(v is not None for v in current_key)
                    and current_key < previous_key
                ):

                    transaction_violation_count += 1

                    if len(transaction_violations) < MAX_SAMPLES:
                        transaction_violations.append({
                            "previous_row": previous["row_number"],
                            "current_row": row_number,
                            "previous_key": previous_key,
                            "current_key": current_key,
                            "previous_hash": previous["hash"],
                            "current_hash": current["hash"],
                        })

            previous = current

        processed_rows += batch.num_rows

        print(
            f"Investigated batch {batch_number} | "
            f"Rows: {processed_rows:,}"
        )

    # --------------------------------------------
    # Compare anomaly locations
    # --------------------------------------------

    block_rows = {
        item["current_row"]
        for item in block_regressions
    }

    timestamp_rows = {
        item["current_row"]
        for item in timestamp_regressions
    }

    transaction_rows = {
        item["current_row"]
        for item in transaction_violations
    }

    report = {

        "dataset": DATASET_PATH.name,

        "processed_rows": processed_rows,

        "address_analysis": {
            "counts_by_category": dict(address_counts),
            "invalid_samples": invalid_address_samples,
        },

        "ordering_analysis": {
            "block_regression_count": block_regression_count,
            "timestamp_regression_count": timestamp_regression_count,
            "transaction_violation_count": transaction_violation_count,

            "block_regressions": block_regressions,
            "timestamp_regressions": timestamp_regressions,
            "transaction_violations": transaction_violations,

            "same_location_analysis": {
                "block_and_timestamp": (
                    len(block_rows & timestamp_rows)
                ),
                "block_and_transaction": (
                    len(block_rows & transaction_rows)
                ),
                "timestamp_and_transaction": (
                    len(timestamp_rows & transaction_rows)
                ),
                "all_three": (
                    len(block_rows & timestamp_rows & transaction_rows)
                ),
            },
        },
    }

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

    print("\n" + "=" * 60)
    print("ANOMALY INVESTIGATION COMPLETED")
    print("=" * 60)

    print("\nAddress categories:")
    print(json.dumps(
        report["address_analysis"]["counts_by_category"],
        indent=4,
    ))

    print("\nOrdering summary:")
    print(json.dumps(
        report["ordering_analysis"]["same_location_analysis"],
        indent=4,
    ))

    print(f"\nReport saved to: {OUTPUT_PATH}")


if __name__ == "__main__":
    main()
