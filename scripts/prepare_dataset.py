from pathlib import Path
from time import perf_counter

import duckdb


PROJECT_ROOT = Path(__file__).resolve().parent.parent

SOURCE_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "ethereum_1.2M.parquet"
)

OUTPUT_PATH = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "ethereum_sorted.parquet"
)

TEMP_PATH = PROJECT_ROOT / "data" / "temp"

MEMORY_LIMIT = "2GB"
THREAD_COUNT = 4


def sql_path(path):
    """Convert a filesystem path into a SQL string literal."""
    return "'" + path.as_posix().replace("'", "''") + "'"


def main():

    if not SOURCE_PATH.is_file():
        raise FileNotFoundError(SOURCE_PATH)

    if OUTPUT_PATH.exists():
        raise FileExistsError(
            f"Output already exists: {OUTPUT_PATH}"
        )

    OUTPUT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    TEMP_PATH.mkdir(
        parents=True,
        exist_ok=True,
    )

    print("=" * 60)
    print("ETHEREUM DATASET PREPARATION")
    print("=" * 60)

    print(f"\nSource: {SOURCE_PATH}")
    print(f"Output: {OUTPUT_PATH}")
    print(f"Memory limit: {MEMORY_LIMIT}")
    print(f"Threads: {THREAD_COUNT}")

    start_time = perf_counter()

    with duckdb.connect(database=":memory:") as connection:

        connection.execute(
            f"SET memory_limit = '{MEMORY_LIMIT}'"
        )

        connection.execute(
            f"SET threads = {THREAD_COUNT}"
        )

        connection.execute(
            f"SET temp_directory = {sql_path(TEMP_PATH)}"
        )

        connection.read_parquet(
            str(SOURCE_PATH)
        ).create_view("raw_transactions")

        source_count = connection.execute("""
            SELECT COUNT(*)
            FROM raw_transactions
        """).fetchone()[0]

        print(f"\nSource rows: {source_count:,}")
        print("Sorting and writing prepared dataset...")

        connection.execute(f"""
            COPY (
                SELECT
                    hash,
                    block_number,
                    block_timestamp,
                    transaction_index,
                    from_address,
                    to_address,
                    value,
                    gas,
                    gas_price

                FROM raw_transactions

                ORDER BY
                    block_timestamp,
                    block_number,
                    transaction_index,
                    hash

            )
            TO {sql_path(OUTPUT_PATH)}
            (
                FORMAT PARQUET,
                COMPRESSION ZSTD
            )
        """)

        connection.read_parquet(
            str(OUTPUT_PATH)
        ).create_view("prepared_transactions")

        output_count = connection.execute("""
            SELECT COUNT(*)
            FROM prepared_transactions
        """).fetchone()[0]

        unique_hash_count = connection.execute("""
            SELECT COUNT(DISTINCT hash)
            FROM prepared_transactions
        """).fetchone()[0]

        timestamp_range = connection.execute("""
            SELECT
                MIN(block_timestamp),
                MAX(block_timestamp)
            FROM prepared_transactions
        """).fetchone()

        # Compare the selected source columns with
        # the prepared dataset in both directions.
        differences = connection.execute("""
            SELECT COUNT(*)
            FROM (
                (
                    SELECT
                        hash,
                        block_number,
                        block_timestamp,
                        transaction_index,
                        from_address,
                        to_address,
                        value,
                        gas,
                        gas_price
                    FROM raw_transactions

                    EXCEPT ALL

                    SELECT *
                    FROM prepared_transactions
                )

                UNION ALL

                (
                    SELECT *
                    FROM prepared_transactions

                    EXCEPT ALL

                    SELECT
                        hash,
                        block_number,
                        block_timestamp,
                        transaction_index,
                        from_address,
                        to_address,
                        value,
                        gas,
                        gas_price
                    FROM raw_transactions
                )
            ) AS differences
        """).fetchone()[0]

    elapsed_time = perf_counter() - start_time

    print("\n" + "=" * 60)
    print("PREPARATION RESULTS")
    print("=" * 60)

    print(f"Source rows: {source_count:,}")
    print(f"Output rows: {output_count:,}")
    print(f"Unique hashes: {unique_hash_count:,}")
    print(f"Data differences: {differences:,}")

    print(f"First timestamp: {timestamp_range[0]}")
    print(f"Last timestamp: {timestamp_range[1]}")

    print(
        f"Source size: "
        f"{SOURCE_PATH.stat().st_size / 1024**2:.2f} MiB"
    )

    print(
        f"Output size: "
        f"{OUTPUT_PATH.stat().st_size / 1024**2:.2f} MiB"
    )

    print(f"Elapsed time: {elapsed_time:.3f} seconds")

    if (
        source_count != output_count
        or unique_hash_count != output_count
        or differences != 0
    ):
        raise RuntimeError(
            "Dataset integrity validation failed."
        )

    print("\nData preservation checks: PASSED")
    print("Physical ordering validation: PENDING")


if __name__ == "__main__":
    main()
