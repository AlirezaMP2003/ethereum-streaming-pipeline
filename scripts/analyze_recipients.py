
from pathlib import Path

import duckdb


PROJECT_ROOT = Path(__file__).resolve().parent.parent

DATASET_PATH = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "ethereum_1.2M.parquet"
)


def main():

    if not DATASET_PATH.is_file():
        raise FileNotFoundError(DATASET_PATH)

    with duckdb.connect(database=":memory:") as connection:

        connection.read_parquet(
            str(DATASET_PATH)
        ).create_view("transactions")

        print("=" * 65)
        print("RECIPIENT ADDRESS ANALYSIS")
        print("=" * 65)

        print("\n[1] Unexpected recipient values")

        connection.sql("""
            SELECT
                to_address,
                COUNT(*) AS transaction_count
            FROM transactions
            WHERE
                to_address IS NULL
                OR NOT regexp_full_match(
                    to_address,
                    '0x[0-9a-fA-F]{40}'
                )
            GROUP BY to_address
            ORDER BY transaction_count DESC
        """).show()

        print("\n[2] Contract creation analysis")

        connection.sql("""
            SELECT
                receipt_status,

                CASE
                    WHEN regexp_full_match(
                        receipt_contract_address,
                        '0x[0-9a-fA-F]{40}'
                    )
                    THEN 'Valid contract address'

                    ELSE 'Missing or invalid contract address'
                END AS contract_address_status,

                COUNT(*) AS transaction_count

            FROM transactions

            WHERE to_address = 'None'

            GROUP BY 1, 2
            ORDER BY 1, 2
        """).show()

        print("\n[3] Recipient summary")

        connection.sql("""
            SELECT
                COUNT(*) AS total_transactions,

                COUNT(*) FILTER (
                    WHERE to_address = 'None'
                ) AS string_none_count,

                COUNT(*) FILTER (
                    WHERE to_address IS NULL
                ) AS actual_null_count,

                COUNT(*) FILTER (
                    WHERE regexp_full_match(
                        to_address,
                        '0x[0-9a-fA-F]{40}'
                    )
                ) AS valid_address_count

            FROM transactions
        """).show()


if __name__ == "__main__":
    main()
