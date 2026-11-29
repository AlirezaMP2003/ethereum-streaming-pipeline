from pathlib import Path
import json
import pyarrow.parquet as pq
from producer.serializer import serialize_transaction


ROOT = Path(__file__).resolve().parent.parent

DATASET = (
    ROOT / "data" / "processed" / "ethereum_sorted.parquet"
)


def main():

    parquet_file = pq.ParquetFile(DATASET)

    required_columns = [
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

    batch = next(
        parquet_file.iter_batches(
            batch_size=1,
            columns=required_columns,
        )
    )

    record = batch.to_pylist()[0]

    payload = serialize_transaction(record)

    decoded = json.loads(
        payload.decode("utf-8")
    )

    print("=" * 60)
    print("REAL PARQUET RECORD SERIALIZATION")
    print("=" * 60)

    print("\nSource record:")
    print(json.dumps(
        record,
        default=str,
        indent=4,
    ))

    print("\nSerialized Kafka message:")
    print(json.dumps(
        decoded,
        indent=4,
        ensure_ascii=False,
    ))

    print("\nSerialized size:", len(payload), "bytes")

    print("\nSERIALIZATION SUCCESSFUL")


if __name__ == "__main__":
    main()
