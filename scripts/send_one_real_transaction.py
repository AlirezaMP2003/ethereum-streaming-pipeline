from pathlib import Path
import pyarrow.parquet as pq

from producer.serializer import serialize_transaction
from producer.kafka_producer import KafkaTransactionProducer


ROOT = Path(__file__).resolve().parent.parent

DATASET = (
    ROOT
    / "data"
    / "processed"
    / "ethereum_sorted.parquet"
)


def main():

    print("Reading transaction from Parquet...")

    parquet_file = pq.ParquetFile(DATASET)

    columns = [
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
            columns=columns,
        )
    )

    record = batch.to_pylist()[0]

    print("Transaction loaded:")
    print("Hash:", record["hash"])
    print("Block:", record["block_number"])

    print("\nSerializing transaction...")

    payload = serialize_transaction(record)

    print("Payload size:", len(payload), "bytes")

    producer = KafkaTransactionProducer()

    try:

        print("\nSending transaction to Kafka...")

        producer.send(
            key=record["hash"],
            value=payload,
        )

        producer.flush()

        print("\nREAL TRANSACTION SENT SUCCESSFULLY")

    finally:

        producer.flush()


if __name__ == "__main__":
    main()
