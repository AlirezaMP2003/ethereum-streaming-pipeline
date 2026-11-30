import argparse
import json

from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from producer.kafka_producer import KafkaTransactionProducer
from producer.metrics import ReplayMetrics
from producer.rate_controller import RateController
from producer.serializer import serialize_transaction


ROOT = Path(__file__).resolve().parent.parent

DEFAULT_DATASET = (
    ROOT
    / "data"
    / "processed"
    / "ethereum_sorted.parquet"
)

REQUIRED_SOURCE_COLUMNS = [
    "hash",
    "block_number",
    "block_timestamp",
    "from_address",
    "to_address",
    "value",
    "gas",
    "gas_price",
]


def replay_dataset(
    dataset_path,
    rate,
    limit,
    batch_size=25000,
    bootstrap_servers="localhost:9092",
    topic="raw-tx-stream",
    producer=None,
    rate_controller=None,
):

    dataset_path = Path(dataset_path)

    if not dataset_path.is_file():
        raise FileNotFoundError(
            f"Dataset not found: {dataset_path}"
        )

    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise ValueError("Limit must be a positive integer.")

    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
        raise ValueError("Batch size must be a positive integer.")

    # Validate rate before creating the Kafka producer.
    rate_controller = rate_controller or RateController(rate)

    parquet_file = pq.ParquetFile(dataset_path)

    available_columns = set(parquet_file.schema.names)

    missing_columns = (
        set(REQUIRED_SOURCE_COLUMNS) - available_columns
    )

    if missing_columns:
        raise ValueError(
            f"Dataset is missing columns: {sorted(missing_columns)}"
        )

    producer = producer or KafkaTransactionProducer(
        bootstrap_servers=bootstrap_servers,
        topic=topic,
        verbose=False,
    )

    metrics = ReplayMetrics(rate)
    metrics.start()

    execution_error = None

    try:

        for batch in parquet_file.iter_batches(
            batch_size=batch_size,
            columns=REQUIRED_SOURCE_COLUMNS,
        ):

            records = batch.to_pylist()

            for record in records:

                if metrics.messages_attempted >= limit:
                    break

                metrics.record_source_row()

                try:

                    payload = serialize_transaction(record)

                except (KeyError, TypeError, ValueError) as exc:

                    metrics.record_skipped(
                        f"{type(exc).__name__}: {exc}"
                    )

                    continue

                # Wait for the next permitted sending slot.
                rate_controller.wait()

                metrics.record_attempt(len(payload))

                try:

                    producer.send(
                        key=record["hash"],
                        value=payload,
                        on_delivery=metrics.record_delivery,
                    )

                except Exception as exc:

                    metrics.record_submission_failure(exc)
                    raise

            if metrics.messages_attempted >= limit:
                break

    except Exception as exc:

        execution_error = (
            f"{type(exc).__name__}: {exc}"
        )

    finally:

        try:

            producer.flush(timeout=60)

        except Exception as exc:

            metrics.record_flush_error(exc)

        metrics.finish()

    result = metrics.summary()

    result["requested_limit"] = limit

    result["limit_reached"] = (
        metrics.messages_attempted >= limit
    )

    result["dataset_path"] = str(dataset_path)

    result["topic"] = topic

    result["execution_error"] = execution_error

    return result


def main():

    parser = argparse.ArgumentParser(
        description="Replay historical Ethereum transactions to Kafka."
    )

    parser.add_argument(
        "--dataset",
        type=Path,
        default=DEFAULT_DATASET,
    )

    parser.add_argument(
        "--rate",
        type=float,
        required=True,
        help="Target messages per second.",
    )

    parser.add_argument(
        "--limit",
        type=int,
        required=True,
        help="Maximum number of valid transactions to submit.",
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=25000,
    )

    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
    )

    parser.add_argument(
        "--topic",
        default="raw-tx-stream",
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=None,
    )

    args = parser.parse_args()

    try:

        result = replay_dataset(
            dataset_path=args.dataset,
            rate=args.rate,
            limit=args.limit,
            batch_size=args.batch_size,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
        )

    except Exception as exc:

        parser.exit(
            1,
            f"\nREPLAY INITIALIZATION FAILED: {exc}\n",
        )

    timestamp = datetime.now(
        timezone.utc
    ).strftime("%Y%m%d_%H%M%S_%f")

    output_path = args.output or (
        ROOT
        / "outputs"
        / f"replay_metrics_{int(args.rate)}_{timestamp}.json"
    )

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with output_path.open(
        "w",
        encoding="utf-8",
    ) as file:

        json.dump(
            result,
            file,
            indent=4,
            ensure_ascii=False,
        )

    print("\n" + "=" * 65)
    print("ETHEREUM DATA REPLAY RESULTS")
    print("=" * 65)

    print(json.dumps(
        result,
        indent=4,
        ensure_ascii=False,
    ))

    print(f"\nReport saved to: {output_path}")

    successful_run = (
        result["messages_delivered"] == args.limit
        and result["messages_attempted"] == args.limit
        and result["delivery_failures"] == 0
        and result["pending_delivery_count"] == 0
        and not result["flush_errors"]
        and result["execution_error"] is None
    )

    if not successful_run:
        raise SystemExit(1)

    print("\nREPLAY COMPLETED SUCCESSFULLY")


if __name__ == "__main__":
    main()