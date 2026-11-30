import argparse
import json
import uuid

from datetime import datetime, timezone
from pathlib import Path
from time import monotonic

from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    TopicPartition,
)


ROOT = Path(__file__).resolve().parent.parent

REQUIRED_FIELDS = {
    "hash",
    "block_number",
    "block_timestamp",
    "from_address",
    "to_address",
    "value",
    "gas",
    "gas_price",
    "ingestion_time",
}


def verify_messages(
    bootstrap_servers,
    topic,
    partition,
    start_offset,
    expected_count,
    timeout=180,
):

    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": f"ethereum-verifier-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })

    consumer.assign([
        TopicPartition(
            topic,
            partition,
            start_offset,
        )
    ])

    consumed = 0
    samples = []

    previous_timestamp = None

    deadline = monotonic() + timeout

    try:

        while consumed < expected_count:

            if monotonic() > deadline:

                raise TimeoutError(
                    f"Received only {consumed} of "
                    f"{expected_count} expected messages."
                )

            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():

                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue

                raise KafkaException(msg.error())

            expected_offset = start_offset + consumed

            if msg.offset() != expected_offset:

                raise AssertionError(
                    f"Unexpected offset: {msg.offset()}, "
                    f"expected {expected_offset}"
                )

            payload = json.loads(
                msg.value().decode("utf-8")
            )

            if set(payload) != REQUIRED_FIELDS:

                raise AssertionError(
                    "Message schema does not match the required contract."
                )

            if not isinstance(payload["value"], str):

                raise AssertionError(
                    "Wei value must be serialized as a string."
                )

            event_timestamp = datetime.fromisoformat(
                payload["block_timestamp"]
            )

            if (
                previous_timestamp is not None
                and event_timestamp < previous_timestamp
            ):

                raise AssertionError(
                    "Chronological ordering violation detected."
                )

            previous_timestamp = event_timestamp

            if len(samples) < 3:
                samples.append(payload)

            consumed += 1

    finally:

        consumer.close()

    evidence = {
        "topic": topic,
        "partition": partition,
        "start_offset": start_offset,
        "last_offset": start_offset + consumed - 1,
        "messages_consumed": consumed,
        "schema_valid": True,
        "chronological_order_valid": True,
        "sample_messages": samples,
        "verified_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    output_dir = ROOT / "outputs"

    output_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    output_path = (
        output_dir
        / f"consumer_evidence_{start_offset}_{consumed}.json"
    )

    output_path.write_text(
        json.dumps(
            evidence,
            indent=4,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    print(json.dumps(
        evidence,
        indent=4,
        ensure_ascii=False,
    ))

    print(f"\nEvidence saved: {output_path}")

    return evidence


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
    )

    parser.add_argument(
        "--topic",
        default="raw-tx-stream",
    )

    parser.add_argument(
        "--partition",
        type=int,
        default=0,
    )

    parser.add_argument(
        "--offset",
        type=int,
        required=True,
    )

    parser.add_argument(
        "--count",
        type=int,
        required=True,
    )

    parser.add_argument(
        "--timeout",
        type=int,
        default=180,
    )

    args = parser.parse_args()

    if args.offset < 0 or args.count <= 0:
        parser.error("Offset must be non-negative and count positive.")

    verify_messages(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        partition=args.partition,
        start_offset=args.offset,
        expected_count=args.count,
        timeout=args.timeout,
    )


if __name__ == "__main__":
    main()