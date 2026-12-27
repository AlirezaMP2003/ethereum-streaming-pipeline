import argparse
import json
import re
import time
import uuid

from decimal import Decimal
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition


ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "outputs" / "phase2" / "streaming"

INTEGER_FIELDS = (
    "window_seconds",
    "tx_count",
    "min_gas_price",
    "max_gas_price",
)

DECIMAL_FIELDS = (
    "total_value",
    "avg_value",
    "avg_gas_price",
)


def read_json(path):
    return json.loads(
        path.read_text(encoding="utf-8-sig"),
        parse_float=Decimal,
    )


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
    )

    parser.add_argument(
        "--start-offset",
        type=int,
        default=None,
    )

    args = parser.parse_args()

    reference = read_json(
        OUTPUT / "window_validation_10s.json"
    )

    execution = read_json(
        OUTPUT / "checkpoint_first.json"
    )

    if reference["validation_passed"] is not True:
        raise RuntimeError("Reference validation failed.")

    expected = {
        row["window_start"]: row
        for row in reference["windows"]
    }

    expected_count = len(expected)

    topic = execution["output_topic"]
    run_id = execution["experiment_run_id"]

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap_servers,
        "group.id": f"window-verification-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "auto.offset.reset": "error",
    })

    messages = []
    errors = []

    try:

        low, high = consumer.get_watermark_offsets(
            TopicPartition(topic, 0),
            timeout=10,
        )

        start = (
            args.start_offset
            if args.start_offset is not None
            else high - expected_count
        )

        end = start + expected_count

        if start < low or end > high:
            raise RuntimeError(
                "Requested Kafka offset range is unavailable."
            )

        consumer.assign([
            TopicPartition(topic, 0, start)
        ])

        deadline = time.monotonic() + 60

        while len(messages) < expected_count:

            if time.monotonic() >= deadline:
                raise TimeoutError("Consumer verification timed out.")

            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                raise RuntimeError(str(msg.error()))

            if msg.offset() >= end:
                break

            messages.append({
                "offset": msg.offset(),
                "key": (
                    msg.key().decode("utf-8")
                    if msg.key() is not None
                    else None
                ),
                "value": json.loads(
                    msg.value().decode("utf-8")
                ),
            })

    finally:
        consumer.close()

    seen_windows = set()
    seen_ids = set()

    for item in messages:

        actual = item["value"]

        window_start = actual.get("window_start")
        result_id = actual.get("result_id")

        if window_start in seen_windows:
            errors.append(
                f"Duplicate window: {window_start}"
            )

        seen_windows.add(window_start)

        if (
            not isinstance(result_id, str)
            or not re.fullmatch(r"[0-9a-f]{64}", result_id)
        ):
            errors.append("Invalid result ID.")

        if result_id in seen_ids:
            errors.append("Duplicate result ID.")

        seen_ids.add(result_id)

        if item["key"] != result_id:
            errors.append("Kafka key mismatch.")

        if actual.get("run_id") != run_id:
            errors.append("Unexpected run ID.")

        if actual.get("analysis_type") != "window_summary":
            errors.append("Unexpected analysis type.")

        if window_start not in expected:
            errors.append(
                f"Unexpected window: {window_start}"
            )
            continue

        ref = expected[window_start]

        if actual.get("window_end") != ref["window_end"]:
            errors.append(
                f"{window_start}: window_end mismatch"
            )

        for field in INTEGER_FIELDS:

            value = actual.get(field)

            if type(value) is not int or value != int(ref[field]):
                errors.append(
                    f"{window_start}: {field} mismatch"
                )

        for field in DECIMAL_FIELDS:

            value = actual.get(field)

            try:
                valid = (
                    isinstance(value, str)
                    and Decimal(value).is_finite()
                    and Decimal(value) == Decimal(str(ref[field]))
                )
            except Exception:
                valid = False

            if not valid:
                errors.append(
                    f"{window_start}: {field} mismatch"
                )

    missing_windows = set(expected) - seen_windows

    if missing_windows:
        errors.append(
            f"Missing windows: {len(missing_windows)}"
        )

    offsets = [
        item["offset"] for item in messages
    ]

    contiguous = (
        offsets == list(range(start, end))
    )

    if not contiguous:
        errors.append("Kafka offsets are not contiguous.")

    if len(messages) != expected_count:
        errors.append("Output record count mismatch.")

    report = {
        "topic": topic,
        "run_id": run_id,
        "window_seconds": 10,
        "start_offset": start,
        "end_offset_exclusive": end,
        "expected_windows": expected_count,
        "consumed_windows": len(messages),
        "unique_windows": len(seen_windows),
        "unique_result_ids": len(seen_ids),
        "offsets_contiguous": contiguous,
        "mismatch_count": len(errors),
        "error_samples": errors[:20],
        "validation_passed": len(errors) == 0,
    }

    destination = OUTPUT / "kafka_window_verification.json"

    result = json.dumps(report, indent=4)

    destination.write_text(
        result,
        encoding="utf-8",
    )

    print(result)
    print(f"\nReport saved: {destination}")

    if errors:
        raise SystemExit(1)

    print("\nALL KAFKA WINDOW VERIFICATION CHECKS PASSED")


if __name__ == "__main__":
    main()