import argparse
import csv
import json
import math
import time
import uuid

from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean

from confluent_kafka import (
    Consumer,
    TopicPartition,
    TIMESTAMP_LOG_APPEND_TIME,
)


def load_json(path):

    return json.loads(
        Path(path).read_text(encoding="utf-8-sig")
    )


def epoch_seconds(value):

    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:

        timestamp = timestamp.replace(
            tzinfo=timezone.utc
        )

    return timestamp.timestamp()


def read_kafka_range(
    bootstrap_servers,
    topic,
    start,
    end,
    timeout=120,
):

    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": f"performance-{uuid.uuid4().hex}",
        "enable.auto.commit": False,
        "auto.offset.reset": "error",
    })

    records = []

    try:

        low, high = consumer.get_watermark_offsets(
            TopicPartition(topic, 0),
            timeout=10,
        )

        if not low <= start <= end <= high:

            raise RuntimeError(
                f"Unavailable Kafka range: {topic}"
            )

        if high != end:

            raise RuntimeError(
                f"Benchmark topic has changed: {topic}"
            )

        consumer.assign([
            TopicPartition(topic, 0, start)
        ])

        expected_offset = start

        deadline = time.monotonic() + timeout

        while expected_offset < end:

            if time.monotonic() >= deadline:

                raise TimeoutError(
                    f"Kafka read timed out: {topic}"
                )

            message = consumer.poll(1)

            if message is None:
                continue

            if message.error():

                raise RuntimeError(
                    str(message.error())
                )

            if message.offset() != expected_offset:

                raise RuntimeError(
                    "Non-contiguous Kafka offsets."
                )

            timestamp_type, timestamp_ms = (
                message.timestamp()
            )

            if (
                timestamp_type != TIMESTAMP_LOG_APPEND_TIME
                or timestamp_ms < 0
            ):

                raise RuntimeError(
                    "Kafka LogAppendTime is required."
                )

            records.append({
                "offset": message.offset(),
                "timestamp_ms": timestamp_ms,
                "key": message.key().decode("utf-8"),
                "payload": json.loads(
                    message.value().decode("utf-8")
                ),
            })

            expected_offset += 1

    finally:

        consumer.close()

    return records


def percentile(values, p):

    if not values:

        raise ValueError("No latency samples.")

    if not 0 < p <= 100:

        raise ValueError("Invalid percentile.")

    ordered = sorted(values)

    index = math.ceil(
        len(ordered) * p / 100
    ) - 1

    return ordered[index]


def latency_statistics(samples):

    if not samples:

        raise ValueError("No latency samples.")

    if min(samples) < 0:

        raise ValueError("Negative latency detected.")

    return {
        "samples": len(samples),
        "min_seconds": round(min(samples), 6),
        "mean_seconds": round(mean(samples), 6),
        "p95_seconds": round(
            percentile(samples, 95),
            6,
        ),
        "max_seconds": round(max(samples), 6),
    }


def measure_latencies(
    inputs,
    outputs,
    window_seconds,
    watermark,
):

    windows = defaultdict(list)

    transaction_hashes = set()

    for item in inputs:

        payload = item["payload"]

        tx_hash = payload["hash"]

        if tx_hash in transaction_hashes:

            raise RuntimeError(
                "Duplicate input transaction."
            )

        if item["key"] != tx_hash:

            raise RuntimeError(
                "Input Kafka key mismatch."
            )

        transaction_hashes.add(tx_hash)

        event_time = epoch_seconds(
            payload["block_timestamp"]
        )

        window_start = (
            math.floor(
                event_time / window_seconds
            ) * window_seconds
        )

        windows[window_start].append(
            item["timestamp_ms"]
        )

    watermark_epoch = epoch_seconds(watermark)

    expected_windows = {
        start
        for start in windows
        if start + window_seconds <= watermark_epoch
    }

    result_ids = set()

    actual_windows = set()

    transaction_latencies = []

    window_latencies = []

    for item in outputs:

        payload = item["payload"]

        result_id = payload["result_id"]

        if result_id in result_ids:

            raise RuntimeError(
                "Duplicate result ID."
            )

        if item["key"] != result_id:

            raise RuntimeError(
                "Output Kafka key mismatch."
            )

        result_ids.add(result_id)

        start = epoch_seconds(
            payload["window_start"]
        )

        end = epoch_seconds(
            payload["window_end"]
        )

        if (
            payload["window_seconds"] != window_seconds
            or end != start + window_seconds
            or start not in expected_windows
            or start in actual_windows
        ):

            raise RuntimeError(
                "Invalid or duplicate output window."
            )

        actual_windows.add(start)

        input_timestamps = windows[start]

        if len(input_timestamps) != payload["tx_count"]:

            raise RuntimeError(
                "Window transaction count mismatch."
            )

        output_timestamp = item["timestamp_ms"]

        for input_timestamp in input_timestamps:

            transaction_latencies.append(
                (
                    output_timestamp - input_timestamp
                ) / 1000
            )

        window_latencies.append(
            (
                output_timestamp - max(input_timestamps)
            ) / 1000
        )

    if actual_windows != expected_windows:

        raise RuntimeError(
            "Missing finalized output windows."
        )

    return {
        "input_records": len(inputs),
        "unique_input_hashes": len(transaction_hashes),
        "output_records": len(outputs),
        "unique_result_ids": len(result_ids),
        "finalized_transactions": len(
            transaction_latencies
        ),
        "pending_transactions": (
            len(inputs) - len(transaction_latencies)
        ),
        "transaction_latency": latency_statistics(
            transaction_latencies
        ),
        "window_completion_latency": latency_statistics(
            window_latencies
        ),
    }


def measure_spark_throughput(execution):

    active_batches = [
        item
        for item in execution["trigger_metrics"]
        if item["input_records"] > 0
    ]

    batch_ids = [
        item["batch_id"]
        for item in active_batches
    ]

    if len(batch_ids) != len(set(batch_ids)):

        raise RuntimeError(
            "Duplicate active batch metrics."
        )

    input_records = sum(
        item["input_records"]
        for item in active_batches
    )

    if input_records != execution["input_records"]:

        raise RuntimeError(
            "Spark progress count mismatch."
        )

    if any(
        item["trigger_execution_ms"] <= 0
        for item in active_batches
    ):

        raise RuntimeError(
            "Missing trigger duration."
        )

    active_seconds = sum(
        item["trigger_execution_ms"]
        for item in active_batches
    ) / 1000

    overall_seconds = execution["duration_seconds"]

    if active_seconds <= 0 or overall_seconds <= 0:

        raise RuntimeError(
            "Invalid Spark execution duration."
        )

    return {
        "active_batches": len(active_batches),
        "active_processing_seconds": round(
            active_seconds, 6
        ),
        "spark_throughput": round(
            input_records / active_seconds,
            4,
        ),
        "spark_overall_rate": round(
            input_records / overall_seconds,
            4,
        ),
    }


def analyze_experiment(
    summary_path,
    bootstrap_servers,
):

    summary = load_json(summary_path)

    run_id = summary["run_id"]

    directory = summary_path.parent

    scope = load_json(
        directory / f"{run_id}_scope.json"
    )

    execution = load_json(
        directory / f"{run_id}_execution.json"
    )

    replay = load_json(
        directory / f"{run_id}_replay.json"
    )

    validation = load_json(
        directory / f"{run_id}_validation.json"
    )

    if not (
        summary["validation_passed"]
        and validation["validation_passed"]
        and execution["execution_status"] == "completed"
    ):

        raise RuntimeError(
            f"Unvalidated experiment: {run_id}"
        )

    if not (
        scope["run_id"]
        == validation["run_id"]
        == execution["experiment_run_id"]
        == run_id
    ):

        raise RuntimeError(
            "Experiment run ID mismatch."
        )

    inputs = read_kafka_range(
        bootstrap_servers,
        scope["input_topic"],
        scope["input_start_offset"],
        scope["input_end_offset_exclusive"],
    )

    outputs = read_kafka_range(
        bootstrap_servers,
        scope["output_topic"],
        scope["output_start_offset"],
        scope["output_end_offset_exclusive"],
    )

    if any(
        item["payload"]["run_id"] != run_id
        for item in outputs
    ):

        raise RuntimeError(
            "Output contains an unrelated run ID."
        )

    latency = measure_latencies(
        inputs,
        outputs,
        summary["window_seconds"],
        validation["watermark"],
    )

    spark = measure_spark_throughput(
        execution
    )

    if not (
        replay["messages_attempted"]
        == replay["messages_delivered"]
        == len(inputs)
        == execution["input_records"]
        == summary["input_records"]
    ):

        raise RuntimeError(
            "Input record count mismatch."
        )

    if not (
        len(outputs)
        == summary["output_records"]
        == execution["output_records"]
        == validation["actual_output_records"]
    ):

        raise RuntimeError(
            "Output record count mismatch."
        )

    if (
        latency["finalized_transactions"]
        != validation["finalized_transactions"]
        or latency["pending_transactions"]
        != validation["pending_transactions"]
    ):

        raise RuntimeError(
            "Finalized or pending transaction mismatch."
        )

    if (
        replay["delivery_failures"] != 0
        or replay["pending_delivery_count"] != 0
        or execution["rows_dropped_by_watermark"] != 0
        or validation["mismatch_count"] != 0
    ):

        raise RuntimeError(
            "Experiment data integrity failure."
        )

    return {
        "run_id": run_id,
        "window_seconds": summary["window_seconds"],
        "target_rate": summary["target_rate"],
        "actual_producer_rate": (
            replay["actual_rate_messages_per_second"]
        ),
        "producer_duration_seconds": (
            replay["duration_seconds"]
        ),
        "rate_deviation_percent": (
            replay["rate_deviation_percent"]
        ),
        "spark_duration_seconds": (
            execution["duration_seconds"]
        ),
        "active_batches": spark["active_batches"],
        "active_processing_seconds": (
            spark["active_processing_seconds"]
        ),
        "spark_throughput": spark["spark_throughput"],
        "spark_overall_rate": spark["spark_overall_rate"],
        "input_records": latency["input_records"],
        "output_records": latency["output_records"],
        "unique_input_hashes": latency["unique_input_hashes"],
        "unique_result_ids": latency["unique_result_ids"],
        "finalized_transactions": (
            latency["finalized_transactions"]
        ),
        "pending_transactions": (
            latency["pending_transactions"]
        ),
        "latency_samples": (
            latency["transaction_latency"]["samples"]
        ),
        "mean_latency_seconds": (
            latency["transaction_latency"]["mean_seconds"]
        ),
        "p95_latency_seconds": (
            latency["transaction_latency"]["p95_seconds"]
        ),
        "min_latency_seconds": (
            latency["transaction_latency"]["min_seconds"]
        ),
        "max_latency_seconds": (
            latency["transaction_latency"]["max_seconds"]
        ),
        "mean_window_completion_seconds": (
            latency["window_completion_latency"]["mean_seconds"]
        ),
        "p95_window_completion_seconds": (
            latency["window_completion_latency"]["p95_seconds"]
        ),
        "missing_input_records": (
            replay["messages_attempted"] - len(inputs)
        ),
        "missing_finalized_windows": (
            validation["expected_finalized_windows"]
            - len(outputs)
        ),
        "duplicate_inputs": (
            len(inputs) - latency["unique_input_hashes"]
        ),
        "duplicate_outputs": (
            len(outputs) - latency["unique_result_ids"]
        ),
        "watermark_drops": (
            execution["rows_dropped_by_watermark"]
        ),
        "validation_passed": True,
    }


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--directory",
        default="outputs/phase2/performance",
    )

    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
    )

    args = parser.parse_args()

    directory = Path(args.directory)

    summaries = sorted(
        directory.glob("perf-*_summary.json")
    )

    if not summaries:

        raise RuntimeError(
            "No performance experiments found."
        )

    results = []

    for summary_path in summaries:

        print(
            f"\nAnalyzing {summary_path.name}..."
        )

        result = analyze_experiment(
            summary_path,
            args.bootstrap_servers,
        )

        results.append(result)

        print(json.dumps(result, indent=4))

    results.sort(
        key=lambda item: (
            item["window_seconds"],
            item["target_rate"],
            item["run_id"],
        )
    )

    json_path = (
        directory / "performance_metrics.json"
    )

    csv_path = (
        directory / "performance_metrics.csv"
    )

    json_path.write_text(
        json.dumps(results, indent=4),
        encoding="utf-8",
    )

    with csv_path.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(results[0]),
        )

        writer.writeheader()

        writer.writerows(results)

    print("\n" + "=" * 60)
    print("ALL PERFORMANCE METRICS VALIDATED")
    print("=" * 60)

    print(f"Experiments: {len(results)}")
    print(f"JSON: {json_path}")
    print(f"CSV: {csv_path}")


if __name__ == "__main__":

    main()