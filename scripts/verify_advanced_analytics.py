import argparse
import hashlib
import json
import math
import statistics
import time
import uuid

from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP, localcontext
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition


ROOT = Path(__file__).resolve().parents[1]

OUTPUT = ROOT / "outputs" / "phase2" / "streaming"

METRICS = (
    "transaction_value",
    "gas_price",
    "sender_activity",
    "recipient_activity",
)

# Floating-point tolerances.

THRESHOLD_TOLERANCE = 1e-9
SCORE_TOLERANCE = 1e-6


def read_kafka_range(
    bootstrap_servers,
    topic,
    start,
    end,
    timeout=180,
):
    """
    Read an exact Kafka offset range from partition zero.
    """

    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": f"advanced-verification-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "auto.offset.reset": "error",
    })

    records = []

    try:

        low, high = consumer.get_watermark_offsets(
            TopicPartition(topic, 0),
            timeout=10,
        )

        if start < low or end > high or end < start:
            raise RuntimeError(
                f"Unavailable offset range for {topic}."
            )

        consumer.assign([
            TopicPartition(topic, 0, start)
        ])

        deadline = time.monotonic() + timeout

        while len(records) < end - start:

            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Kafka read timed out: {topic}"
                )

            message = consumer.poll(1.0)

            if message is None:
                continue

            if message.error():
                raise RuntimeError(
                    str(message.error())
                )

            expected_offset = start + len(records)

            if message.offset() != expected_offset:
                raise RuntimeError(
                    f"Unexpected offset in {topic}: "
                    f"{message.offset()}"
                )

            records.append({
                "offset": message.offset(),

                "key": (
                    message.key().decode("utf-8")
                    if message.key() is not None
                    else None
                ),

                "payload": json.loads(
                    message.value().decode("utf-8")
                ),
            })

        return records

    finally:

        consumer.close()


def parse_timestamp(value):

    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.tzinfo is None:

        timestamp = timestamp.replace(
            tzinfo=timezone.utc
        )

    return timestamp.astimezone(
        timezone.utc
    )


def timestamp_string(timestamp):

    return timestamp.strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def get_window_start(timestamp, window_seconds):

    epoch = datetime(
        1970, 1, 1,
        tzinfo=timezone.utc,
    )

    seconds = (timestamp - epoch) // timedelta(
        seconds=1
    )

    aligned = (
        seconds // window_seconds
    ) * window_seconds

    return epoch + timedelta(
        seconds=aligned
    )


def decimal_average(total, count):

    with localcontext() as context:

        context.prec = 80

        return format(
            (
                Decimal(total) / Decimal(count)
            ).quantize(
                Decimal("0.0001"),
                rounding=ROUND_HALF_UP,
            ),
            "f",
        )


def rank_addresses(counts, top_n):

    ranked = sorted(
        counts.items(),
        key=lambda item: (-item[1], item[0]),
    )

    return [
        {
            "rank": rank,
            "address": address,
            "tx_count": count,
        }

        for rank, (address, count) in enumerate(
            ranked[:top_n],
            start=1,
        )
    ]


def anomaly_reference(
    observations,
    metric,
    threshold,
    min_samples,
):
    """
    Independent population Z-score calculation.
    """

    if len(observations) < min_samples:
        return [], []

    values = [
        float(value)
        for _, value in observations
    ]

    mean = statistics.mean(values)
    stddev = statistics.pstdev(values)

    if stddev == 0:
        return [], []

    certain = []
    borderline = []

    for (subject, original), number in zip(
        observations,
        values,
    ):

        z_score = (
            number - mean
        ) / stddev

        decision_score = (
            abs(z_score)
            if metric == "gas_price"
            else z_score
        )

        result = {
            "subject_id": subject,
            "observed_value": str(original),
            "z_score": z_score,

            "direction": (
                "low"
                if z_score < 0
                else "high"
            ),
        }

        if decision_score > (
            threshold + THRESHOLD_TOLERANCE
        ):

            certain.append(result)

        elif abs(
            decision_score - threshold
        ) <= THRESHOLD_TOLERANCE:

            borderline.append(result)

    def ranking_key(item):

        return (
            -abs(item["z_score"]),
            item["subject_id"],
            item["observed_value"],
        )

    certain.sort(key=ranking_key)
    borderline.sort(key=ranking_key)

    return certain, borderline


def build_reference(records, args):

    grouped = defaultdict(list)

    previous = None
    seen_hashes = set()

    for item in records:

        transaction = item["payload"]

        tx_hash = transaction["hash"]

        if tx_hash in seen_hashes:
            raise RuntimeError(
                f"Duplicate input hash: {tx_hash}"
            )

        seen_hashes.add(tx_hash)

        if item["key"] != tx_hash:
            raise RuntimeError(
                "Input Kafka key mismatch."
            )

        if (
            not isinstance(transaction["value"], str)
            or not transaction["value"].isascii()
            or not transaction["value"].isdigit()
            or type(transaction["gas_price"]) is not int
            or transaction["gas_price"] < 0
        ):
            raise RuntimeError(
                "Invalid input numeric fields."
            )

        timestamp = parse_timestamp(
            transaction["block_timestamp"]
        )

        if previous is not None and timestamp < previous:
            raise RuntimeError(
                "This reference requires chronological input."
            )

        previous = timestamp

        window_start = get_window_start(
            timestamp,
            args.window_seconds,
        )

        grouped[window_start].append(
            transaction
        )

    if previous is None:
        raise RuntimeError("Empty input range.")

    watermark = previous - timedelta(
        seconds=args.watermark_seconds
    )

    finalized = {}

    for start, transactions in grouped.items():

        end = start + timedelta(
            seconds=args.window_seconds
        )

        if end > watermark:
            continue

        values = [
            int(tx["value"])
            for tx in transactions
        ]

        gas_prices = [
            tx["gas_price"]
            for tx in transactions
        ]

        senders = Counter(
            tx["from_address"].lower()

            for tx in transactions

            if tx["from_address"]
        )

        recipients = Counter(
            tx["to_address"].lower()

            for tx in transactions

            if tx["to_address"]
        )

        observations = {
            "transaction_value": [
                (tx["hash"], int(tx["value"]))

                for tx in transactions
            ],

            "gas_price": [
                (tx["hash"], tx["gas_price"])

                for tx in transactions
            ],

            "sender_activity": list(
                senders.items()
            ),

            "recipient_activity": list(
                recipients.items()
            ),
        }

        anomalies = {}

        for metric in METRICS:

            certain, borderline = anomaly_reference(
                observations[metric],
                metric,
                args.z_threshold,
                args.min_samples,
            )

            anomalies[metric] = {
                "certain": certain,
                "borderline": borderline,
            }

        count = len(transactions)

        finalized[timestamp_string(start)] = {
            "window_end": timestamp_string(end),
            "window_seconds": args.window_seconds,
            "tx_count": count,
            "total_value": str(sum(values)),

            "avg_value": decimal_average(
                sum(values),
                count,
            ),

            "avg_gas_price": decimal_average(
                sum(gas_prices),
                count,
            ),

            "min_gas_price": min(gas_prices),
            "max_gas_price": max(gas_prices),

            "top_senders": rank_addresses(
                senders,
                args.top_n,
            ),

            "top_recipients": rank_addresses(
                recipients,
                args.top_n,
            ),

            "anomalies": anomalies,
        }

    return finalized, len(grouped), watermark


def verify_anomaly_metric(
    actual,
    reference,
    label,
    sample_limit,
    errors,
):

    certain = reference["certain"]
    borderline = reference["borderline"]

    minimum_count = len(certain)

    maximum_count = (
        len(certain) + len(borderline)
    )

    if not isinstance(actual, dict):

        errors.append(
            f"{label}: missing anomaly result."
        )

        return

    count = actual.get("count")
    samples = actual.get("samples")

    if (
        type(count) is not int
        or not minimum_count <= count <= maximum_count
    ):

        errors.append(
            f"{label}: anomaly count mismatch. "
            f"Expected {minimum_count}-{maximum_count}, "
            f"received {count}."
        )

        return

    if (
        not isinstance(samples, list)
        or len(samples) != min(count, sample_limit)
    ):

        errors.append(
            f"{label}: sample count mismatch."
        )

        return

    if any(
        not isinstance(sample, dict)
        for sample in samples
    ):

        errors.append(
            f"{label}: invalid sample structure."
        )

        return

    sample_ids = [
        sample.get("subject_id")
        for sample in samples
    ]

    required_ids = [
        item["subject_id"]

        for item in certain[:sample_limit]
    ]

    if (
        sample_ids[:len(required_ids)]
        != required_ids
    ):

        errors.append(
            f"{label}: ranked anomaly samples mismatch."
        )

    if len(set(sample_ids)) != len(sample_ids):

        errors.append(
            f"{label}: duplicate anomaly samples."
        )

    borderline_ids = {
        item["subject_id"]
        for item in borderline
    }

    remaining_ids = sample_ids[len(required_ids):]

    if not set(remaining_ids).issubset(borderline_ids):

        errors.append(
            f"{label}: unexpected borderline sample."
        )

    expected_order = [

        item["subject_id"]

        for item in borderline

        if item["subject_id"] in remaining_ids
    ]

    if remaining_ids != expected_order:

        errors.append(
            f"{label}: borderline ranking mismatch."
        )

    expected_samples = {
        item["subject_id"]: item

        for item in certain + borderline
    }

    for rank, sample in enumerate(
        samples,
        start=1,
    ):

        subject = sample.get("subject_id")
        expected = expected_samples.get(subject)

        if expected is None:

            errors.append(
                f"{label}: invalid anomaly subject."
            )

            continue

        for field in (
            "observed_value",
            "direction",
        ):

            if sample.get(field) != expected[field]:

                errors.append(
                    f"{label}: {subject} {field} mismatch."
                )

        if sample.get("rank") != rank:

            errors.append(
                f"{label}: invalid anomaly rank."
            )

        score = sample.get("z_score")

        if (
            type(score) not in (int, float)
            or not math.isfinite(score)
            or not math.isclose(
                score,
                expected["z_score"],
                rel_tol=0,
                abs_tol=SCORE_TOLERANCE,
            )
        ):

            errors.append(
                f"{label}: {subject} Z-score mismatch."
            )


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
    )

    parser.add_argument(
        "--scope",
        type=Path,
        default=OUTPUT / "advanced_smoke_scope.json",
    )

    parser.add_argument(
        "--report",
        type=Path,
        default=OUTPUT / "advanced_validation.json",
    )

    parser.add_argument(
        "--window-seconds",
        type=int,
        choices=[10, 30, 60],
        default=10,
    )

    parser.add_argument(
        "--watermark-seconds",
        type=int,
        default=120,
    )

    parser.add_argument(
        "--top-n",
        type=int,
        default=5,
    )

    parser.add_argument(
        "--z-threshold",
        type=float,
        default=3.0,
    )

    parser.add_argument(
        "--min-samples",
        type=int,
        default=10,
    )

    parser.add_argument(
        "--sample-limit",
        type=int,
        default=5,
    )

    args = parser.parse_args()

    if (
        args.watermark_seconds <= 0
        or args.top_n <= 0
        or args.min_samples < 2
        or args.sample_limit <= 0
        or not math.isfinite(args.z_threshold)
        or args.z_threshold <= 0
    ):
        parser.error("Invalid analytics configuration.")

    scope = json.loads(
        args.scope.read_text(
            encoding="utf-8-sig"
        )
    )

    print("Reading original Kafka transactions...")

    source = read_kafka_range(
        args.bootstrap_servers,
        scope["input_topic"],
        scope["input_start_offset"],
        scope["input_end_offset_exclusive"],
    )

    print(
        f"Input transactions: {len(source):,}"
    )

    reference, total_windows, watermark = (
        build_reference(source, args)
    )

    print(
        f"Expected finalized windows: {len(reference)}"
    )

    print("Reading advanced Kafka results...")

    results = read_kafka_range(
        args.bootstrap_servers,
        scope["output_topic"],
        scope["output_start_offset"],
        scope["output_end_offset_exclusive"],
    )

    expected_config = {
        "top_n": args.top_n,
        "z_threshold": args.z_threshold,
        "min_samples": args.min_samples,
        "sample_limit": args.sample_limit,
        "watermark_seconds": args.watermark_seconds,
    }

    errors = []

    seen = set()
    seen_ids = set()

    actual_anomaly_counts = Counter({
        metric: 0
        for metric in METRICS
    })

    reference_minimum = Counter({
        metric: 0
        for metric in METRICS
    })

    reference_maximum = Counter({
        metric: 0
        for metric in METRICS
    })

    borderline_cases = []

    for start, expected in reference.items():

        for metric in METRICS:

            item = expected["anomalies"][metric]

            minimum = len(item["certain"])

            maximum = (
                minimum + len(item["borderline"])
            )

            reference_minimum[metric] += minimum
            reference_maximum[metric] += maximum

            if item["borderline"]:

                borderline_cases.append({
                    "window_start": start,
                    "metric": metric,
                    "observations": len(
                        item["borderline"]
                    ),
                })

    fields = (
        "window_end",
        "window_seconds",
        "tx_count",
        "total_value",
        "avg_value",
        "avg_gas_price",
        "min_gas_price",
        "max_gas_price",
        "top_senders",
        "top_recipients",
    )

    for item in results:

        actual = item["payload"]

        start = actual.get("window_start")
        result_id = actual.get("result_id")

        if start in seen:

            errors.append(
                f"Duplicate window: {start}"
            )

        seen.add(start)

        if result_id in seen_ids:

            errors.append(
                f"Duplicate result ID: {result_id}"
            )

        seen_ids.add(result_id)

        identity = (
            f"{scope['run_id']}"
            f"|advanced_window_summary"
            f"|{args.window_seconds}"
            f"|{start}"
        )

        expected_id = hashlib.sha256(
            identity.encode("utf-8")
        ).hexdigest()

        if (
            item["key"] != expected_id
            or result_id != expected_id
        ):

            errors.append(
                f"{start}: result ID or Kafka key mismatch."
            )

        if (
            actual.get("schema_version") != 2
            or actual.get("analysis_type")
            != "advanced_window_summary"
            or actual.get("run_id") != scope["run_id"]
            or actual.get("analysis_config")
            != expected_config
        ):

            errors.append(
                f"{start}: metadata mismatch."
            )

        if start not in reference:

            errors.append(
                f"Unexpected finalized window: {start}"
            )

            continue

        expected = reference[start]

        for field in fields:

            if actual.get(field) != expected[field]:

                errors.append(
                    f"{start}: {field} mismatch."
                )

        anomalies = actual.get("anomalies")

        if not isinstance(anomalies, dict):

            errors.append(
                f"{start}: missing anomaly data."
            )

            continue

        for metric in METRICS:

            observed = anomalies.get(metric)

            verify_anomaly_metric(
                observed,
                expected["anomalies"][metric],
                f"{start} / {metric}",
                args.sample_limit,
                errors,
            )

            if (
                isinstance(observed, dict)
                and type(observed.get("count")) is int
            ):

                actual_anomaly_counts[metric] += (
                    observed["count"]
                )

    missing_windows = set(reference) - seen

    if missing_windows:

        errors.append(
            f"Missing windows: {len(missing_windows)}"
        )

    if len(results) != len(reference):

        errors.append(
            "Output record count mismatch."
        )

    finalized_transactions = sum(
        item["tx_count"]

        for item in reference.values()
    )

    report = {
        "run_id": scope["run_id"],
        "input_topic": scope["input_topic"],
        "output_topic": scope["output_topic"],
        "window_seconds": args.window_seconds,
        "watermark": timestamp_string(watermark),
        "input_transactions": len(source),
        "total_reference_windows": total_windows,
        "expected_finalized_windows": len(reference),
        "actual_output_records": len(results),
        "unique_result_ids": len(seen_ids),

        "pending_windows": (
            total_windows - len(reference)
        ),

        "finalized_transactions": finalized_transactions,

        "pending_transactions": (
            len(source) - finalized_transactions
        ),

        "anomaly_counts": dict(
            actual_anomaly_counts
        ),

        "reference_anomaly_count_minimum": dict(
            reference_minimum
        ),

        "reference_anomaly_count_maximum": dict(
            reference_maximum
        ),

        "threshold_borderline_observations": sum(
            case["observations"]

            for case in borderline_cases
        ),

        "borderline_cases": borderline_cases,
        "mismatch_count": len(errors),
        "error_samples": errors[:30],
        "validation_passed": len(errors) == 0,
    }

    args.report.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    args.report.write_text(
        json.dumps(
            report,
            indent=4,
        ),
        encoding="utf-8",
    )

    print("\n" + "=" * 60)
    print("ADVANCED ANALYTICS VALIDATION RESULTS")
    print("=" * 60)

    print(
        json.dumps(
            report,
            indent=4,
        )
    )

    print(f"\nReport saved: {args.report}")

    if errors:

        raise SystemExit(1)

    print(
        "\nALL ADVANCED ANALYTICS VALIDATION CHECKS PASSED"
    )


if __name__ == "__main__":
    main()