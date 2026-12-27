import argparse
import json
import tempfile

from datetime import datetime, timezone
from decimal import Decimal, localcontext, ROUND_HALF_UP
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from transaction_schema import parse_kafka_transactions
from kafka_source import read_transaction_stream
from window_aggregations import build_window_aggregates


BOOTSTRAP_SERVERS = "broker:19092"
MICROS_PER_SECOND = 1_000_000


def utc_text(epoch_microseconds):

    return datetime.fromtimestamp(
        epoch_microseconds / MICROS_PER_SECOND,
        tz=timezone.utc,
    ).strftime("%Y-%m-%dT%H:%M:%SZ")


def decimal_average(total, count):

    with localcontext() as context:
        context.prec = 60

        result = (
            Decimal(total) / Decimal(count)
        ).quantize(
            Decimal("0.0001"),
            rounding=ROUND_HALF_UP,
        )

        return format(result, "f")


def build_reference(records, window_seconds):

    groups = {}
    window_micros = window_seconds * MICROS_PER_SECOND

    for row in records:

        event_us = row["event_us"]

        start = (
            event_us // window_micros
        ) * window_micros

        if start not in groups:

            groups[start] = {
                "count": 0,
                "value_sum": 0,
                "gas_sum": 0,
                "min_gas": row["gas_price"],
                "max_gas": row["gas_price"],
            }

        group = groups[start]

        group["count"] += 1
        group["value_sum"] += int(row["value_wei"])
        group["gas_sum"] += row["gas_price"]

        group["min_gas"] = min(
            group["min_gas"],
            row["gas_price"],
        )

        group["max_gas"] = max(
            group["max_gas"],
            row["gas_price"],
        )

    results = []

    for start, group in sorted(groups.items()):

        end = start + window_micros

        results.append({
            "window_start": utc_text(start),
            "window_end": utc_text(end),
            "window_seconds": window_seconds,
            "tx_count": group["count"],
            "total_value": str(group["value_sum"]),
            "avg_value": decimal_average(
                group["value_sum"],
                group["count"],
            ),
            "avg_gas_price": decimal_average(
                group["gas_sum"],
                group["count"],
            ),
            "min_gas_price": group["min_gas"],
            "max_gas_price": group["max_gas"],
        })

    return results


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--topic", default="raw-tx-stream")
    parser.add_argument("--start-offset", type=int, required=True)
    parser.add_argument("--end-offset", type=int, required=True)
    parser.add_argument(
        "--window-seconds",
        type=int,
        choices=[10, 30, 60],
        required=True,
    )
    parser.add_argument(
        "--watermark-seconds",
        type=int,
        default=120,
    )
    parser.add_argument("--output", required=True)

    args = parser.parse_args()

    expected_count = args.end_offset - args.start_offset

    if expected_count <= 0:
        parser.error("Invalid Kafka offset range.")

    if args.watermark_seconds <= 0:
        parser.error("Invalid watermark duration.")

    spark = (
        SparkSession.builder
        .appName("EthereumWindowValidation")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    start_offsets = json.dumps({
        args.topic: {"0": args.start_offset}
    })

    end_offsets = json.dumps({
        args.topic: {"0": args.end_offset}
    })

    actual = []

    def collect_finalized_windows(batch_df, batch_id):

        rows = (
            batch_df
            .withColumn(
                "window_start",
                F.date_format(
                    "window_start",
                    "yyyy-MM-dd'T'HH:mm:ss'Z'",
                ),
            )
            .withColumn(
                "window_end",
                F.date_format(
                    "window_end",
                    "yyyy-MM-dd'T'HH:mm:ss'Z'",
                ),
            )
            .collect()
        )

        for row in rows:

            result = row.asDict()

            result["total_value"] = format(
                result["total_value"], "f"
            )

            result["avg_value"] = format(
                result["avg_value"], ".4f"
            )

            result["avg_gas_price"] = format(
                result["avg_gas_price"], ".4f"
            )

            actual.append(result)

        print(
            f"Batch {batch_id} | "
            f"Finalized windows: {len(rows)}"
        )

    try:

        # Read the exact experiment range for the
        # independent reference calculation.
        batch_input = (
            spark.read
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                BOOTSTRAP_SERVERS,
            )
            .option(
                "assign",
                json.dumps({args.topic: [0]}),
            )
            .option("startingOffsets", start_offsets)
            .option("endingOffsets", end_offsets)
            .option("failOnDataLoss", "true")
            .load()
        )

        records = (
            parse_kafka_transactions(batch_input)
            .select(
                "is_valid",
                F.unix_micros("event_time").alias("event_us"),
                "value_wei",
                "gas_price",
            )
            .collect()
        )

        if len(records) != expected_count:
            raise RuntimeError("Reference row count mismatch.")

        if not all(row["is_valid"] for row in records):
            raise RuntimeError("Invalid reference transactions.")

        max_event_us = max(
            row["event_us"] for row in records
        )

        watermark_us = (
            max_event_us
            - args.watermark_seconds * MICROS_PER_SECOND
        )

        reference = build_reference(
            records,
            args.window_seconds,
        )

        watermark_text = utc_text(watermark_us)

        expected = [
            row for row in reference
            if row["window_end"] <= watermark_text
        ]

        # Run stateful Structured Streaming aggregation.
        stream = read_transaction_stream(
            spark=spark,
            topic=args.topic,
            starting_offsets=start_offsets,
            max_offsets_per_trigger=2000,
        ).filter(
            (F.col("kafka_partition") == 0)
            & (F.col("kafka_offset") < args.end_offset)
        )

        aggregated = build_window_aggregates(
            stream,
            window_seconds=args.window_seconds,
            watermark_seconds=args.watermark_seconds,
        )

        with tempfile.TemporaryDirectory(
            prefix="window-validation-"
        ) as checkpoint:

            query = (
                aggregated.writeStream
                .foreachBatch(collect_finalized_windows)
                .option("checkpointLocation", checkpoint)
                .outputMode("append")
                .trigger(availableNow=True)
                .start()
            )

            try:
                if not query.awaitTermination(300):
                    raise TimeoutError("Window validation timed out.")

                progress = query.recentProgress

            finally:
                if query.isActive:
                    query.stop()

        actual.sort(
            key=lambda row: row["window_start"]
        )

        finalized_transactions = sum(
            row["tx_count"] for row in actual
        )

        dropped_by_watermark = sum(
            operator.get("numRowsDroppedByWatermark", 0)
            for batch in progress
            for operator in batch.get("stateOperators", [])
        )

        input_rows = sum(
            batch.get("numInputRows", 0)
            for batch in progress
        )

        metrics = {
            "topic": args.topic,
            "start_offset": args.start_offset,
            "end_offset_exclusive": args.end_offset,
            "window_seconds": args.window_seconds,
            "watermark_seconds": args.watermark_seconds,
            "max_event_time": utc_text(max_event_us),
            "expected_watermark": watermark_text,
            "reference_input_records": len(records),
            "streaming_input_records": input_rows,
            "total_reference_windows": len(reference),
            "expected_finalized_windows": len(expected),
            "actual_finalized_windows": len(actual),
            "pending_windows": len(reference) - len(expected),
            "finalized_transactions": finalized_transactions,
            "pending_transactions": (
                expected_count - finalized_transactions
            ),
            "rows_dropped_by_watermark": dropped_by_watermark,
            "reference_match": actual == expected,
            "validation_passed": (
                actual == expected
                and input_rows == expected_count
                and dropped_by_watermark == 0
            ),
        }

        print("\n" + "=" * 60)
        print("WINDOW VALIDATION RESULTS")
        print("=" * 60)
        print(json.dumps(metrics, indent=4))

        report = {
            **metrics,
            "windows": actual,
        }

        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)

        output.write_text(
            json.dumps(report, indent=4),
            encoding="utf-8",
        )

        print(f"\nReport saved: {output}")

        if not metrics["validation_passed"]:
            raise RuntimeError("Window validation failed.")

        print("\nWINDOW VALIDATION PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()