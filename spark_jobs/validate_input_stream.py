import argparse
import json
import tempfile

from pathlib import Path
from collections import Counter

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kafka_source import read_transaction_stream


def main():

    parser = argparse.ArgumentParser(
        description="Validate the real Ethereum Kafka stream."
    )

    parser.add_argument("--topic", default="raw-tx-stream")
    parser.add_argument("--start-offset", type=int, required=True)
    parser.add_argument("--expected-count", type=int, required=True)
    parser.add_argument("--max-offsets-per-trigger", type=int, default=2000)
    parser.add_argument("--output", required=True)

    args = parser.parse_args()

    if args.start_offset < 0 or args.expected_count <= 0:
        parser.error("Invalid offset or expected count.")

    spark = (
        SparkSession.builder
        .appName("EthereumInputValidation")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    starting_offsets = json.dumps({
        args.topic: {
            "0": args.start_offset
        }
    })

    metrics = {
        "topic": args.topic,
        "start_offset": args.start_offset,
        "expected_records": args.expected_count,
        "input_records": 0,
        "valid_records": 0,
        "invalid_records": 0,
        "micro_batches": 0,
        "first_event_time": None,
        "last_event_time": None,
        "offsets_contiguous": True,
    }

    invalid_reasons = Counter()
    next_expected_offset = args.start_offset

    def process_batch(batch_df, batch_id):

        nonlocal next_expected_offset

        batch_df.persist()

        try:

            valid_event = F.when(
                F.col("is_valid"),
                F.col("event_time"),
            )

            stats = batch_df.agg(
                F.count("*").alias("total"),
                F.sum(
                    F.when(F.col("is_valid"), 1).otherwise(0)
                ).alias("valid"),
                F.min("kafka_offset").alias("min_offset"),
                F.max("kafka_offset").alias("max_offset"),
                F.countDistinct("kafka_offset").alias(
                    "distinct_offsets"
                ),
                F.min("kafka_partition").alias("min_partition"),
                F.max("kafka_partition").alias("max_partition"),
                F.date_format(
                    F.min(valid_event),
                    "yyyy-MM-dd'T'HH:mm:ss",
                ).alias("first_event"),
                F.date_format(
                    F.max(valid_event),
                    "yyyy-MM-dd'T'HH:mm:ss",
                ).alias("last_event"),
            ).first()

            total = stats["total"]

            if total == 0:
                return

            valid = stats["valid"]
            invalid = total - valid

            metrics["input_records"] += total
            metrics["valid_records"] += valid
            metrics["invalid_records"] += invalid
            metrics["micro_batches"] += 1

            contiguous = (
                stats["min_partition"] == 0
                and stats["max_partition"] == 0
                and stats["min_offset"] == next_expected_offset
                and stats["distinct_offsets"] == total
                and stats["max_offset"] - stats["min_offset"] + 1
                == total
            )

            metrics["offsets_contiguous"] = (
                metrics["offsets_contiguous"] and contiguous
            )

            next_expected_offset = stats["max_offset"] + 1

            if stats["first_event"] is not None:

                previous = metrics["first_event_time"]

                metrics["first_event_time"] = (
                    min(previous, stats["first_event"])
                    if previous is not None
                    else stats["first_event"]
                )

            if stats["last_event"] is not None:

                previous = metrics["last_event_time"]

                metrics["last_event_time"] = (
                    max(previous, stats["last_event"])
                    if previous is not None
                    else stats["last_event"]
                )

            if invalid > 0:

                reasons = (
                    batch_df
                    .filter(~F.col("is_valid"))
                    .groupBy("invalid_reason")
                    .count()
                    .collect()
                )

                for row in reasons:
                    invalid_reasons[row["invalid_reason"]] += row["count"]

            print(
                f"Batch {batch_id} | "
                f"Total: {total:,} | "
                f"Valid: {valid:,} | "
                f"Invalid: {invalid:,} | "
                f"Offsets contiguous: {contiguous}"
            )

        finally:
            batch_df.unpersist()

    try:

        stream = read_transaction_stream(
            spark=spark,
            topic=args.topic,
            starting_offsets=starting_offsets,
            max_offsets_per_trigger=args.max_offsets_per_trigger,
        )

        with tempfile.TemporaryDirectory(
            prefix="input-validation-"
        ) as checkpoint:

            query = (
                stream.writeStream
                .foreachBatch(process_batch)
                .option("checkpointLocation", checkpoint)
                .outputMode("append")
                .trigger(availableNow=True)
                .start()
            )

            try:
                if not query.awaitTermination(300):
                    raise TimeoutError(
                        "Validation exceeded 300 seconds."
                    )
            finally:
                if query.isActive:
                    query.stop()

        metrics["end_offset_exclusive"] = next_expected_offset
        metrics["invalid_reasons"] = dict(invalid_reasons)

        metrics["validation_passed"] = (
            metrics["input_records"] == args.expected_count
            and metrics["valid_records"] == args.expected_count
            and metrics["invalid_records"] == 0
            and metrics["offsets_contiguous"]
            and next_expected_offset
            == args.start_offset + args.expected_count
        )

        report = json.dumps(metrics, indent=4)

        print("\n" + "=" * 60)
        print("STREAM INPUT VALIDATION RESULTS")
        print("=" * 60)
        print(report)

        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(report, encoding="utf-8")

        print(f"\nReport saved: {output}")

        if not metrics["validation_passed"]:
            raise RuntimeError("Stream input validation failed.")

        print("\nSTREAM INPUT VALIDATION PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()