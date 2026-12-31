import argparse
import json
import re
import time

from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kafka_source import read_transaction_stream
from window_aggregations import build_window_aggregates

from anomaly_detection import validate_parameters

from advanced_window_analytics import (
    enrich_finalized_windows,
    build_advanced_kafka_output,
)

from performance_control import (
    build_trigger_metrics,
    wait_for_benchmark,
    write_json_atomic,
)


CHECKPOINT_ROOT = Path("/opt/spark/checkpoints")

PROGRESS_HISTORY_LIMIT = 2000


def prepare_checkpoint(args, spark):

    checkpoint = (
        CHECKPOINT_ROOT
        / args.run_id
        / f"advanced_window_summary_{args.window_seconds}s"
    )

    checkpoint.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    manifest_path = checkpoint.with_suffix(".json")

    configuration = {
        "schema_version": "advanced_window_summary_v2",
        "run_id": args.run_id,
        "input_topic": args.topic,
        "output_topic": args.output_topic,
        "bootstrap_servers": args.bootstrap_servers,
        "start_offset": args.start_offset,
        "window_seconds": args.window_seconds,
        "watermark_seconds": args.watermark_seconds,
        "max_offsets_per_trigger": (
            args.max_offsets_per_trigger
        ),
        "top_n": args.top_n,
        "z_threshold": args.z_threshold,
        "min_samples": args.min_samples,
        "sample_limit": args.sample_limit,
        "spark_version": spark.version,
        "shuffle_partitions": spark.conf.get(
            "spark.sql.shuffle.partitions"
        ),
        "timezone": spark.conf.get(
            "spark.sql.session.timeZone"
        ),
    }

    if manifest_path.exists():

        previous = json.loads(
            manifest_path.read_text(
                encoding="utf-8"
            )
        )

        if previous != configuration:
            raise RuntimeError(
                "Checkpoint configuration mismatch. "
                "Use a new run ID."
            )

    else:

        if checkpoint.exists():
            raise RuntimeError(
                "Checkpoint exists without a manifest."
            )

        temporary = manifest_path.with_suffix(
            ".json.tmp"
        )

        temporary.write_text(
            json.dumps(
                configuration,
                indent=4,
            ),
            encoding="utf-8",
        )

        temporary.replace(manifest_path)

    return checkpoint


def create_batch_writer(args, batch_reports):

    def write_batch(batch_df, batch_id):

        started = time.perf_counter()

        cached_batch = batch_df.persist(
            StorageLevel.MEMORY_AND_DISK
        )

        enriched = None

        try:

            finalized_windows = cached_batch.count()

            if finalized_windows == 0:

                batch_reports.append({
                    "batch_id": batch_id,
                    "finalized_windows": 0,
                    "finalized_transactions": 0,
                    "kafka_write_seconds": 0.0,
                    "duration_seconds": round(
                        time.perf_counter() - started,
                        6,
                    ),
                })

                print(
                    f"Batch {batch_id}: "
                    "No finalized windows."
                )

                return

            enriched = enrich_finalized_windows(
                cached_batch,
                top_n=args.top_n,
                z_threshold=args.z_threshold,
                min_samples=args.min_samples,
                sample_limit=args.sample_limit,
            ).persist(
                StorageLevel.MEMORY_AND_DISK
            )

            # Validate the enriched result before publishing.

            invalid_result = (
                F.col("top_senders").isNull()
                | F.col("top_recipients").isNull()
                | F.col("anomalies").isNull()
                | F.col("total_value").isNull()
                | F.col("avg_value").isNull()
                | F.col("avg_gas_price").isNull()
            )

            statistics = enriched.agg(

                F.count("*")
                .alias("output_records"),

                F.sum("tx_count")
                .alias("finalized_transactions"),

                F.count(
                    F.when(
                        invalid_result,
                        F.lit(1),
                    )
                ).alias("invalid_records"),

            ).first()

            if (
                statistics.output_records
                != finalized_windows
            ):
                raise RuntimeError(
                    "Finalized window count mismatch."
                )

            if statistics.invalid_records != 0:
                raise RuntimeError(
                    "Invalid analytics results detected."
                )

            kafka_output = build_advanced_kafka_output(
                enriched,
                run_id=args.run_id,
                top_n=args.top_n,
                z_threshold=args.z_threshold,
                min_samples=args.min_samples,
                sample_limit=args.sample_limit,
                watermark_seconds=args.watermark_seconds,
            )

            kafka_started = time.perf_counter()

            (
                kafka_output.write
                .format("kafka")
                .option(
                    "kafka.bootstrap.servers",
                    args.bootstrap_servers,
                )
                .option(
                    "topic",
                    args.output_topic,
                )
                .save()
            )

            kafka_duration = (
                time.perf_counter() - kafka_started
            )

            # Controlled crash point for fault-tolerance testing.
            # Disabled during normal execution.

            if (
                args.fault_after_kafka_write_marker is not None
                and batch_id > 0
                and not Path(
                    args.fault_after_kafka_write_marker
                ).exists()
            ):

                write_json_atomic(
                    args.fault_after_kafka_write_marker,
                    {
                        "run_id": args.run_id,
                        "batch_id": batch_id,
                        "finalized_windows": (
                            statistics.output_records
                        ),
                        "finalized_transactions": (
                            statistics.finalized_transactions
                        ),
                        "kafka_write_completed": True,
                        "timestamp_utc": datetime.now(
                            timezone.utc
                        ).isoformat(),
                    },
                )

                print(
                    f"FAULT INJECTION READY: batch {batch_id}",
                    flush=True,
                )

                # Allow the external test controller to kill
                # the container before foreachBatch returns.
                time.sleep(120)

                raise RuntimeError(
                    "Fault injection timeout: container was not killed."
                )

            report = {
                "batch_id": batch_id,

                "finalized_windows": (
                    statistics.output_records
                ),

                "finalized_transactions": (
                    statistics.finalized_transactions
                ),

                "kafka_write_seconds": round(
                    kafka_duration,
                    6,
                ),

                "duration_seconds": round(
                    time.perf_counter() - started,
                    6,
                ),
            }

            batch_reports.append(report)

            print(
                f"Batch {batch_id}: "
                f"{report['finalized_windows']} windows, "
                f"{report['finalized_transactions']} transactions."
            )

        finally:

            if enriched is not None:

                enriched.unpersist()

            cached_batch.unpersist()

    return write_batch


def main():

    parser = argparse.ArgumentParser(
        description="Advanced Ethereum streaming analytics."
    )

    parser.add_argument(
        "--bootstrap-servers",
        default="broker:19092",
    )

    parser.add_argument(
        "--topic",
        default="raw-tx-stream",
    )

    parser.add_argument(
        "--output-topic",
        default="analysis-results",
    )

    parser.add_argument(
        "--run-id",
        required=True,
    )

    parser.add_argument(
        "--start-offset",
        type=int,
        required=True,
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
        "--max-offsets-per-trigger",
        type=int,
        default=2000,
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

    parser.add_argument(
        "--mode",
        choices=[
            "available-now",
            "processing-time",
        ],
        default="available-now",
    )

    parser.add_argument(
        "--trigger-seconds",
        type=int,
        default=5,
    )

    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=900,
    )

    parser.add_argument(
        "--report",
        required=True,
    )

    parser.add_argument(
    "--benchmark-ready",
    default=None,
    )

    parser.add_argument(
        "--expected-input-records",
        type=int,
        default=None,
    )

    parser.add_argument(
        "--expected-output-records",
        type=int,
        default=None,
    )

    parser.add_argument(
        "--fault-after-kafka-write-marker",
        default=None,
    )

    parser.add_argument(
        "--query-identity-file",
        default=None,
    )

    args = parser.parse_args()

    if not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_-]{0,80}",
        args.run_id,
    ):
        parser.error("Invalid run ID.")

    if args.start_offset < 0:
        parser.error("Invalid start offset.")

    if args.watermark_seconds <= 0:
        parser.error("Invalid watermark.")

    if args.max_offsets_per_trigger <= 0:
        parser.error("Invalid micro-batch limit.")

    if args.top_n <= 0:
        parser.error("Invalid top_n.")

    if args.trigger_seconds <= 0:
        parser.error("Invalid trigger interval.")

    if args.timeout_seconds <= 0:
        parser.error("Invalid timeout.")

    if args.topic == args.output_topic:
        parser.error(
            "Input and output topics must differ."
        )

    try:

        validate_parameters(
            args.z_threshold,
            args.min_samples,
            args.sample_limit,
        )

    except ValueError as error:

        parser.error(str(error))


    if args.benchmark_ready is not None:

        if args.mode != "processing-time":

            parser.error(
                "Benchmark requires processing-time mode."
            )

        if (
            args.expected_input_records is None
            or args.expected_input_records <= 0
            or args.expected_output_records is None
            or args.expected_output_records <= 0
        ):

            parser.error(
                "Valid benchmark record counts are required."
            )

        if Path(args.benchmark_ready).exists():

            parser.error(
                "Benchmark ready file already exists."
            )

    if args.fault_after_kafka_write_marker is not None:

        if args.mode != "available-now":

            parser.error(
                "Fault injection requires available-now mode."
            )

        if args.query_identity_file is None:

            parser.error(
                "Fault injection requires a query identity file."
            )

        if Path(args.fault_after_kafka_write_marker).exists():

            parser.error(
                "Fault marker already exists."
            )

    if args.query_identity_file is not None:

        if Path(args.query_identity_file).exists():

            parser.error(
                "Query identity file already exists."
            )

    spark = (
        SparkSession.builder
        .appName("AdvancedEthereumStreamingAnalytics")
        .config(
            "spark.sql.streaming.numRecentProgressUpdates",
            str(PROGRESS_HISTORY_LIMIT),
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    batch_reports = []

    started_at = datetime.now(timezone.utc)
    started = time.perf_counter()

    try:

        if (
            spark.conf.get(
                "spark.sql.session.timeZone"
            ) != "UTC"
        ):
            raise RuntimeError(
                "Spark session time zone must be UTC."
            )

        checkpoint = prepare_checkpoint(
            args,
            spark,
        )

        starting_offsets = json.dumps({
            args.topic: {
                "0": args.start_offset
            }
        })

        stream = read_transaction_stream(
            spark=spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            starting_offsets=starting_offsets,
            max_offsets_per_trigger=(
                args.max_offsets_per_trigger
            ),
        )

        aggregated = build_window_aggregates(
            stream,
            window_seconds=args.window_seconds,
            watermark_seconds=args.watermark_seconds,
            include_transactions=True,
        )

        writer = (
            aggregated.writeStream
            .outputMode("append")
            .option(
                "checkpointLocation",
                str(checkpoint),
            )
            .foreachBatch(
                create_batch_writer(
                    args,
                    batch_reports,
                )
            )
        )

        if args.mode == "available-now":

            writer = writer.trigger(
                availableNow=True
            )

        else:

            writer = writer.trigger(
                processingTime=(
                    f"{args.trigger_seconds} seconds"
                )
            )

        query = writer.start()

        if args.query_identity_file is not None:

            write_json_atomic(
                args.query_identity_file,
                {
                    "run_id": args.run_id,
                    "query_id": str(query.id),
                    "spark_run_id": str(query.runId),
                    "checkpoint": str(checkpoint),
                    "started_at_utc": datetime.now(
                        timezone.utc
                    ).isoformat(),
                },
            )

        print(f"Query ID: {query.id}")
        print(f"Spark run ID: {query.runId}")
        print(f"Checkpoint: {checkpoint}")

        execution_status = "completed"

        try:

            if args.mode == "available-now":

                if not query.awaitTermination(
                    args.timeout_seconds
                ):
                    raise TimeoutError(
                        "Streaming query timed out."
                    )

            elif args.benchmark_ready is not None:

                wait_for_benchmark(
                    query,
                    args,
                    batch_reports,
                )

            else:

                query.awaitTermination()

        except KeyboardInterrupt:

            execution_status = "stopped_by_user"

            print("Stopping streaming query.")

        finally:

            if query.isActive:

                query.stop()

        progress = query.recentProgress

        if len(progress) >= PROGRESS_HISTORY_LIMIT:

            raise RuntimeError(
                "Progress history may be truncated."
            )

        report = {
            "experiment_run_id": args.run_id,
            "execution_status": execution_status,
            "query_id": str(query.id),
            "spark_run_id": str(query.runId),
            "checkpoint": str(checkpoint),
            "input_topic": args.topic,
            "output_topic": args.output_topic,
            "mode": args.mode,
            "window_seconds": args.window_seconds,
            "watermark_seconds": args.watermark_seconds,
            "top_n": args.top_n,
            "z_threshold": args.z_threshold,
            "min_samples": args.min_samples,
            "sample_limit": args.sample_limit,

            "input_records": sum(
                batch.get("numInputRows", 0)

                for batch in progress
            ),

            "output_records": sum(
                batch["finalized_windows"]

                for batch in batch_reports
            ),

            "finalized_transactions": sum(
                batch["finalized_transactions"]

                for batch in batch_reports
            ),

            "progress_events": len(progress),

            "rows_dropped_by_watermark": sum(
                operator.get(
                    "numRowsDroppedByWatermark", 0
                )

                for batch in progress

                for operator in batch.get(
                    "stateOperators", []
                )
            ),

            "started_at_utc": started_at.isoformat(),

            "finished_at_utc": (
                datetime.now(timezone.utc)
                .isoformat()
            ),

            "duration_seconds": round(
                time.perf_counter() - started,
                6,
            ),

            "batch_reports": batch_reports,

            "trigger_metrics": build_trigger_metrics(progress),
        }

        output = Path(args.report)

        output.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        output.write_text(
            json.dumps(
                report,
                indent=4,
            ),
            encoding="utf-8",
        )

        print("\n" + "=" * 60)
        print("ADVANCED STREAMING EXECUTION REPORT")
        print("=" * 60)

        print(json.dumps(report, indent=4))

    finally:

        spark.stop()


if __name__ == "__main__":
    main()