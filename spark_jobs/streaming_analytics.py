import argparse
import json
import re

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from kafka_source import read_transaction_stream
from window_aggregations import build_window_aggregates


CHECKPOINT_ROOT = Path("/opt/spark/checkpoints")


def prepare_checkpoint(args, spark):

    checkpoint = (
        CHECKPOINT_ROOT
        / args.run_id
        / f"window_summary_{args.window_seconds}s"
    )

    checkpoint.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    manifest_path = checkpoint.with_suffix(".json")

    configuration = {
        "schema_version": "window_summary_v1",
        "run_id": args.run_id,
        "input_topic": args.topic,
        "output_topic": args.output_topic,
        "bootstrap_servers": args.bootstrap_servers,
        "start_offset": args.start_offset,
        "window_seconds": args.window_seconds,
        "watermark_seconds": args.watermark_seconds,
        "max_offsets_per_trigger": args.max_offsets_per_trigger,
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
            manifest_path.read_text(encoding="utf-8")
        )

        if previous != configuration:
            raise RuntimeError(
                "Checkpoint configuration mismatch. "
                "Use a new run ID for a different configuration."
            )

    else:

        if checkpoint.exists():
            raise RuntimeError(
                "Checkpoint exists without a configuration manifest."
            )

        manifest_path.write_text(
            json.dumps(configuration, indent=4),
            encoding="utf-8",
        )

    return checkpoint


def build_kafka_output(aggregated, run_id):

    payload = (
        aggregated
        .withColumn("run_id", F.lit(run_id))
        .withColumn(
            "analysis_type",
            F.lit("window_summary"),
        )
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
        .withColumn(
            "total_value",
            F.col("total_value").cast("string"),
        )
        .withColumn(
            "avg_value",
            F.col("avg_value").cast("string"),
        )
        .withColumn(
            "avg_gas_price",
            F.col("avg_gas_price").cast("string"),
        )
        .withColumn(
            "result_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("run_id"),
                    F.col("analysis_type"),
                    F.col("window_seconds").cast("string"),
                    F.col("window_start"),
                ),
                256,
            ),
        )
    )

    return payload.select(
        F.col("result_id").alias("key"),
        F.to_json(
            F.struct(
                *[F.col(name) for name in payload.columns]
            )
        ).alias("value"),
    )


def main():

    parser = argparse.ArgumentParser(
        description="Ethereum window analytics streaming job."
    )

    parser.add_argument(
        "--bootstrap-servers",
        default="broker:19092",
    )

    parser.add_argument("--topic", default="raw-tx-stream")
    parser.add_argument("--output-topic", default="analysis-results")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--start-offset", type=int, required=True)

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
        "--mode",
        choices=["available-now", "continuous"],
        default="available-now",
    )

    parser.add_argument("--report", required=True)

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

    if args.topic == args.output_topic:
        parser.error("Input and output topics must differ.")

    spark = (
        SparkSession.builder
        .appName("EthereumStreamingAnalytics")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        checkpoint = prepare_checkpoint(args, spark)

        starting_offsets = json.dumps({
            args.topic: {"0": args.start_offset}
        })

        stream = read_transaction_stream(
            spark=spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            starting_offsets=starting_offsets,
            max_offsets_per_trigger=args.max_offsets_per_trigger,
        )

        aggregated = build_window_aggregates(
            stream,
            window_seconds=args.window_seconds,
            watermark_seconds=args.watermark_seconds,
        )

        kafka_output = build_kafka_output(
            aggregated,
            args.run_id,
        )

        writer = (
            kafka_output.writeStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                args.bootstrap_servers,
            )
            .option("topic", args.output_topic)
            .option("checkpointLocation", str(checkpoint))
            .outputMode("append")
        )

        if args.mode == "available-now":
            writer = writer.trigger(availableNow=True)

        else:
            writer = writer.trigger(
                processingTime="5 seconds"
            )

        query = writer.start()

        print(f"Query ID: {query.id}")
        print(f"Spark run ID: {query.runId}")
        print(f"Checkpoint: {checkpoint}")

        try:

            if args.mode == "available-now":

                if not query.awaitTermination(300):
                    raise TimeoutError(
                        "Streaming query exceeded 300 seconds."
                    )

            else:
                query.awaitTermination()

        except KeyboardInterrupt:
            print("Stopping streaming query.")

        finally:

            if query.isActive:
                query.stop()

        progress = query.recentProgress

        report = {
            "experiment_run_id": args.run_id,
            "query_id": str(query.id),
            "spark_run_id": str(query.runId),
            "checkpoint": str(checkpoint),
            "input_topic": args.topic,
            "output_topic": args.output_topic,
            "window_seconds": args.window_seconds,
            "watermark_seconds": args.watermark_seconds,
            "input_records": sum(
                batch.get("numInputRows", 0)
                for batch in progress
            ),
            "progress_events": len(progress),
            "rows_dropped_by_watermark": sum(
                operator.get("numRowsDroppedByWatermark", 0)
                for batch in progress
                for operator in batch.get("stateOperators", [])
            ),
        }

        output = Path(args.report)
        output.parent.mkdir(parents=True, exist_ok=True)

        output.write_text(
            json.dumps(report, indent=4),
            encoding="utf-8",
        )

        print("\n" + "=" * 60)
        print("STREAMING EXECUTION REPORT")
        print("=" * 60)
        print(json.dumps(report, indent=4))

    finally:
        spark.stop()


if __name__ == "__main__":
    main()