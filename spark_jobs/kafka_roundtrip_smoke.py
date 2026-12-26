import argparse
import json
import tempfile

from pyspark.sql import SparkSession


BOOTSTRAP_SERVERS = "broker:19092"
INPUT_TOPIC = "phase2-replay-smoke"
OUTPUT_TOPIC = "phase2-spark-smoke-results"


def read_kafka_batch(spark, topic, starting_offsets="earliest"):

    return (
        spark.read
        .format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("endingOffsets", "latest")
        .option("failOnDataLoss", "true")
        .load()
        .select("key", "value")
    )


def main():

    parser = argparse.ArgumentParser(
        description="Validate the Spark-Kafka streaming connection."
    )

    parser.add_argument(
        "--expected-count",
        type=int,
        default=20,
    )

    parser.add_argument(
        "--output-start-offset",
        type=int,
        required=True,
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("EthereumKafkaRoundtripSmoke")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("\n" + "=" * 60)
        print("SPARK KAFKA CONNECTION TEST")
        print("=" * 60)

        print(f"Spark version: {spark.version}")
        print(f"Kafka broker: {BOOTSTRAP_SERVERS}")
        print(f"Input topic: {INPUT_TOPIC}")
        print(f"Output topic: {OUTPUT_TOPIC}")

        source = read_kafka_batch(
            spark,
            INPUT_TOPIC,
        ).cache()

        source_count = source.count()

        print(f"\nSource records: {source_count}")

        if source_count != args.expected_count:
            raise RuntimeError(
                f"Expected {args.expected_count} records, "
                f"found {source_count}."
            )

        stream = (
            spark.readStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                BOOTSTRAP_SERVERS,
            )
            .option("subscribe", INPUT_TOPIC)
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true")
            .load()
            .select("key", "value")
        )

        print(f"Streaming DataFrame: {stream.isStreaming}")

        with tempfile.TemporaryDirectory(
            prefix="kafka-smoke-checkpoint-"
        ) as checkpoint:

            query = (
                stream.writeStream
                .format("kafka")
                .option(
                    "kafka.bootstrap.servers",
                    BOOTSTRAP_SERVERS,
                )
                .option("topic", OUTPUT_TOPIC)
                .option("checkpointLocation", checkpoint)
                .outputMode("append")
                .trigger(availableNow=True)
                .start()
            )

            try:
                if not query.awaitTermination(120):
                    raise TimeoutError(
                        "Streaming query exceeded 120 seconds."
                    )

                processed_rows = sum(
                    item.get("numInputRows", 0)
                    for item in query.recentProgress
                )

            finally:
                if query.isActive:
                    query.stop()

        output_offsets = json.dumps({
            OUTPUT_TOPIC: {
                "0": args.output_start_offset
            }
        })

        output = read_kafka_batch(
            spark,
            OUTPUT_TOPIC,
            output_offsets,
        ).cache()

        output_count = output.count()

        missing_records = source.exceptAll(output).count()
        extra_records = output.exceptAll(source).count()

        result = {
            "spark_version": spark.version,
            "input_topic": INPUT_TOPIC,
            "output_topic": OUTPUT_TOPIC,
            "expected_count": args.expected_count,
            "source_records": source_count,
            "streaming_records_processed": processed_rows,
            "output_records": output_count,
            "missing_records": missing_records,
            "extra_records": extra_records,
            "data_integrity_valid": (
                missing_records == 0
                and extra_records == 0
            ),
        }

        print("\n" + json.dumps(result, indent=4))

        if (
            processed_rows != args.expected_count
            or output_count != args.expected_count
            or missing_records != 0
            or extra_records != 0
        ):
            raise RuntimeError(
                "Kafka roundtrip validation failed."
            )

        print("\nSPARK KAFKA ROUNDTRIP TEST PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()