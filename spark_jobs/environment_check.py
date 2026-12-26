from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import sys


def main():
    spark = (
        SparkSession.builder
        .appName("EthereumSparkEnvironmentCheck")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\n" + "=" * 60)
        print("SPARK ENVIRONMENT CHECK")
        print("=" * 60)

        print(f"Spark version: {spark.version}")
        print(f"Python version: {sys.version.split()[0]}")
        print(f"Spark master: {spark.sparkContext.master}")
        print(f"Default parallelism: {spark.sparkContext.defaultParallelism}")
        print(
            "Session timezone: "
            f"{spark.conf.get('spark.sql.session.timeZone')}"
        )

        numbers = spark.range(1, 101)

        result = numbers.agg(
            F.count("*").alias("row_count"),
            F.sum("id").alias("id_sum"),
        ).first()

        print("\nComputation results:")
        print(f"Row count: {result['row_count']}")
        print(f"Sum: {result['id_sum']}")

        if result["row_count"] != 100:
            raise RuntimeError("Unexpected row count.")

        if result["id_sum"] != 5050:
            raise RuntimeError("Unexpected sum.")

        print("\nSPARK LOCAL SMOKE TEST PASSED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()