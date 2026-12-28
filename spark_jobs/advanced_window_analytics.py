from pyspark.sql import functions as F

from address_activity import compute_address_activity
from anomaly_detection import compute_anomalies


WINDOW_KEYS = [
    "window_start",
    "window_end",
]

BASE_COLUMNS = [
    "window_start",
    "window_end",
    "window_seconds",
    "tx_count",
    "total_value",
    "avg_value",
    "avg_gas_price",
    "min_gas_price",
    "max_gas_price",
]

REQUIRED_COLUMNS = set(
    BASE_COLUMNS + ["transactions"]
)


def validate_finalized_windows(finalized_windows):
    """
    Validate the structure and transaction count
    of finalized event-time windows.
    """

    if finalized_windows.isStreaming:
        raise ValueError(
            "Finalized windows must be a bounded DataFrame."
        )

    missing_columns = (
        REQUIRED_COLUMNS
        - set(finalized_windows.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Missing columns: {sorted(missing_columns)}"
        )

    invalid_windows = (
        finalized_windows
        .filter(
            F.col("window_start").isNull()
            | F.col("window_end").isNull()
            | F.col("transactions").isNull()
            | F.col("tx_count").isNull()
            | (F.col("tx_count") <= 0)
            | (
                F.size("transactions")
                != F.col("tx_count")
            )
        )
        .limit(1)
        .count()
    )

    if invalid_windows:
        raise ValueError(
            "Invalid finalized window or transaction count mismatch."
        )


def enrich_finalized_windows(
    finalized_windows,
    top_n=5,
    z_threshold=3.0,
    min_samples=10,
    sample_limit=5,
):
    """
    Enrich finalized windows with address activity
    and statistical anomaly detection.
    """

    validate_finalized_windows(
        finalized_windows
    )

    # Extract the original transaction observations
    # belonging to finalized windows.

    transactions = (
        finalized_windows
        .select(
            *WINDOW_KEYS,
            F.explode(
                "transactions"
            ).alias("transaction"),
        )
        .select(
            *WINDOW_KEYS,

            F.col("transaction.hash")
            .alias("hash"),

            F.col("transaction.from_address")
            .alias("from_address"),

            F.col("transaction.to_address")
            .alias("to_address"),

            F.col("transaction.value_wei")
            .alias("value_wei"),

            F.col("transaction.gas_price")
            .alias("gas_price"),
        )
    )

    # Compute sender and recipient rankings.

    address_activity = compute_address_activity(
        transactions,
        top_n=top_n,
    )

    # Compute statistical anomalies.

    anomalies = compute_anomalies(
        transactions,
        z_threshold=z_threshold,
        min_samples=min_samples,
        sample_limit=sample_limit,
    )

    # Preserve the original window aggregations.

    base_aggregates = finalized_windows.select(
        *BASE_COLUMNS
    )

    # Combine all five analyses.

    enriched = (
        base_aggregates
        .join(
            address_activity,
            on=WINDOW_KEYS,
            how="left",
        )
        .join(
            anomalies,
            on=WINDOW_KEYS,
            how="left",
        )
    )

    return enriched


def build_advanced_kafka_output(
    enriched,
    run_id,
    top_n=5,
    z_threshold=3.0,
    min_samples=10,
    sample_limit=5,
    watermark_seconds=120,
):
    """
    Serialize unified analytics into Kafka
    key/value records.
    """

    if enriched.isStreaming:
        raise ValueError(
            "Kafka output requires finalized bounded windows."
        )

    if not isinstance(run_id, str) or not run_id:
        raise ValueError(
            "run_id must be a non-empty string."
        )

    if (
        enriched.sparkSession.conf.get(
            "spark.sql.session.timeZone"
        ) != "UTC"
    ):
        raise ValueError(
            "Spark session time zone must be UTC."
        )

    payload = enriched.select(

        F.lit(2).alias("schema_version"),

        F.date_format(
            "window_start",
            "yyyy-MM-dd'T'HH:mm:ss'Z'",
        ).alias("window_start"),

        F.date_format(
            "window_end",
            "yyyy-MM-dd'T'HH:mm:ss'Z'",
        ).alias("window_end"),

        F.col("window_seconds"),

        F.col("tx_count"),

        F.col("total_value")
        .cast("string")
        .alias("total_value"),

        F.col("avg_value")
        .cast("string")
        .alias("avg_value"),

        F.col("avg_gas_price")
        .cast("string")
        .alias("avg_gas_price"),

        F.col("min_gas_price"),

        F.col("max_gas_price"),

        F.col("top_senders"),

        F.col("top_recipients"),

        F.col("anomalies"),

        F.struct(
            F.lit(top_n).alias("top_n"),

            F.lit(float(z_threshold))
            .alias("z_threshold"),

            F.lit(min_samples)
            .alias("min_samples"),

            F.lit(sample_limit)
            .alias("sample_limit"),

            F.lit(watermark_seconds)
            .alias("watermark_seconds"),
        ).alias("analysis_config"),

        F.lit(run_id).alias("run_id"),

        F.lit("advanced_window_summary")
        .alias("analysis_type"),
    )

    # Stable identity of each logical result.

    payload = payload.withColumn(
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

    return payload.select(

        F.col("result_id").alias("key"),

        F.to_json(
            F.struct(*payload.columns),
            options={
                "ignoreNullFields": "false"
            },
        ).alias("value"),
    )