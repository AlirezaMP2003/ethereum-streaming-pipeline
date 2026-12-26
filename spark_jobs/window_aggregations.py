from pyspark.sql import functions as F

SUPPORTED_WINDOW_SIZES = (10, 30, 60)

def build_window_aggregates(
    transactions,
    window_seconds=10,
    watermark_seconds=120,
):

    """
    Build event-time tumbling window aggregates.

    Invalid transactions are excluded before watermarking.
    """

    if window_seconds not in SUPPORTED_WINDOW_SIZES:
        raise ValueError(
            "Window size must be 10, 30, or 60 seconds."
        )

    if watermark_seconds <= 0:
        raise ValueError(
            "Watermark delay must be positive."
        )

    valid = transactions.filter(F.col("is_valid"))

    if valid.isStreaming:

        valid = valid.withWatermark(
            "event_time",
            f"{watermark_seconds} seconds",
        )

    aggregated = (
        valid
        .groupBy(
            F.window(
                F.col("event_time"),
                f"{window_seconds} seconds",
            )
        )
        .agg(
            F.count("*").alias("tx_count"),
            F.sum("value_wei").alias("total_value"),
            F.avg("value_wei").alias("avg_value"),
            F.avg(
                F.col("gas_price").cast("decimal(20, 0)")
            ).alias("avg_gas_price"),
            F.min("gas_price").alias("min_gas_price"),
            F.max("gas_price").alias("max_gas_price"),
        )
    )

    return aggregated.select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.lit(window_seconds).alias("window_seconds"),
        "tx_count",
        "total_value",
        "avg_value",
        "avg_gas_price",
        "min_gas_price",
        "max_gas_price",
    )