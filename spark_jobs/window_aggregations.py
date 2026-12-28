from pyspark.sql import functions as F


SUPPORTED_WINDOW_SIZES = (10, 30, 60)


def build_window_aggregates(
    transactions,
    window_seconds=10,
    watermark_seconds=120,
    include_transactions=False,
):
    """
    Build event-time tumbling window aggregates.

    Invalid transactions are excluded before watermarking.

    Optionally retain transaction observations
    for advanced analytics after window finalization.
    """

    if window_seconds not in SUPPORTED_WINDOW_SIZES:
        raise ValueError(
            "Window size must be 10, 30, or 60 seconds."
        )

    if watermark_seconds <= 0:
        raise ValueError(
            "Watermark delay must be positive."
        )

    if type(include_transactions) is not bool:
        raise ValueError(
            "include_transactions must be boolean."
        )

    valid = transactions.filter(
        F.col("is_valid")
    )

    if valid.isStreaming:

        valid = valid.withWatermark(
            "event_time",
            f"{watermark_seconds} seconds",
        )

    aggregations = [
        F.count("*").alias("tx_count"),

        F.sum("value_wei")
        .alias("total_value"),

        F.avg("value_wei")
        .alias("avg_value"),

        F.avg(
            F.col("gas_price").cast("decimal(20, 0)")
        ).alias("avg_gas_price"),

        F.min("gas_price")
        .alias("min_gas_price"),

        F.max("gas_price")
        .alias("max_gas_price"),
    ]

    if include_transactions:

        aggregations.append(
            F.collect_list(
                F.struct(
                    F.col("hash"),
                    F.col("from_address"),
                    F.col("to_address"),
                    F.col("value_wei"),
                    F.col("gas_price"),
                )
            ).alias("transactions")
        )

    aggregated = (
        valid
        .groupBy(
            F.window(
                F.col("event_time"),
                f"{window_seconds} seconds",
            )
        )
        .agg(*aggregations)
    )

    selected_columns = [
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        F.lit(window_seconds).alias("window_seconds"),
        "tx_count",
        "total_value",
        "avg_value",
        "avg_gas_price",
        "min_gas_price",
        "max_gas_price",
    ]

    if include_transactions:

        selected_columns.append(
            "transactions"
        )

    return aggregated.select(
        *selected_columns
    )