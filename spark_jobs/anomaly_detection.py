import math

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from address_activity import count_address_activity


WINDOW_KEYS = [
    "window_start",
    "window_end",
]

REQUIRED_COLUMNS = {
    "window_start",
    "window_end",
    "hash",
    "from_address",
    "to_address",
    "value_wei",
    "gas_price",
}

METRICS = (
    "transaction_value",
    "gas_price",
    "sender_activity",
    "recipient_activity",
)

SAMPLE_ARRAY_TYPE = (
    "array<struct<"
    "rank:int,"
    "subject_id:string,"
    "observed_value:string,"
    "z_score:double,"
    "direction:string"
    ">>"
)


def validate_parameters(
    z_threshold,
    min_samples,
    sample_limit,
):

    if (
        isinstance(z_threshold, bool)
        or not isinstance(z_threshold, (int, float))
        or not math.isfinite(z_threshold)
        or z_threshold <= 0
    ):
        raise ValueError(
            "z_threshold must be a positive finite number."
        )

    if type(min_samples) is not int or min_samples < 2:
        raise ValueError(
            "min_samples must be an integer >= 2."
        )

    if type(sample_limit) is not int or sample_limit <= 0:
        raise ValueError(
            "sample_limit must be a positive integer."
        )


def compute_anomalies(
    transactions,
    z_threshold=3.0,
    min_samples=10,
    sample_limit=5,
):
    """
    Detect statistical anomalies within finalized
    event-time windows using population Z-scores.
    """

    validate_parameters(
        z_threshold,
        min_samples,
        sample_limit,
    )

    if transactions.isStreaming:
        raise ValueError(
            "Anomaly detection requires a bounded DataFrame."
        )

    missing_columns = (
        REQUIRED_COLUMNS - set(transactions.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Missing columns: {sorted(missing_columns)}"
        )

    windows = transactions.select(
        *WINDOW_KEYS
    ).distinct()

    # Transaction-level observations.

    transaction_candidates = (
        transactions
        .select(
            *WINDOW_KEYS,
            F.col("hash").alias("subject_id"),

            F.explode(
                F.array(
                    F.struct(
                        F.lit("transaction_value")
                        .alias("metric"),

                        F.col("value_wei")
                        .cast("string")
                        .alias("observed_value"),

                        F.col("value_wei")
                        .cast("double")
                        .alias("numeric_value"),
                    ),

                    F.struct(
                        F.lit("gas_price")
                        .alias("metric"),

                        F.col("gas_price")
                        .cast("string")
                        .alias("observed_value"),

                        F.col("gas_price")
                        .cast("double")
                        .alias("numeric_value"),
                    ),
                )
            ).alias("observation"),
        )
        .select(
            *WINDOW_KEYS,
            "subject_id",

            F.col("observation.metric")
            .alias("metric"),

            F.col("observation.observed_value")
            .alias("observed_value"),

            F.col("observation.numeric_value")
            .alias("numeric_value"),
        )
    )

    # Address-level observations.

    address_counts = count_address_activity(
        transactions
    )

    address_candidates = (
        address_counts
        .select(
            *WINDOW_KEYS,

            F.col("address").alias("subject_id"),

            F.when(
                F.col("role") == "sender",
                F.lit("sender_activity"),
            )
            .otherwise(
                F.lit("recipient_activity")
            )
            .alias("metric"),

            F.col("tx_count")
            .cast("string")
            .alias("observed_value"),

            F.col("tx_count")
            .cast("double")
            .alias("numeric_value"),
        )
    )

    candidates = (
        transaction_candidates
        .unionByName(address_candidates)
        .filter(
            F.col("numeric_value").isNotNull()
        )
    )

    # Statistical population for each metric
    # within each event-time window.

    population = Window.partitionBy(
        *WINDOW_KEYS,
        "metric",
    )

    statistics = (
        candidates
        .withColumn(
            "population_size",
            F.count("numeric_value").over(population),
        )
        .withColumn(
            "mean",
            F.avg("numeric_value").over(population),
        )
        .withColumn(
            "stddev",
            F.stddev_pop("numeric_value").over(population),
        )
    )

    # Avoid division by zero and unstable
    # estimates for insufficient observations.

    scored = statistics.withColumn(
        "z_score",

        F.when(
            (
                F.col("population_size") >= min_samples
            )
            & (F.col("stddev") > 0),

            (
                F.col("numeric_value") - F.col("mean")
            ) / F.col("stddev"),
        ),
    )

    # Gas-price anomalies can be high or low.
    # Other metric anomalies are upper-tail only.

    flagged = scored.filter(
        (
            (F.col("metric") == "gas_price")
            & (
                F.abs(F.col("z_score")) >= z_threshold
            )
        )
        |
        (
            (F.col("metric") != "gas_price")
            & (
                F.col("z_score") >= z_threshold
            )
        )
    )

    ranking = (
        Window
        .partitionBy(
            *WINDOW_KEYS,
            "metric",
        )
        .orderBy(
            F.abs(F.col("z_score")).desc(),
            F.col("subject_id").asc(),
            F.col("observed_value").asc(),
        )
    )

    # Count all anomalies before limiting samples.

    ranked = (
        flagged
        .withColumn(
            "anomaly_count",
            F.count(F.lit(1)).over(population),
        )
        .withColumn(
            "rank",
            F.row_number().over(ranking),
        )
        .filter(
            F.col("rank") <= sample_limit
        )
        .withColumn(
            "direction",

            F.when(
                F.col("z_score") < 0,
                F.lit("low"),
            )
            .otherwise(F.lit("high")),
        )
    )

    grouped = (
        ranked
        .groupBy(
            *WINDOW_KEYS,
            "metric",
        )
        .agg(
            F.max("anomaly_count")
            .alias("anomaly_count"),

            F.sort_array(
                F.collect_list(
                    F.struct(
                        F.col("rank"),
                        F.col("subject_id"),
                        F.col("observed_value"),

                        F.round(
                            F.col("z_score"), 6
                        ).alias("z_score"),

                        F.col("direction"),
                    )
                )
            ).alias("samples"),
        )
    )

    # Produce one anomaly summary per window.

    summary = (
        grouped
        .groupBy(*WINDOW_KEYS)
        .agg(
            *[
                F.first(
                    F.when(
                        F.col("metric") == metric,

                        F.struct(
                            F.col("anomaly_count")
                            .alias("count"),

                            F.col("samples")
                            .alias("samples"),
                        ),
                    ),
                    ignorenulls=True,
                ).alias(metric)

                for metric in METRICS
            ]
        )
    )

    empty_result = F.struct(
        F.lit(0).cast("long").alias("count"),

        F.array()
        .cast(SAMPLE_ARRAY_TYPE)
        .alias("samples"),
    )

    result = (
        windows
        .join(
            summary,
            on=WINDOW_KEYS,
            how="left",
        )
        .select(
            *WINDOW_KEYS,

            F.struct(
                *[
                    F.coalesce(
                        F.col(metric),
                        empty_result,
                    ).alias(metric)

                    for metric in METRICS
                ]
            ).alias("anomalies"),
        )
    )

    return result