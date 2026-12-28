from pyspark.sql import functions as F
from pyspark.sql.window import Window


WINDOW_KEYS = [
    "window_start",
    "window_end",
]

REQUIRED_COLUMNS = {
    "window_start",
    "window_end",
    "from_address",
    "to_address",
}

ACTIVITY_ARRAY_TYPE = (
    "array<struct<"
    "rank:int,"
    "address:string,"
    "tx_count:bigint"
    ">>"
)

def count_address_activity(transactions):
    """
    Count sender and recipient transactions
    within each finalized window.
    """

    if transactions.isStreaming:
        raise ValueError(
            "Address counting requires a bounded DataFrame."
        )

    missing_columns = (
        REQUIRED_COLUMNS - set(transactions.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Missing columns: {sorted(missing_columns)}"
        )

    participants = (
        transactions
        .select(
            *WINDOW_KEYS,
            F.explode(
                F.array(
                    F.struct(
                        F.lit("sender").alias("role"),
                        F.lower(
                            F.col("from_address")
                        ).alias("address"),
                    ),
                    F.struct(
                        F.lit("recipient").alias("role"),
                        F.lower(
                            F.col("to_address")
                        ).alias("address"),
                    ),
                )
            ).alias("participant"),
        )
        .select(
            *WINDOW_KEYS,
            F.col("participant.role").alias("role"),
            F.col("participant.address").alias("address"),
        )
        .filter(
            F.col("address").isNotNull()
            & (F.length(F.col("address")) > 0)
        )
    )

    return (
        participants
        .groupBy(
            *WINDOW_KEYS,
            "role",
            "address",
        )
        .agg(
            F.count(F.lit(1)).alias("tx_count")
        )
    )


def compute_address_activity(transactions, top_n=5):
    """
    Calculate the most active sender and recipient
    addresses for each finalized event-time window.

    This function operates on a bounded DataFrame,
    not directly on an unbounded streaming DataFrame.
    """

    if type(top_n) is not int or top_n <= 0:
        raise ValueError(
            "top_n must be a positive integer."
        )

    if transactions.isStreaming:
        raise ValueError(
            "Address activity requires a bounded DataFrame."
        )

    missing_columns = (
        REQUIRED_COLUMNS - set(transactions.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Missing columns: {sorted(missing_columns)}"
        )

    # Preserve all windows, including windows
    # without valid recipient addresses.

    windows = transactions.select(
        *WINDOW_KEYS
    ).distinct()

    # Each transaction contributes one sender
    # and optionally one recipient.

    address_counts = count_address_activity(transactions)

    # Rank addresses within each window and role.

    ranking_window = (
        Window
        .partitionBy(
            *WINDOW_KEYS,
            "role",
        )
        .orderBy(
            F.col("tx_count").desc(),
            F.col("address").asc(),
        )
    )

    ranked_addresses = (
        address_counts
        .withColumn(
            "rank",
            F.row_number().over(ranking_window),
        )
        .filter(
            F.col("rank") <= top_n
        )
    )

    # Build deterministically ordered address lists.

    grouped_addresses = (
        ranked_addresses
        .groupBy(
            *WINDOW_KEYS,
            "role",
        )
        .agg(
            F.sort_array(
                F.collect_list(
                    F.struct(
                        "rank",
                        "address",
                        "tx_count",
                    )
                )
            ).alias("top_addresses")
        )
    )

    activity = (
        grouped_addresses
        .groupBy(*WINDOW_KEYS)
        .agg(
            F.first(
                F.when(
                    F.col("role") == "sender",
                    F.col("top_addresses"),
                ),
                ignorenulls=True,
            ).alias("top_senders"),

            F.first(
                F.when(
                    F.col("role") == "recipient",
                    F.col("top_addresses"),
                ),
                ignorenulls=True,
            ).alias("top_recipients"),
        )
    )

    empty_array = F.array().cast(
        ACTIVITY_ARRAY_TYPE
    )

    result = (
        windows
        .join(
            activity,
            on=WINDOW_KEYS,
            how="left",
        )
        .select(
            *WINDOW_KEYS,

            F.coalesce(
                F.col("top_senders"),
                empty_array,
            ).alias("top_senders"),

            F.coalesce(
                F.col("top_recipients"),
                empty_array,
            ).alias("top_recipients"),
        )
    )

    return result