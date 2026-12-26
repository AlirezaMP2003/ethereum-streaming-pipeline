from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
)


REQUIRED_FIELDS = (
    "hash",
    "block_number",
    "block_timestamp",
    "from_address",
    "to_address",
    "value",
    "gas",
    "gas_price",
    "ingestion_time",
)


TRANSACTION_SCHEMA = StructType([
    StructField("hash", StringType(), True),
    StructField("block_number", LongType(), True),
    StructField("block_timestamp", StringType(), True),
    StructField("from_address", StringType(), True),
    StructField("to_address", StringType(), True),
    StructField("value", StringType(), True),
    StructField("gas", LongType(), True),
    StructField("gas_price", LongType(), True),
    StructField("ingestion_time", StringType(), True),
    StructField("_corrupt_record", StringType(), True),
])


HASH_PATTERN = r"^0x[0-9a-fA-F]{64}\z"
ADDRESS_PATTERN = r"^0x[0-9a-fA-F]{40}\z"
WEI_PATTERN = r"^[0-9]+\z"


def parse_kafka_transactions(kafka_df):

    """
    Parse and validate Ethereum transactions received
    from Kafka while preserving message metadata.

    Invalid records are retained and labeled rather
    than silently discarded.
    """

    parsed = (
        kafka_df.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_json"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn(
            "_message",
            F.from_json(
                F.col("raw_json"),
                TRANSACTION_SCHEMA,
                {
                    "mode": "PERMISSIVE",
                    "columnNameOfCorruptRecord": "_corrupt_record",
                },
            ),
        )
        .withColumn(
            "_json_keys",
            F.expr("json_object_keys(raw_json)"),
        )
        .select("*", "_message.*")
        .drop("_message")
    )

    parsed = (
        parsed
        .withColumn(
            "event_time",
            F.try_to_timestamp(F.col("block_timestamp")),
        )
        .withColumn(
            "ingestion_timestamp",
            F.try_to_timestamp(F.col("ingestion_time")),
        )
        .withColumn(
            "value_wei",
            F.expr("try_cast(value AS DECIMAL(28, 0))"),
        )
    )

    required_keys = F.array(
        *[F.lit(field) for field in REQUIRED_FIELDS]
    )

    missing_keys = F.array_except(
        required_keys,
        F.col("_json_keys"),
    )

    invalid_reason = (
        F.when(
            F.col("_json_keys").isNull()
            | F.col("_corrupt_record").isNotNull(),
            "malformed_json",
        )
        .when(
            F.size(missing_keys) > 0,
            "missing_required_field",
        )
        .when(
            F.col("hash").isNull()
            | ~F.col("hash").rlike(HASH_PATTERN),
            "invalid_hash",
        )
        .when(
            F.col("block_number").isNull()
            | (F.col("block_number") < 0),
            "invalid_block_number",
        )
        .when(
            F.col("event_time").isNull(),
            "invalid_event_time",
        )
        .when(
            F.col("from_address").isNull()
            | ~F.col("from_address").rlike(ADDRESS_PATTERN),
            "invalid_sender",
        )
        .when(
            F.col("to_address").isNotNull()
            & ~F.col("to_address").rlike(ADDRESS_PATTERN),
            "invalid_recipient",
        )
        .when(
            F.col("value").isNull()
            | ~F.col("value").rlike(WEI_PATTERN)
            | F.col("value_wei").isNull(),
            "invalid_wei_value",
        )
        .when(
            F.col("gas").isNull()
            | (F.col("gas") < 0),
            "invalid_gas",
        )
        .when(
            F.col("gas_price").isNull()
            | (F.col("gas_price") < 0),
            "invalid_gas_price",
        )
        .when(
            F.col("ingestion_timestamp").isNull(),
            "invalid_ingestion_time",
        )
        .otherwise(F.lit(None).cast("string"))
    )

    return (
        parsed
        .withColumn("invalid_reason", invalid_reason)
        .withColumn(
            "is_valid",
            F.col("invalid_reason").isNull(),
        )
        .drop("_corrupt_record", "_json_keys")
    )