from transaction_schema import parse_kafka_transactions

def read_transaction_stream(
    spark,
    bootstrap_servers="broker:19092",
    topic="raw-tx-stream",
    starting_offsets="latest",
    max_offsets_per_trigger=2000,
):

    """
    Create a validated Ethereum Kafka streaming DataFrame.
    """

    if not bootstrap_servers:
        raise ValueError("Kafka bootstrap servers are required.")

    if not topic:
        raise ValueError("Kafka input topic is required.")

    if max_offsets_per_trigger <= 0:
        raise ValueError(
            "max_offsets_per_trigger must be positive."
        )

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            bootstrap_servers,
        )
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "true")
        .option(
            "maxOffsetsPerTrigger",
            max_offsets_per_trigger,
        )
        .load()
    )

    return parse_kafka_transactions(kafka_stream)