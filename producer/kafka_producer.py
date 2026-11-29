from confluent_kafka import Producer


class KafkaTransactionProducer:

    def __init__(
        self,
        bootstrap_servers="localhost:9092",
        topic="raw-tx-stream",
    ):

        self.topic = topic
        self.delivery_errors = []

        self.producer = Producer({
            "bootstrap.servers": bootstrap_servers,
            "client.id": "ethereum-transaction-producer",
            "acks": "all",
            "enable.idempotence": True,
        })

    def _delivery_report(self, err, msg):

        if err is not None:

            self.delivery_errors.append(str(err))

            print(f"DELIVERY FAILED: {err}")

            return

        print("\nTRANSACTION DELIVERED")

        print(f"Topic:     {msg.topic()}")
        print(f"Partition: {msg.partition()}")
        print(f"Offset:    {msg.offset()}")

    def send(self, key, value):

        self.producer.produce(
            topic=self.topic,
            key=key.encode("utf-8"),
            value=value,
            callback=self._delivery_report,
        )

        self.producer.poll(0)

    def flush(self, timeout=30):

        remaining = self.producer.flush(timeout)

        if remaining > 0:

            raise TimeoutError(
                f"{remaining} message(s) remain undelivered."
            )

        if self.delivery_errors:

            raise RuntimeError(
                "Kafka delivery failed: "
                + "; ".join(self.delivery_errors)
            )
