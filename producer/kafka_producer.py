from confluent_kafka import Producer

class KafkaTransactionProducer:

    def __init__(
        self,
        bootstrap_servers="localhost:9092",
        topic="raw-tx-stream",
        verbose=True,
    ):

        self.topic = topic
        self.verbose = verbose

        self.delivery_errors = []

        self.messages_delivered = 0
        self.messages_failed = 0

        self.producer = Producer({
            "bootstrap.servers": bootstrap_servers,
            "client.id": "ethereum-transaction-producer",
            "acks": "all",
            "enable.idempotence": True,
        })

    def _delivery_report(self, err, msg, on_delivery=None):

        if err is not None:

            self.messages_failed += 1
            self.delivery_errors.append(str(err))

            if self.verbose:
                print(f"DELIVERY FAILED: {err}")

        else:

            self.messages_delivered += 1

            if self.verbose:

                print("\nTRANSACTION DELIVERED")
                print(f"Topic:     {msg.topic()}")
                print(f"Partition: {msg.partition()}")
                print(f"Offset:    {msg.offset()}")

        if on_delivery is not None:
            on_delivery(err, msg)

    def send(self, key, value, on_delivery=None):

        def callback(err, msg):

            self._delivery_report(
                err,
                msg,
                on_delivery,
            )

        while True:

            try:

                self.producer.produce(
                    topic=self.topic,
                    key=key.encode("utf-8"),
                    value=value,
                    callback=callback,
                )

                break

            except BufferError:

                # Backpressure: process queued messages
                # before attempting another enqueue.
                self.producer.poll(0.1)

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
                + "; ".join(self.delivery_errors[:5])
            )

        return remaining