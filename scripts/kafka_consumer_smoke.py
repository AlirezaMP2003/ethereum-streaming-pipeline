import json
import time

from confluent_kafka import Consumer, KafkaError, KafkaException


BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "raw-tx-stream"


def main():

    consumer_config = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": "ethereum-python-smoke-test",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
        "client.id": "ethereum-python-smoke-consumer",
    }

    consumer = Consumer(consumer_config)

    try:

        consumer.subscribe([TOPIC])

        print(f"Connecting to Kafka: {BOOTSTRAP_SERVERS}")
        print(f"Subscribing to topic: {TOPIC}")

        # Wait until the consumer receives its partition assignment.
        assignment_deadline = time.monotonic() + 30

        while not consumer.assignment():

            if time.monotonic() > assignment_deadline:
                raise TimeoutError(
                    "Consumer partition assignment timed out."
                )

            msg = consumer.poll(0.5)

            if msg is not None and msg.error():
                raise KafkaException(msg.error())

        print("\nCONSUMER READY")
        print("Waiting for a new message...\n")

        deadline = time.monotonic() + 60

        while time.monotonic() < deadline:

            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():

                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue

                raise KafkaException(msg.error())

            raw_value = msg.value().decode("utf-8")

            payload = json.loads(raw_value)

            print("MESSAGE RECEIVED SUCCESSFULLY")

            print(f"Topic:     {msg.topic()}")
            print(f"Partition: {msg.partition()}")
            print(f"Offset:    {msg.offset()}")

            print("\nMessage content:")

            print(
                json.dumps(
                    payload,
                    indent=4,
                    ensure_ascii=False,
                )
            )

            if payload.get("event") == "python_smoke_test":
                print("\nPYTHON KAFKA TEST PASSED")
                return

        raise TimeoutError(
            "No Python smoke-test message received within 60 seconds."
        )

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
