import json
from datetime import datetime, timezone

from confluent_kafka import Producer


BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "raw-tx-stream"


def delivery_report(err, msg):

    if err is not None:
        print(f"DELIVERY FAILED: {err}")
        return

    print("\nMESSAGE DELIVERED SUCCESSFULLY")

    print(f"Topic:     {msg.topic()}")
    print(f"Partition: {msg.partition()}")
    print(f"Offset:    {msg.offset()}")


def main():

    producer_config = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "client.id": "ethereum-python-smoke-producer",
    }

    producer = Producer(producer_config)

    payload = {
        "event": "python_smoke_test",
        "source": "python",
        "message": "Hello from Python to Kafka",
        "created_at": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    message_value = json.dumps(
        payload,
        ensure_ascii=False,
    ).encode("utf-8")

    print(f"Connecting to Kafka: {BOOTSTRAP_SERVERS}")
    print(f"Sending to topic: {TOPIC}")

    producer.produce(
        topic=TOPIC,
        key="python-smoke-test",
        value=message_value,
        callback=delivery_report,
    )

    remaining = producer.flush(timeout=10)

    if remaining > 0:
        raise TimeoutError(
            f"{remaining} message(s) were not delivered."
        )

    print("\nProducer finished.")


if __name__ == "__main__":
    main()
