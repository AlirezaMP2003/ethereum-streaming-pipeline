import json
from producer.schema import build_transaction_message


def serialize_transaction(record, ingestion_time=None):
    """
    Convert an Ethereum transaction record into
    a compact UTF-8 encoded JSON message.
    """

    message = build_transaction_message(
        record,
        ingestion_time=ingestion_time,
    )

    serialized = json.dumps(
        message,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )

    return serialized.encode("utf-8")
