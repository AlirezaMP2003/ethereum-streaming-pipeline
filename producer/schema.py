from datetime import datetime, timezone
from decimal import Decimal
import math


REQUIRED_FIELDS = {
    "hash",
    "block_number",
    "block_timestamp",
    "from_address",
    "to_address",
    "value",
    "gas",
    "gas_price",
    "ingestion_time",
}


def normalize_address(value):

    if value is None or value == "None" or value == "":
        return None

    if not isinstance(value, str):
        raise TypeError("Address must be a string or None.")

    return value


def normalize_integer(value, field_name):

    if isinstance(value, bool):
        raise TypeError(f"{field_name} cannot be boolean.")

    if not isinstance(value, int):
        raise TypeError(f"{field_name} must be an integer.")

    return value


def normalize_wei(value):

    if isinstance(value, bool):
        raise TypeError("Wei value cannot be boolean.")

    if isinstance(value, int):
        return str(value)

    if isinstance(value, float):

        if not math.isfinite(value):
            raise ValueError("Wei value must be finite.")

        if not value.is_integer():
            raise ValueError("Wei value must be integral.")

        # Converts the integer represented by the stored float.
        # It cannot recover precision already lost in the source.
        return str(int(value))

    if isinstance(value, Decimal):

        if not value.is_finite():
            raise ValueError("Wei value must be finite.")

        if value != value.to_integral_value():
            raise ValueError("Wei value must be integral.")

        return format(value, "f")

    raise TypeError("Unsupported Wei value type.")


def build_transaction_message(record, ingestion_time=None):

    missing_fields = REQUIRED_FIELDS - {
        "ingestion_time"
    }

    missing_fields -= record.keys()

    if missing_fields:
        raise ValueError(
            f"Missing source fields: {sorted(missing_fields)}"
        )

    if ingestion_time is None:
        ingestion_time = datetime.now(timezone.utc)

    if not isinstance(ingestion_time, datetime):
        raise TypeError("ingestion_time must be datetime.")

    if ingestion_time.tzinfo is None:
        raise ValueError(
            "ingestion_time must be timezone-aware."
        )

    timestamp = record["block_timestamp"]

    if not isinstance(timestamp, datetime):
        raise TypeError(
            "block_timestamp must be datetime."
        )

    if not isinstance(record["hash"], str):
        raise TypeError("hash must be a string.")

    if not isinstance(record["from_address"], str):
        raise TypeError("from_address must be a string.")

    message = {

        "hash": record["hash"],

        "block_number": normalize_integer(
            record["block_number"],
            "block_number",
        ),

        "block_timestamp": timestamp.isoformat(),

        "from_address": record["from_address"],

        "to_address": normalize_address(
            record["to_address"]
        ),

        "value": normalize_wei(
            record["value"]
        ),

        "gas": normalize_integer(
            record["gas"],
            "gas",
        ),

        "gas_price": normalize_integer(
            record["gas_price"],
            "gas_price",
        ),

        "ingestion_time": ingestion_time.astimezone(
            timezone.utc
        ).isoformat(),
    }

    return message
