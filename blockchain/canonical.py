import hashlib
import json
import re

from pathlib import Path


CANONICALIZATION_VERSION = "python-sorted-json-v1"


def canonical_json_bytes(payload):
    """
    Return a deterministic UTF-8 JSON representation.
    """

    if not isinstance(payload, dict):
        raise TypeError(
            "Analytical payload must be a dictionary."
        )

    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def calculate_sha256(payload):
    """
    Return the 32-byte SHA-256 digest.
    """

    return hashlib.sha256(
        canonical_json_bytes(payload)
    ).digest()


def reject_duplicate_keys(pairs):

    result = {}

    for key, value in pairs:

        if key in result:
            raise ValueError(
                f"Duplicate JSON key: {key}"
            )

        result[key] = value

    return result


def reject_non_finite(value):

    raise ValueError(
        f"Invalid JSON numeric constant: {value}"
    )


def parse_strict_json(text):

    return json.loads(
        text,
        object_pairs_hook=reject_duplicate_keys,
        parse_constant=reject_non_finite,
    )


def load_validated_results(
    results_path,
    manifest_path,
):

    results_path = Path(results_path)
    manifest_path = Path(manifest_path)

    manifest = parse_strict_json(
        manifest_path.read_text(
            encoding="utf-8"
        )
    )

    raw_data = results_path.read_bytes()

    actual_file_hash = hashlib.sha256(
        raw_data
    ).hexdigest()

    if actual_file_hash.lower() != (
        manifest["file_sha256"].lower()
    ):
        raise ValueError(
            "Export file SHA-256 mismatch."
        )

    records = []

    result_ids = set()
    kafka_offsets = set()

    for line_number, line in enumerate(
        raw_data.decode("utf-8").splitlines(),
        start=1,
    ):

        if not line.strip():
            raise ValueError(
                f"Empty JSONL record at line {line_number}"
            )

        record = parse_strict_json(line)

        payload = record["payload"]

        if not isinstance(payload, dict):
            raise ValueError(
                "Invalid analytical payload."
            )

        result_id = payload["result_id"]

        if not isinstance(result_id, str):
            raise ValueError(
                "Result ID must be a string."
            )

        if not re.fullmatch(
            r"[0-9a-f]{64}",
            result_id,
        ):
            raise ValueError(
                f"Invalid result ID: {result_id}"
            )

        if record["key"] != result_id:
            raise ValueError(
                "Kafka key and result ID mismatch."
            )

        if record["topic"] != "analysis-results":
            raise ValueError(
                "Unexpected Kafka topic."
            )

        if record["partition"] != 0:
            raise ValueError(
                "Unexpected Kafka partition."
            )

        offset = record["offset"]

        if type(offset) is not int or offset < 0:
            raise ValueError(
                "Invalid Kafka offset."
            )

        kafka_position = (
            record["topic"],
            record["partition"],
            offset,
        )

        if result_id in result_ids:
            raise ValueError(
                f"Duplicate result ID: {result_id}"
            )

        if kafka_position in kafka_offsets:
            raise ValueError(
                f"Duplicate Kafka position: {kafka_position}"
            )

        result_ids.add(result_id)
        kafka_offsets.add(kafka_position)

        records.append({
            "result_id": result_id,
            "topic": record["topic"],
            "partition": record["partition"],
            "offset": offset,
            "payload": payload,
            "digest": calculate_sha256(payload),
        })

    if len(records) != manifest["record_count"]:
        raise ValueError(
            "Export record count mismatch."
        )

    if len(result_ids) != manifest["unique_result_ids"]:
        raise ValueError(
            "Unique result ID count mismatch."
        )

    if not records:
        raise ValueError(
            "No analytical results available."
        )

    return records, actual_file_hash