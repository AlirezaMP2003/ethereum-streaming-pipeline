import argparse
import hashlib
import json

from pathlib import Path

from scripts.verify_advanced_analytics import (
    read_kafka_range,
)


ROOT = Path(__file__).resolve().parents[1]

OUTPUT = ROOT / "outputs" / "phase2" / "streaming"


def read_json(path):

    return json.loads(
        path.read_text(
            encoding="utf-8-sig"
        )
    )


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
    )

    args = parser.parse_args()

    summary = read_json(
        OUTPUT / "advanced_main_summary.json"
    )

    if summary["validation_passed"] is not True:
        raise RuntimeError(
            "Main experiment validation failed."
        )

    records = []
    samples = []
    ranges = []
    seen_ids = set()

    for run in summary["window_results"]:

        if run["validation_passed"] is not True:
            raise RuntimeError(
                "Invalid experiment result."
            )

        scope = read_json(
            OUTPUT / run["scope_file"]
        )

        topic = scope["output_topic"]

        if topic != summary["output_topic"]:
            raise RuntimeError(
                "Unexpected output topic."
            )

        messages = read_kafka_range(
            args.bootstrap_servers,
            topic,
            scope["output_start_offset"],
            scope["output_end_offset_exclusive"],
        )

        if len(messages) != run["output_records"]:
            raise RuntimeError(
                "Output record count mismatch."
            )

        exported = []

        for message in messages:

            payload = message["payload"]

            identity = (
                f"{run['run_id']}"
                f"|advanced_window_summary"
                f"|{run['window_seconds']}"
                f"|{payload['window_start']}"
            )

            expected_id = hashlib.sha256(
                identity.encode("utf-8")
            ).hexdigest()

            if (
                payload.get("result_id") != expected_id
                or message["key"] != expected_id
                or payload.get("run_id") != run["run_id"]
                or payload.get("window_seconds")
                != run["window_seconds"]
                or payload.get("schema_version") != 2
                or payload.get("analysis_type")
                != "advanced_window_summary"
            ):
                raise RuntimeError(
                    "Invalid analytics result metadata."
                )

            if expected_id in seen_ids:
                raise RuntimeError(
                    "Duplicate result ID detected."
                )

            seen_ids.add(expected_id)

            record = {
                "topic": topic,
                "partition": 0,
                "offset": message["offset"],
                "key": message["key"],
                "payload": payload,
            }

            exported.append(record)

        records.extend(exported)

        if exported:
            samples.append(exported[0])

        ranges.append({
            "run_id": run["run_id"],

            "window_seconds": (
                run["window_seconds"]
            ),

            "start_offset": (
                scope["output_start_offset"]
            ),

            "end_offset_exclusive": (
                scope["output_end_offset_exclusive"]
            ),

            "record_count": len(exported),
        })

    if len(records) != summary["total_output_records"]:
        raise RuntimeError(
            "Total export count mismatch."
        )

    if len(records) < 100:
        raise RuntimeError(
            "Minimum analytics results requirement not met."
        )

    destination = OUTPUT / "advanced_main_results.jsonl"

    contents = "".join(
        json.dumps(
            record,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ) + "\n"

        for record in records
    ).encode("utf-8")

    temporary = destination.with_suffix(".jsonl.tmp")

    temporary.write_bytes(contents)
    temporary.replace(destination)

    file_hash = hashlib.sha256(
        destination.read_bytes()
    ).hexdigest()

    manifest = {
        "experiment_id": summary["experiment_id"],
        "export_file": destination.name,
        "record_count": len(records),
        "unique_result_ids": len(seen_ids),
        "file_size_bytes": destination.stat().st_size,
        "file_sha256": file_hash,
        "run_ranges": ranges,
        "validation_passed": True,
    }

    (OUTPUT / "advanced_main_export_manifest.json").write_text(
        json.dumps(
            manifest,
            indent=4,
        ),
        encoding="utf-8",
    )

    (OUTPUT / "advanced_main_samples.json").write_text(
        json.dumps(
            samples,
            indent=4,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    print(json.dumps(manifest, indent=4))

    print("\nANALYTICS EXPORT COMPLETED")


if __name__ == "__main__":
    main()