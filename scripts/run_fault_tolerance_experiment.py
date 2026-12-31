import argparse
import json
import subprocess
import sys
import time
import uuid

from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer

from scripts.measure_performance import (
    load_json,
    read_kafka_range,
)


DIRECTORY = Path("outputs/phase2/performance")

CHECKPOINT_ROOT = Path("outputs/phase2/checkpoints")


def save_json(path, data):

    Path(path).write_text(
        json.dumps(data, indent=4),
        encoding="utf-8",
    )


def run_command(*args, timeout=1200):

    result = subprocess.run(
        list(args),
        capture_output=True,
        text=True,
        timeout=timeout,
        encoding="utf-8",
        errors="replace",
    )

    if result.returncode != 0:

        raise RuntimeError(
            f"Command failed: {args}\n"
            f"{result.stdout}\n"
            f"{result.stderr}"
        )

    return result.stdout.strip()


def docker(*args):

    return run_command("docker", *args)


def create_topic(topic):

    docker(
        "compose", "exec", "-T", "broker",
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "broker:19092",
        "--create",
        "--topic", topic,
        "--partitions", "1",
        "--replication-factor", "1",
        "--config", "message.timestamp.type=LogAppendTime",
    )


def end_offset(topic):

    result = docker(
        "compose", "exec", "-T", "broker",
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server", "broker:19092",
        "--topic", topic,
        "--time", "-1",
    )

    lines = result.splitlines()

    if len(lines) != 1:

        raise RuntimeError(
            "Expected one Kafka partition."
        )

    return int(lines[0].rsplit(":", 1)[-1])


def container_running(name):

    return docker(
        "inspect",
        "--format", "{{.State.Running}}",
        name,
    ) == "true"


def save_container_logs(name, path):

    result = subprocess.run(
        ["docker", "logs", name],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )

    Path(path).write_text(
        result.stdout + "\n" + result.stderr,
        encoding="utf-8",
    )


def wait_for_file(path, container, timeout=300):

    deadline = time.monotonic() + timeout

    while time.monotonic() < deadline:

        if path.exists():

            return load_json(path)

        if not container_running(container):

            raise RuntimeError(
                "Spark stopped before fault injection."
            )

        time.sleep(1)

    raise TimeoutError(
        "Fault injection marker was not created."
    )


def checkpoint_snapshot(checkpoint, input_topic):

    commits = sorted(
        int(path.name)
        for path in (checkpoint / "commits").iterdir()
        if path.is_file() and path.name.isdigit()
    )

    offsets = sorted(
        int(path.name)
        for path in (checkpoint / "offsets").iterdir()
        if path.is_file() and path.name.isdigit()
    )

    if not commits or not offsets:

        raise RuntimeError(
            "Checkpoint is incomplete."
        )

    def read_offset(batch_id):

        lines = (
            checkpoint / "offsets" / str(batch_id)
        ).read_text(
            encoding="utf-8"
        ).splitlines()

        return int(
            json.loads(
                lines[-1]
            )[input_topic]["0"]
        )

    last_committed = commits[-1]

    last_offset_batch = offsets[-1]

    return {
        "last_committed_batch": last_committed,
        "committed_input_offset": read_offset(
            last_committed
        ),
        "last_offset_batch": last_offset_batch,
        "latest_planned_input_offset": read_offset(
            last_offset_batch
        ),
    }


def canonical_payload(payload):

    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def deduplicate_results(records):

    unique = {}

    for record in records:

        result_id = record["payload"]["result_id"]

        if record["key"] != result_id:

            raise RuntimeError(
                "Result ID and Kafka key mismatch."
            )

        if result_id in unique:

            previous = unique[result_id]

            if (
                canonical_payload(
                    previous["payload"]
                )
                != canonical_payload(
                    record["payload"]
                )
            ):

                raise RuntimeError(
                    "Conflicting payloads for result ID."
                )

        else:

            unique[result_id] = record

    return list(unique.values())


def publish_unique_results(records, topic):

    producer = Producer({
        "bootstrap.servers": "localhost:9092",
        "acks": "all",
        "enable.idempotence": True,
    })

    errors = []

    delivered = []

    def delivery_report(error, message):

        if error is not None:

            errors.append(str(error))

        else:

            delivered.append(message.offset())

    for record in records:

        producer.produce(
            topic,
            key=record["key"].encode("utf-8"),
            value=canonical_payload(record["payload"]),
            on_delivery=delivery_report,
        )

        producer.poll(0)

    pending = producer.flush(30)

    if (
        pending != 0
        or errors
        or len(delivered) != len(records)
    ):

        raise RuntimeError(
            f"Deduplicated delivery failed: {errors}"
        )


def spark_arguments(run_id, input_topic, output_topic):

    return [
        "--master", "local[4]",
        "--driver-memory", "2g",
        "--conf", "spark.sql.session.timeZone=UTC",
        "--conf", "spark.sql.shuffle.partitions=8",
        "--conf", "spark.sql.streaming.noDataMicroBatches.enabled=true",
        "--conf", "spark.jars.ivy=/tmp/spark-ivy",
        "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10",
        "--repositories", "https://repo.maven.apache.org/maven2",
        "/opt/spark/jobs/advanced_streaming_analytics.py",
        "--topic", input_topic,
        "--output-topic", output_topic,
        "--run-id", run_id,
        "--start-offset", "0",
        "--window-seconds", "10",
        "--watermark-seconds", "120",
        "--max-offsets-per-trigger", "2000",
        "--mode", "available-now",
        "--timeout-seconds", "900",
    ]


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--baseline-run-id",
        required=True,
    )

    args = parser.parse_args()

    DIRECTORY.mkdir(
        parents=True,
        exist_ok=True,
    )

    baseline = load_json(
        DIRECTORY / f"{args.baseline_run_id}_summary.json"
    )

    scope = load_json(
        DIRECTORY / f"{args.baseline_run_id}_scope.json"
    )

    if not (
        baseline["validation_passed"]
        and baseline["window_seconds"] == 10
        and baseline["target_rate"] == 500
        and baseline["input_records"] == 10000
        and scope["input_start_offset"] == 0
        and scope["input_end_offset_exclusive"] == 10000
    ):

        raise RuntimeError(
            "Invalid baseline experiment."
        )

    input_topic = scope["input_topic"]

    expected_records = baseline["input_records"]

    expected_windows = baseline["output_records"]

    timestamp = datetime.now(
        timezone.utc
    ).strftime("%Y%m%d-%H%M%S")

    run_id = (
        f"fault-{timestamp}-{uuid.uuid4().hex[:6]}"
    )

    raw_topic = f"{run_id}-results"

    unique_topic = f"{run_id}-deduplicated"

    crash_container = f"ethereum-{run_id}-crash"

    recovery_container = f"ethereum-{run_id}-recovery"

    checkpoint = (
        CHECKPOINT_ROOT
        / run_id
        / "advanced_window_summary_10s"
    )

    crash_name = f"{run_id}_fault_marker.json"

    first_identity_name = f"{run_id}_first_identity.json"

    recovery_identity_name = f"{run_id}_recovery_identity.json"

    recovery_report_name = f"{run_id}_recovery.json"

    started_containers = []

    success = False

    try:

        docker(
            "compose", "up", "-d", "--wait", "broker"
        )

        if end_offset(input_topic) != expected_records:

            raise RuntimeError(
                "Baseline input topic has changed."
            )

        create_topic(raw_topic)

        create_topic(unique_topic)

        if (
            end_offset(raw_topic) != 0
            or end_offset(unique_topic) != 0
        ):

            raise RuntimeError(
                "Fault-test output topics must be empty."
            )

        common_args = spark_arguments(
            run_id,
            input_topic,
            raw_topic,
        )

        print("\nSTARTING FAULT INJECTION")

        docker(
            "compose", "run", "-d",
            "--name", crash_container,
            "spark",
            *common_args,
            "--report",
            f"/opt/spark/performance/{run_id}_interrupted.json",
            "--query-identity-file",
            f"/opt/spark/performance/{first_identity_name}",
            "--fault-after-kafka-write-marker",
            f"/opt/spark/performance/{crash_name}",
        )

        started_containers.append(crash_container)

        marker = wait_for_file(
            DIRECTORY / crash_name,
            crash_container,
        )

        first_identity = load_json(
            DIRECTORY / first_identity_name
        )

        print(json.dumps(marker, indent=4))

        print("\nKILLING SPARK CONTAINER WITH SIGKILL")

        docker(
            "kill",
            "--signal=KILL",
            crash_container,
        )

        exit_code = int(
            docker("wait", crash_container)
        )

        if exit_code != 137:

            raise RuntimeError(
                f"Unexpected crash exit code: {exit_code}"
            )

        save_container_logs(
            crash_container,
            DIRECTORY / f"{run_id}_crash.log",
        )

        before = checkpoint_snapshot(
            checkpoint,
            input_topic,
        )

        failed_batch = marker["batch_id"]

        committed_records = before[
            "committed_input_offset"
        ]

        if not (
            before["last_committed_batch"]
            == failed_batch - 1
            and before["last_offset_batch"]
            == failed_batch
            and 0 < committed_records
            < expected_records
        ):

            raise RuntimeError(
                "Crash did not occur at expected checkpoint boundary."
            )

        output_before_crash = end_offset(raw_topic)

        if output_before_crash < marker["finalized_windows"]:

            raise RuntimeError(
                "Expected Kafka results were not published."
            )

        before_records = read_kafka_range(
            "localhost:9092",
            raw_topic,
            0,
            output_before_crash,
        )

        save_json(
            DIRECTORY / f"{run_id}_before_restart.json",
            {
                "run_id": run_id,
                "crash_exit_code": exit_code,
                "fault_marker": marker,
                "query_identity": first_identity,
                "checkpoint": before,
                "output_before_crash": output_before_crash,
            },
        )

        print("\nCHECKPOINT BEFORE RECOVERY")

        print(json.dumps(before, indent=4))

        print("\nRESTARTING SPARK FROM SAME CHECKPOINT")

        recovery_started = time.perf_counter()

        docker(
            "compose", "run", "-d",
            "--name", recovery_container,
            "spark",
            *common_args,
            "--report",
            f"/opt/spark/performance/{recovery_report_name}",
            "--query-identity-file",
            f"/opt/spark/performance/{recovery_identity_name}",
        )

        started_containers.append(recovery_container)

        recovery_exit = int(
            docker("wait", recovery_container)
        )

        recovery_wall_seconds = (
            time.perf_counter() - recovery_started
        )

        save_container_logs(
            recovery_container,
            DIRECTORY / f"{run_id}_recovery.log",
        )

        if recovery_exit != 0:

            raise RuntimeError(
                "Spark recovery execution failed."
            )

        recovery = load_json(
            DIRECTORY / recovery_report_name
        )

        recovery_identity = load_json(
            DIRECTORY / recovery_identity_name
        )

        after = checkpoint_snapshot(
            checkpoint,
            input_topic,
        )

        same_query_id = (
            first_identity["query_id"]
            == recovery_identity["query_id"]
        )

        different_spark_run_id = (
            first_identity["spark_run_id"]
            != recovery_identity["spark_run_id"]
        )

        replayed_failed_batch = any(
            item["batch_id"] == failed_batch
            for item in recovery["trigger_metrics"]
        )

        if not (
            same_query_id
            and different_spark_run_id
            and first_identity["checkpoint"]
            == recovery_identity["checkpoint"]
            and replayed_failed_batch
            and recovery["execution_status"] == "completed"
            and committed_records + recovery["input_records"]
            == expected_records
            and after["committed_input_offset"]
            == expected_records
            and recovery["rows_dropped_by_watermark"] == 0
        ):

            raise RuntimeError(
                "Checkpoint recovery validation failed."
            )

        raw_count = end_offset(raw_topic)

        raw_records = read_kafka_range(
            "localhost:9092",
            raw_topic,
            0,
            raw_count,
        )

        if (
            raw_records[:output_before_crash]
            != before_records
        ):

            raise RuntimeError(
                "Pre-crash Kafka records were modified."
            )

        unique_records = deduplicate_results(
            raw_records
        )

        duplicate_count = (
            len(raw_records) - len(unique_records)
        )

        if duplicate_count < marker["finalized_windows"]:

            raise RuntimeError(
                "Expected replayed output duplicates not observed."
            )

        print("\nDEDUPLICATING RECOVERED RESULTS")

        publish_unique_results(
            unique_records,
            unique_topic,
        )

        if end_offset(unique_topic) != expected_windows:

            raise RuntimeError(
                "Deduplicated window count mismatch."
            )

        validation_scope_path = (
            DIRECTORY / f"{run_id}_validation_scope.json"
        )

        validation_path = (
            DIRECTORY / f"{run_id}_validation.json"
        )

        save_json(
            validation_scope_path,
            {
                "run_id": run_id,
                "input_topic": input_topic,
                "input_start_offset": 0,
                "input_end_offset_exclusive": expected_records,
                "output_topic": unique_topic,
                "output_start_offset": 0,
                "output_end_offset_exclusive": expected_windows,
                "window_seconds": 10,
            },
        )

        print("\nINDEPENDENT RECOVERY VALIDATION")

        print(
            run_command(
                sys.executable,
                "-m",
                "scripts.verify_advanced_analytics",
                "--scope", str(validation_scope_path),
                "--report", str(validation_path),
                "--window-seconds", "10",
                "--watermark-seconds", "120",
            )
        )

        validation = load_json(validation_path)

        if not (
            validation["validation_passed"]
            and validation["mismatch_count"] == 0
            and validation["actual_output_records"]
            == expected_windows
        ):

            raise RuntimeError(
                "Independent recovery validation failed."
            )

        report = {
            "run_id": run_id,
            "baseline_run_id": args.baseline_run_id,
            "input_topic": input_topic,
            "raw_output_topic": raw_topic,
            "deduplicated_topic": unique_topic,
            "source_records": expected_records,
            "crash_signal": "SIGKILL",
            "crash_exit_code": exit_code,
            "failed_batch_id": failed_batch,
            "failed_batch_output_records": (
                marker["finalized_windows"]
            ),
            "committed_records_before_crash": (
                committed_records
            ),
            "recovery_input_records": (
                recovery["input_records"]
            ),
            "total_committed_input_records": (
                after["committed_input_offset"]
            ),
            "output_records_before_crash": (
                output_before_crash
            ),
            "raw_output_records": raw_count,
            "unique_output_records": len(
                unique_records
            ),
            "duplicate_output_records": duplicate_count,
            "finalized_transactions": (
                validation["finalized_transactions"]
            ),
            "pending_transactions": (
                validation["pending_transactions"]
            ),
            "missing_input_records": (
                expected_records
                - after["committed_input_offset"]
            ),
            "missing_finalized_windows": (
                expected_windows - len(unique_records)
            ),
            "same_query_id": same_query_id,
            "different_spark_run_id": different_spark_run_id,
            "replayed_failed_batch": replayed_failed_batch,
            "recovery_wall_seconds": round(
                recovery_wall_seconds, 6
            ),
            "checkpoint_before": before,
            "checkpoint_after": after,
            "mismatch_count": validation["mismatch_count"],
            "validation_passed": True,
        }

        report_path = (
            DIRECTORY / f"{run_id}_summary.json"
        )

        save_json(
            report_path,
            report,
        )

        print("\n" + "=" * 60)
        print("FAULT TOLERANCE EXPERIMENT RESULTS")
        print("=" * 60)

        print(json.dumps(report, indent=4))

        print(f"\nReport saved: {report_path}")

        success = True

        print("\nFAULT RECOVERY VALIDATION PASSED")

    finally:

        for name in started_containers:

            if container_running(name):

                docker("stop", name)

            if success:

                docker("rm", name)

            else:

                print(
                    f"Container retained for diagnostics: {name}"
                )


if __name__ == "__main__":

    main()