import json
import time

from datetime import datetime, timezone
from pathlib import Path


def write_json_atomic(path, data):

    path = Path(path)

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temporary = path.with_suffix(
        path.suffix + ".tmp"
    )

    temporary.write_text(
        json.dumps(data, indent=4),
        encoding="utf-8",
    )

    temporary.replace(path)


def build_trigger_metrics(progress):

    return [
        {
            "batch_id": item["batchId"],
            "timestamp": item["timestamp"],
            "input_records": item.get("numInputRows", 0),
            "input_rows_per_second": item.get(
                "inputRowsPerSecond", 0
            ),
            "processed_rows_per_second": item.get(
                "processedRowsPerSecond", 0
            ),
            "trigger_execution_ms": item.get(
                "durationMs", {}
            ).get("triggerExecution", 0),
            "duration_ms": item.get("durationMs", {}),
            "event_time": item.get("eventTime", {}),
            "sources": item.get("sources", []),
            "state_operators": item.get(
                "stateOperators", []
            ),
        }
        for item in progress
    ]


def wait_for_benchmark(query, args, batch_reports):

    ready_path = Path(args.benchmark_ready)

    deadline = (
        time.monotonic() + args.timeout_seconds
    )

    ready = False

    while time.monotonic() < deadline:

        if query.awaitTermination(1):

            raise RuntimeError(
                "Streaming query terminated unexpectedly."
            )

        progress = query.recentProgress

        if not progress:
            continue

        input_records = sum(
            item.get("numInputRows", 0)
            for item in progress
        )

        completed_batches = {
            item["batchId"]
            for item in progress
        }

        output_records = sum(
            item["finalized_windows"]
            for item in list(batch_reports)
            if item["batch_id"] in completed_batches
        )

        watermark_drops = sum(
            operator.get(
                "numRowsDroppedByWatermark", 0
            )
            for item in progress
            for operator in item.get(
                "stateOperators", []
            )
        )

        status = query.status

        if not ready:

            if input_records != 0:

                raise RuntimeError(
                    "Benchmark input topic was not empty."
                )

            write_json_atomic(
                ready_path,
                {
                    "ready": True,
                    "run_id": args.run_id,
                    "query_id": str(query.id),
                    "spark_run_id": str(query.runId),
                    "ready_at_utc": datetime.now(
                        timezone.utc
                    ).isoformat(),
                },
            )

            ready = True

            print(
                "BENCHMARK READY",
                flush=True,
            )

        write_json_atomic(
            ready_path.with_suffix(".progress.json"),
            {
                "run_id": args.run_id,
                "input_records": input_records,
                "output_records": output_records,
                "rows_dropped_by_watermark": watermark_drops,
                "query_status": status,
                "trigger_metrics": build_trigger_metrics(
                    progress
                ),
            },
        )

        if input_records > args.expected_input_records:

            raise RuntimeError(
                "Unexpected input record count."
            )

        if output_records > args.expected_output_records:

            raise RuntimeError(
                "Unexpected output record count."
            )

        if watermark_drops != 0:

            raise RuntimeError(
                "Unexpected watermark drops."
            )

        if (
            input_records == args.expected_input_records
            and output_records == args.expected_output_records
            and not status.get("isTriggerActive", True)
        ):

            print(
                "BENCHMARK COMPLETED",
                flush=True,
            )

            return

    raise TimeoutError(
        "Benchmark did not finish within the time limit."
    )