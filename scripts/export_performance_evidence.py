import argparse
import html
import json
import math
import shutil

from pathlib import Path


SOURCE = Path("outputs/phase2/performance")

DESTINATION = Path(
    "outputs/phase2/evidence/performance"
)

REPORT = Path(
    "reports/PHASE2_PERFORMANCE.md"
)


def load_json(path):

    return json.loads(
        path.read_text(encoding="utf-8-sig")
    )


def copy_evidence(filename):

    source = SOURCE / filename

    destination = DESTINATION / filename

    if not source.is_file():

        raise FileNotFoundError(source)

    shutil.copy2(source, destination)


def create_bar_chart(
    filename,
    title,
    unit,
    labels,
    series,
):

    width = 900
    height = 460

    left = 95
    top = 100
    chart_width = 760
    chart_height = 260

    baseline = top + chart_height

    colors = [
        "#2563eb",
        "#0f766e",
        "#b45309",
    ]

    maximum = max(
        value
        for _, values in series
        for value in values
    )

    step = max(
        1,
        math.ceil(maximum / 4),
    )

    y_max = step * 4

    parts = [
        (
            f'<svg xmlns="http://www.w3.org/2000/svg" '
            f'width="{width}" height="{height}" '
            f'viewBox="0 0 {width} {height}">'
        ),
        '<rect width="100%" height="100%" fill="white"/>',
        (
            '<g font-family="Arial, sans-serif" '
            'fill="#172033">'
        ),
    ]

    def add_text(
        x,
        y,
        value,
        size=14,
        anchor="start",
        color="#172033",
    ):

        parts.append(
            f'<text x="{x}" y="{y}" '
            f'font-size="{size}" '
            f'text-anchor="{anchor}" '
            f'fill="{color}">'
            f'{html.escape(str(value))}</text>'
        )

    add_text(
        width / 2,
        35,
        title,
        22,
        "middle",
    )

    add_text(
        left,
        70,
        unit,
        14,
    )

    legend_x = 370

    for index, (name, _) in enumerate(series):

        x = legend_x + index * 190

        parts.append(
            f'<rect x="{x}" y="57" '
            'width="13" height="13" '
            f'fill="{colors[index]}"/>'
        )

        add_text(x + 19, 69, name, 13)

    for index in range(5):

        value = index * step

        y = baseline - (
            value / y_max * chart_height
        )

        parts.append(
            f'<line x1="{left}" y1="{y}" '
            f'x2="{left + chart_width}" y2="{y}" '
            'stroke="#e0e5ec"/>'
        )

        add_text(
            left - 12,
            y + 5,
            value,
            13,
            "end",
        )

    group_width = chart_width / len(labels)

    bar_width = min(
        72,
        group_width / (len(series) + 1),
    )

    for label_index, label in enumerate(labels):

        center = (
            left
            + (label_index + 0.5) * group_width
        )

        add_text(
            center,
            baseline + 30,
            label,
            15,
            "middle",
        )

        for series_index, (_, values) in enumerate(series):

            value = values[label_index]

            bar_height = value / y_max * chart_height

            x = center + (
                series_index
                - (len(series) - 1) / 2
            ) * (bar_width + 6) - bar_width / 2

            y = baseline - bar_height

            parts.append(
                f'<rect x="{x}" y="{y}" '
                f'width="{bar_width}" '
                f'height="{bar_height}" '
                f'fill="{colors[series_index]}" '
                'rx="3"/>'
            )

            label_value = (
                f"{value:.2f}"
                if isinstance(value, float)
                else str(value)
            )

            add_text(
                x + bar_width / 2,
                y - 8,
                label_value,
                12,
                "middle",
            )

    parts.extend([
        "</g>",
        "</svg>",
    ])

    (DESTINATION / filename).write_text(
        "\n".join(parts),
        encoding="utf-8",
    )


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--fault-run-id",
        required=True,
    )

    args = parser.parse_args()

    metrics = load_json(
        SOURCE / "performance_metrics.json"
    )

    fault = load_json(
        SOURCE / f"{args.fault_run_id}_summary.json"
    )

    expected_experiments = {
        (100, 10),
        (500, 10),
        (1000, 10),
        (500, 30),
        (500, 60),
    }

    actual_experiments = {
        (
            item["target_rate"],
            item["window_seconds"],
        )
        for item in metrics
    }

    if (
        len(metrics) != 5
        or actual_experiments != expected_experiments
        or not all(
            item["validation_passed"]
            for item in metrics
        )
        or not fault["validation_passed"]
    ):

        raise RuntimeError(
            "Performance evidence is incomplete."
        )

    if any(
        item[field] != 0
        for item in metrics
        for field in (
            "missing_input_records",
            "missing_finalized_windows",
            "duplicate_inputs",
            "duplicate_outputs",
            "watermark_drops",
        )
    ):

        raise RuntimeError(
            "Normal benchmark integrity check failed."
        )

    DESTINATION.mkdir(
        parents=True,
        exist_ok=True,
    )

    REPORT.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    copy_evidence("performance_metrics.json")

    copy_evidence("performance_metrics.csv")

    for item in metrics:

        run_id = item["run_id"]

        summary = load_json(
            SOURCE / f"{run_id}_summary.json"
        )

        validation = load_json(
            SOURCE / f"{run_id}_validation.json"
        )

        if not (
            summary["validation_passed"]
            and validation["validation_passed"]
            and validation["mismatch_count"] == 0
        ):

            raise RuntimeError(
                f"Invalid benchmark evidence: {run_id}"
            )

        for suffix in (
            "summary",
            "scope",
            "replay",
            "execution",
            "validation",
        ):

            copy_evidence(
                f"{run_id}_{suffix}.json"
            )

    fault_id = args.fault_run_id

    for suffix in (
        "summary",
        "fault_marker",
        "first_identity",
        "recovery_identity",
        "before_restart",
        "recovery",
        "validation_scope",
        "validation",
    ):

        copy_evidence(
            f"{fault_id}_{suffix}.json"
        )

    rate_results = sorted(
        (
            item for item in metrics
            if item["window_seconds"] == 10
        ),
        key=lambda item: item["target_rate"],
    )

    window_results = sorted(
        (
            item for item in metrics
            if item["target_rate"] == 500
        ),
        key=lambda item: item["window_seconds"],
    )

    rate_labels = [
        str(item["target_rate"])
        for item in rate_results
    ]

    window_labels = [
        f'{item["window_seconds"]} s'
        for item in window_results
    ]

    create_bar_chart(
        "rate_throughput.svg",
        "Target Rate and Observed Throughput",
        "Transactions per second",
        rate_labels,
        [
            (
                "Target",
                [
                    item["target_rate"]
                    for item in rate_results
                ],
            ),
            (
                "Producer",
                [
                    item["actual_producer_rate"]
                    for item in rate_results
                ],
            ),
            (
                "Spark",
                [
                    item["spark_throughput"]
                    for item in rate_results
                ],
            ),
        ],
    )

    create_bar_chart(
        "rate_latency.svg",
        "Latency by Target Replay Rate",
        "Seconds",
        rate_labels,
        [
            (
                "Mean",
                [
                    item["mean_latency_seconds"]
                    for item in rate_results
                ],
            ),
            (
                "P95",
                [
                    item["p95_latency_seconds"]
                    for item in rate_results
                ],
            ),
        ],
    )

    create_bar_chart(
        "window_throughput.svg",
        "Spark Throughput by Window Size",
        "Transactions per second",
        window_labels,
        [
            (
                "Spark",
                [
                    item["spark_throughput"]
                    for item in window_results
                ],
            ),
        ],
    )

    create_bar_chart(
        "window_coverage.svg",
        "Finalized and Pending Transactions",
        "Transactions",
        window_labels,
        [
            (
                "Finalized",
                [
                    item["finalized_transactions"]
                    for item in window_results
                ],
            ),
            (
                "Pending",
                [
                    item["pending_transactions"]
                    for item in window_results
                ],
            ),
        ],
    )

    create_bar_chart(
        "window_latency.svg",
        "Latency by Window Size",
        "Seconds",
        window_labels,
        [
            (
                "Mean",
                [
                    item["mean_latency_seconds"]
                    for item in window_results
                ],
            ),
            (
                "P95",
                [
                    item["p95_latency_seconds"]
                    for item in window_results
                ],
            ),
        ],
    )

    create_bar_chart(
        "fault_recovery.svg",
        "Recovery and Result Deduplication",
        "Analytical records",
        ["Raw output", "Unique output", "Duplicates"],
        [
            (
                "Records",
                [
                    fault["raw_output_records"],
                    fault["unique_output_records"],
                    fault["duplicate_output_records"],
                ],
            ),
        ],
    )

    evidence_link = (
        "../outputs/phase2/evidence/performance"
    )

    lines = [
        "# Phase 2 — Performance Evaluation and Fault Tolerance",
        "",
        "## 1. Experimental Setup",
        "",
        "- Workload: the first 10,000 historical transactions.",
        "- One Kafka broker and one partition per topic.",
        "- Spark 3.5.10, local[4], 2 GiB driver memory.",
        "- Eight shuffle partitions.",
        "- Processing-time trigger: five seconds.",
        "- Watermark: 120 seconds of event time.",
        "- Maximum offsets per trigger: 2,000.",
        "- Five independently validated benchmark runs.",
        "- Producer and Spark execute concurrently.",
        "",
        "## 2. Measurement Methodology",
        "",
        "Producer throughput is the delivered message count divided "
        "by replay duration. Spark throughput is input rows divided "
        "by the total trigger execution time of batches containing "
        "input records. The overall Spark rate additionally reflects "
        "startup, waiting and finalization time.",
        "",
        "Transaction latency is measured between the Kafka input and "
        "output LogAppendTime timestamps. Only transactions belonging "
        "to finalized windows are included. P95 uses the nearest-rank "
        "percentile method.",
        "",
        "## 3. Replay Rate Evaluation",
        "",
        "| Target msg/s | Producer msg/s | Spark rows/s | "
        "Overall Spark rows/s | Mean latency (s) | P95 (s) |",
        "|---:|---:|---:|---:|---:|---:|",
    ]

    for item in rate_results:

        lines.append(
            f'| {item["target_rate"]} '
            f'| {item["actual_producer_rate"]:.2f} '
            f'| {item["spark_throughput"]:.2f} '
            f'| {item["spark_overall_rate"]:.2f} '
            f'| {item["mean_latency_seconds"]:.2f} '
            f'| {item["p95_latency_seconds"]:.2f} |'
        )

    lines.extend([
        "",
        f"![Rate throughput]({evidence_link}/rate_throughput.svg)",
        "",
        f"![Rate latency]({evidence_link}/rate_latency.svg)",
        "",
        "## 4. Window Size Evaluation",
        "",
        "| Window (s) | Finalized windows | Finalized transactions | "
        "Pending transactions | Spark rows/s | Mean latency (s) | P95 (s) |",
        "|---:|---:|---:|---:|---:|---:|---:|",
    ])

    for item in window_results:

        lines.append(
            f'| {item["window_seconds"]} '
            f'| {item["output_records"]} '
            f'| {item["finalized_transactions"]} '
            f'| {item["pending_transactions"]} '
            f'| {item["spark_throughput"]:.2f} '
            f'| {item["mean_latency_seconds"]:.2f} '
            f'| {item["p95_latency_seconds"]:.2f} |'
        )

    lines.extend([
        "",
        f"![Window throughput]({evidence_link}/window_throughput.svg)",
        "",
        f"![Window coverage]({evidence_link}/window_coverage.svg)",
        "",
        f"![Window latency]({evidence_link}/window_latency.svg)",
        "",
        "## 5. Fault Tolerance",
        "",
        "The Spark container was killed using SIGKILL after Kafka "
        "publication but before the corresponding micro-batch "
        "was committed to the checkpoint.",
        "",
        "| Metric | Observed value |",
        "|---|---:|",
    ])

    fault_fields = [
        (
            "Container exit code",
            "crash_exit_code",
        ),
        (
            "Interrupted batch",
            "failed_batch_id",
        ),
        (
            "Previously committed transactions",
            "committed_records_before_crash",
        ),
        (
            "Transactions processed during recovery",
            "recovery_input_records",
        ),
        (
            "Total committed transactions",
            "total_committed_input_records",
        ),
        (
            "Raw output records",
            "raw_output_records",
        ),
        (
            "Duplicate results",
            "duplicate_output_records",
        ),
        (
            "Unique output records",
            "unique_output_records",
        ),
        (
            "Missing inputs",
            "missing_input_records",
        ),
        (
            "Missing finalized windows",
            "missing_finalized_windows",
        ),
        (
            "Recovery wall-clock seconds",
            "recovery_wall_seconds",
        ),
        (
            "Same query ID",
            "same_query_id",
        ),
        (
            "Different Spark run ID",
            "different_spark_run_id",
        ),
        (
            "Independent validation mismatches",
            "mismatch_count",
        ),
    ]

    for label, field in fault_fields:

        lines.append(
            f"| {label} | {fault[field]} |"
        )

    lines.extend([
        "",
        f"![Fault recovery]({evidence_link}/fault_recovery.svg)",
        "",
        "Duplicate results are identified using deterministic result IDs. "
        "Identical duplicate payloads are removed, while conflicting "
        "payloads are rejected. The deduplicated output is written "
        "to an isolated topic and independently validated.",
        "",
        "## 6. Findings",
        "",
        "All five normal benchmark runs completed without missing "
        "input records, duplicate input/output records, missing finalized "
        "windows, or watermark drops.",
        "",
        "Among the tested replay rates, the 500 messages/s configuration "
        "provided the lowest observed mean latency and highest measured "
        "Spark throughput for the 10-second window.",
        "",
        "Larger windows produced fewer analytical records and achieved "
        "higher observed Spark throughput. Their finalized transaction "
        "coverage differed because of the finite replay and watermark.",
        "",
        "The fault-recovery experiment demonstrated checkpoint continuity, "
        "reprocessing of the interrupted batch, and successful "
        "deduplication without missing finalized results.",
        "",
        "## 7. Limitations",
        "",
        "- Each configuration was measured once; these results do not "
        "establish a statistically robust maximum service capacity.",
        "- All experiments use the same 10,000 source transactions.",
        "- Pending windows are not lost data.",
        "- Latency comparisons across window sizes cover different "
        "sets of finalized transactions.",
        "- Kafka timestamps measure broker-to-broker latency, "
        "including event-time window finalization.",
        "- Recovery duration includes container startup and completion "
        "of the remaining workload.",
        "- The fault was deliberately injected at a controlled boundary.",
        "- The original Kafka sink has at-least-once semantics; "
        "deduplication is a separate verification step.",
        "- This is a local single-broker, single-machine experiment, "
        "not a distributed production benchmark.",
        "",
        "## 8. Reproducibility",
        "",
        "Benchmark summaries, raw timing reports, validation results, "
        "fault-recovery evidence and charts are available under "
        "`outputs/phase2/evidence/performance/`.",
        "",
    ])

    REPORT.write_text(
        "\n".join(lines),
        encoding="utf-8",
    )

    print("PERFORMANCE EVIDENCE EXPORT COMPLETED")

    print(f"Experiments: {len(metrics)}")

    print(f"Evidence directory: {DESTINATION}")

    print(f"Report: {REPORT}")


if __name__ == "__main__":

    main()