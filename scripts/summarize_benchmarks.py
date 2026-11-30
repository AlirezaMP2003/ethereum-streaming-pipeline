import csv
import json

from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent
OUTPUT_DIR = ROOT / "outputs"

TARGET_RATES = {100, 500}
REQUIRED_COUNT = 10000


def main():

    candidates = {
        rate: []
        for rate in TARGET_RATES
    }

    for path in OUTPUT_DIR.glob("replay_metrics_*.json"):

        try:

            data = json.loads(
                path.read_text(encoding="utf-8")
            )

        except (OSError, json.JSONDecodeError):
            continue

        rate = data.get(
            "target_rate_messages_per_second"
        )

        if rate not in TARGET_RATES:
            continue

        if data.get("requested_limit") != REQUIRED_COUNT:
            continue

        if data.get("messages_delivered") != REQUIRED_COUNT:
            continue

        if data.get("delivery_failures") != 0:
            continue

        if data.get("pending_delivery_count") != 0:
            continue

        if data.get("flush_errors"):
            continue

        if data.get("execution_error"):
            continue

        candidates[rate].append((path, data))

    results = []

    for rate in sorted(TARGET_RATES):

        if not candidates[rate]:

            raise RuntimeError(
                f"No successful benchmark found for rate {rate}."
            )

        # Select the latest successful execution.
        path, data = max(
            candidates[rate],
            key=lambda item: item[1].get(
                "finished_at_utc", ""
            ),
        )

        results.append({
            "target_rate": rate,
            "messages_delivered": data["messages_delivered"],
            "duration_seconds": data["duration_seconds"],
            "actual_rate": data["actual_rate_messages_per_second"],
            "deviation_percent": data["rate_deviation_percent"],
            "delivery_failures": data["delivery_failures"],
            "metrics_file": path.name,
        })

    json_path = OUTPUT_DIR / "benchmark_summary.json"

    json_path.write_text(
        json.dumps(results, indent=4),
        encoding="utf-8",
    )

    csv_path = OUTPUT_DIR / "benchmark_summary.csv"

    with csv_path.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=results[0].keys(),
        )

        writer.writeheader()
        writer.writerows(results)

    print("\nBENCHMARK SUMMARY")
    print("=" * 75)

    for result in results:

        print(
            f"Target: {result['target_rate']} msg/s | "
            f"Delivered: {result['messages_delivered']} | "
            f"Duration: {result['duration_seconds']} s | "
            f"Actual: {result['actual_rate']} msg/s | "
            f"Deviation: {result['deviation_percent']}%"
        )

    print(f"\nJSON: {json_path}")
    print(f"CSV:  {csv_path}")


if __name__ == "__main__":
    main()