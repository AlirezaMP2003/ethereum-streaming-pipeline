import json

from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

SOURCE = (
    ROOT / "outputs/phase2/blockchain/client"
)

DESTINATION = (
    ROOT / "outputs/phase2/evidence/blockchain"
)


def read_json(path):

    return json.loads(
        path.read_text(encoding="utf-8")
    )


def write_json(path, data):

    path.write_text(
        json.dumps(
            data,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        ) + "\n",
        encoding="utf-8",
    )


def main():

    deployment = read_json(
        SOURCE / "deployment.json"
    )

    anchor = read_json(
        SOURCE / "anchor_report.json"
    )

    before = read_json(
        SOURCE / "integrity_before_restart.json"
    )

    after = read_json(
        SOURCE / "integrity_after_restart.json"
    )

    summary = anchor["summary"]

    records = anchor["records"]

    checks = {
        "deployment_passed":
            deployment["deployment_passed"],

        "anchoring_passed":
            summary["verification_passed"],

        "before_restart_passed":
            before["validation_passed"],

        "after_restart_passed":
            after["validation_passed"],

        "persistence_passed":
            after["persistence_passed"],

        "tampering_detected":
            before["tampering"]["tampering_detected"],

        "record_counts_match": (
            len(records)
            == summary["anchored_records"]
            == before["verified_results"]
            == after["verified_results"]
        ),

        "minimum_output_requirement_met": (
            len(records) >= 100
        ),

        "source_hash_matches": (
            summary["source_file_sha256"]
            == before["source_file_sha256"]
            == after["source_file_sha256"]
        ),

        "fingerprints_match": (
            before["chain_fingerprint"]
            == after["chain_fingerprint"]
        ),
    }

    if not all(checks.values()):

        raise RuntimeError(
            f"Evidence validation failed: {checks}"
        )

    DESTINATION.mkdir(
        parents=True,
        exist_ok=True,
    )

    samples = []

    for window in (10, 30, 60):

        sample = next(
            record
            for record in records
            if record["window_seconds"] == window
        )

        samples.append(sample)

    evidence = {
        "deployment.json": deployment,

        "anchor_summary.json": summary,

        "anchor_samples.json": samples,

        "integrity_before_restart.json": before,

        "integrity_after_restart.json": after,

        "evidence_validation.json": {
            "checks": checks,
            "validation_passed": True,
        },
    }

    for filename, data in evidence.items():

        output = DESTINATION / filename

        write_json(
            output,
            data,
        )

        print(f"Exported: {output}")

    print("\nBLOCKCHAIN EVIDENCE EXPORT PASSED")


if __name__ == "__main__":
    main()