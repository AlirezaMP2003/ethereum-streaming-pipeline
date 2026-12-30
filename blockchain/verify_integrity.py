import argparse
import copy
import hashlib
import json

from datetime import datetime, timezone
from pathlib import Path

from web3 import Web3

from blockchain.canonical import (
    canonical_json_bytes,
    calculate_sha256,
    load_validated_results,
)

from blockchain.chain import (
    connect_web3,
    write_json_report,
)

from blockchain.anchor_results import (
    RESULTS_PATH,
    MANIFEST_PATH,
    REPORT_PATH,
    load_deployed_contract,
    recover_existing_records,
)


OUTPUT_DIR = Path("/app/outputs")

BEFORE_REPORT = (
    OUTPUT_DIR / "integrity_before_restart.json"
)

AFTER_REPORT = (
    OUTPUT_DIR / "integrity_after_restart.json"
)

TAMPERED_FILE = (
    OUTPUT_DIR / "tampered_result.json"
)


COMPARISON_FIELDS = (
    "result_id",
    "label",
    "sha256",
    "topic",
    "partition",
    "offset",
    "window_seconds",
    "window_start",
    "contract_address",
    "transaction_hash",
    "block_number",
    "block_hash",
    "log_index",
    "timestamp",
    "gas_used",
    "effective_gas_price_wei",
    "transaction_fee_wei",
    "status",
)


def project_receipts(records):

    projected = [
        {
            field: record[field]
            for field in COMPARISON_FIELDS
        }
        for record in records
    ]

    return sorted(
        projected,
        key=lambda record: record["result_id"],
    )


def calculate_chain_fingerprint(records):

    payload = {
        "records": project_receipts(records)
    }

    return hashlib.sha256(
        canonical_json_bytes(payload)
    ).hexdigest()


def test_tampering(
    original_record,
    onchain_record,
    save_modified=False,
):

    original_payload = (
        original_record["payload"]
    )

    original_hash = calculate_sha256(
        original_payload
    )

    onchain_hash = Web3.to_bytes(
        hexstr=onchain_record["sha256"]
    )

    original_count = original_payload["tx_count"]

    if type(original_count) is not int:
        raise ValueError(
            "Transaction count must be an integer."
        )

    tampered_payload = copy.deepcopy(
        original_payload
    )

    tampered_payload["tx_count"] += 1

    tampered_hash = calculate_sha256(
        tampered_payload
    )

    reordered_payload = dict(
        reversed(
            list(original_payload.items())
        )
    )

    reordered_hash = calculate_sha256(
        reordered_payload
    )

    original_matches = (
        original_hash == onchain_hash
    )

    reordered_matches = (
        reordered_hash == onchain_hash
    )

    tampering_detected = (
        tampered_hash != onchain_hash
    )

    if save_modified:

        write_json_report(
            TAMPERED_FILE,
            tampered_payload,
        )

    return {
        "result_id": (
            original_record["result_id"]
        ),

        "modified_field": "tx_count",

        "original_value": original_count,

        "tampered_value": (
            tampered_payload["tx_count"]
        ),

        "original_sha256": Web3.to_hex(
            original_hash
        ),

        "onchain_sha256": Web3.to_hex(
            onchain_hash
        ),

        "reordered_sha256": Web3.to_hex(
            reordered_hash
        ),

        "tampered_sha256": Web3.to_hex(
            tampered_hash
        ),

        "original_matches": original_matches,

        "reordered_matches": reordered_matches,

        "tampering_detected": tampering_detected,

        "validation_passed": (
            original_matches
            and reordered_matches
            and tampering_detected
        ),
    }


def main():

    parser = argparse.ArgumentParser(
        description="Verify blockchain-anchored analytics."
    )

    parser.add_argument(
        "--stage",
        required=True,
        choices=[
            "before-restart",
            "after-restart",
        ],
    )

    args = parser.parse_args()

    if (
        args.stage == "after-restart"
        and not BEFORE_REPORT.is_file()
    ):
        raise FileNotFoundError(
            "Before-restart baseline is missing."
        )

    # Reload and validate the original analytical data.

    source_records, source_file_hash = (
        load_validated_results(
            RESULTS_PATH,
            MANIFEST_PATH,
        )
    )

    anchor_report = json.loads(
        REPORT_PATH.read_text(
            encoding="utf-8"
        )
    )

    saved_summary = anchor_report["summary"]

    saved_receipts = anchor_report["records"]

    if (
        saved_summary["source_file_sha256"]
        != source_file_hash
    ):
        raise RuntimeError(
            "Source file hash differs from anchoring report."
        )

    w3 = connect_web3()

    contract, deployment = (
        load_deployed_contract(w3)
    )

    initial_block = w3.eth.block_number

    print(
        f"Connected to chain: {w3.eth.chain_id}"
    )

    print(
        f"Current block: {initial_block}"
    )

    print(
        f"Contract: {contract.address}"
    )

    print(
        "\nReading actual blockchain events..."
    )

    # Retrieve actual events and their receipts from Anvil.

    recovered = recover_existing_records(
        w3,
        contract,
        deployment,
        source_records,
    )

    recovered_receipts = list(
        recovered.values()
    )

    expected_ids = {
        record["result_id"]
        for record in source_records
    }

    recovered_ids = set(recovered)

    missing_ids = sorted(
        expected_ids - recovered_ids
    )

    unexpected_ids = sorted(
        recovered_ids - expected_ids
    )

    unique_transactions = len({
        record["transaction_hash"]
        for record in recovered_receipts
    })

    original_receipts_match = (
        project_receipts(saved_receipts)
        ==
        project_receipts(recovered_receipts)
    )

    fingerprint = calculate_chain_fingerprint(
        recovered_receipts
    )

    print(
        f"Expected results: {len(source_records)}"
    )

    print(
        f"Retrieved events: {len(recovered_receipts)}"
    )

    print(
        f"Missing results: {len(missing_ids)}"
    )

    if recovered_ids != expected_ids:
        raise RuntimeError(
            "On-chain result coverage validation failed."
        )

    print(
        "\nRunning controlled tampering experiment..."
    )

    first_record = source_records[0]

    first_onchain_record = recovered[
        first_record["result_id"]
    ]

    tampering = test_tampering(
        original_record=first_record,
        onchain_record=first_onchain_record,
        save_modified=(
            args.stage == "before-restart"
        ),
    )

    final_block = w3.eth.block_number

    checks = {
        "deployment_verified": True,

        "source_count_matches": (
            len(source_records)
            == len(saved_receipts)
        ),

        "anchored_count_matches": (
            len(source_records)
            == len(recovered_receipts)
        ),

        "all_result_ids_present": (
            recovered_ids == expected_ids
        ),

        "unique_transactions_valid": (
            unique_transactions
            == len(source_records)
        ),

        "original_receipts_match": (
            original_receipts_match
        ),

        "tampering_test_passed": (
            tampering["validation_passed"]
        ),

        "read_only_verification": (
            initial_block == final_block
        ),
    }

    report = {
        "stage": args.stage,

        "chain_id": w3.eth.chain_id,

        "genesis_block_hash": Web3.to_hex(
            w3.eth.get_block(0)["hash"]
        ),

        "contract_address": contract.address,

        "deployment_transaction_hash": (
            deployment["transaction_hash"]
        ),

        "source_file_sha256": source_file_hash,

        "expected_results": len(
            source_records
        ),

        "verified_results": len(
            recovered_receipts
        ),

        "unique_transaction_hashes": (
            unique_transactions
        ),

        "missing_results": len(missing_ids),

        "unexpected_results": len(
            unexpected_ids
        ),

        "initial_block": initial_block,

        "final_block": final_block,

        "chain_fingerprint": fingerprint,

        "tampering": tampering,

        "checks": checks,

        "verified_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    if args.stage == "after-restart":

        baseline = json.loads(
            BEFORE_REPORT.read_text(
                encoding="utf-8"
            )
        )

        persistence_checks = {
            "baseline_passed": (
                baseline["validation_passed"]
            ),

            "same_chain_id": (
                baseline["chain_id"]
                == report["chain_id"]
            ),

            "same_genesis_hash": (
                baseline["genesis_block_hash"]
                == report["genesis_block_hash"]
            ),

            "same_contract_address": (
                baseline["contract_address"]
                == report["contract_address"]
            ),

            "same_deployment_transaction": (
                baseline["deployment_transaction_hash"]
                == report["deployment_transaction_hash"]
            ),

            "same_verified_result_count": (
                baseline["verified_results"]
                == report["verified_results"]
            ),

            "same_block_height": (
                baseline["final_block"]
                == report["initial_block"]
            ),

            "same_chain_fingerprint": (
                baseline["chain_fingerprint"]
                == report["chain_fingerprint"]
            ),

            "same_source_file": (
                baseline["source_file_sha256"]
                == report["source_file_sha256"]
            ),
        }

        report["persistence_checks"] = (
            persistence_checks
        )

        report["persistence_passed"] = all(
            persistence_checks.values()
        )

        checks["persistence_passed"] = (
            report["persistence_passed"]
        )

    report["validation_passed"] = all(
        checks.values()
    )

    output_path = (
        BEFORE_REPORT
        if args.stage == "before-restart"
        else AFTER_REPORT
    )

    write_json_report(
        output_path,
        report,
    )

    print("\n" + "=" * 60)

    print(
        "BLOCKCHAIN INTEGRITY VALIDATION REPORT"
    )

    print("=" * 60)

    print(
        json.dumps(
            report,
            indent=4,
        )
    )

    print(
        f"\nReport saved: {output_path}"
    )

    if not report["validation_passed"]:
        raise RuntimeError(
            "Blockchain integrity validation failed."
        )

    print(
        "\nALL BLOCKCHAIN INTEGRITY CHECKS PASSED"
    )


if __name__ == "__main__":
    main()