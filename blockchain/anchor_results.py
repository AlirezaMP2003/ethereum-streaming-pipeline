import argparse
import hashlib
import json
import math
import statistics
import time

from datetime import datetime, timezone
from pathlib import Path

from web3 import Web3
from web3.logs import STRICT

from blockchain.canonical import (
    CANONICALIZATION_VERSION,
    load_validated_results,
)

from blockchain.chain import (
    DEPLOYMENT_PATH,
    connect_web3,
    load_contract_artifact,
    write_json_report,
)


RESULTS_PATH = Path(
    "/app/input/advanced_main_results.jsonl"
)

MANIFEST_PATH = Path(
    "/app/input/advanced_main_export_manifest.json"
)

REPORT_PATH = Path(
    "/app/outputs/anchor_report.json"
)


def load_deployed_contract(w3):

    deployment = json.loads(
        DEPLOYMENT_PATH.read_text(
            encoding="utf-8"
        )
    )

    if not deployment["deployment_passed"]:
        raise RuntimeError(
            "Deployment was not successful."
        )

    if deployment["chain_id"] != w3.eth.chain_id:
        raise RuntimeError(
            "Deployment chain ID mismatch."
        )

    genesis_hash = Web3.to_hex(
        w3.eth.get_block(0)["hash"]
    )

    if genesis_hash != deployment["genesis_block_hash"]:
        raise RuntimeError(
            "Blockchain genesis hash mismatch."
        )

    address = Web3.to_checksum_address(
        deployment["contract_address"]
    )

    artifact = load_contract_artifact()

    expected_code = Web3.to_bytes(
        hexstr=artifact["deployedBytecode"]["object"]
    )

    actual_code = bytes(
        w3.eth.get_code(address)
    )

    if actual_code != expected_code:
        raise RuntimeError(
            "Deployed contract bytecode mismatch."
        )

    if hashlib.sha256(actual_code).hexdigest() != (
        deployment["runtime_bytecode_sha256"]
    ):
        raise RuntimeError(
            "Runtime bytecode hash mismatch."
        )

    receipt = w3.eth.get_transaction_receipt(
        deployment["transaction_hash"]
    )

    if (
        receipt["status"] != 1
        or receipt["contractAddress"] != address
        or Web3.to_hex(receipt["blockHash"])
        != deployment["block_hash"]
    ):
        raise RuntimeError(
            "Deployment receipt mismatch."
        )

    contract = w3.eth.contract(
        address=address,
        abi=artifact["abi"],
    )

    return contract, deployment


def verify_receipt(
    w3,
    contract,
    deployment,
    record,
    receipt,
    confirmation_seconds=None,
    recovered=False,
):

    if receipt["status"] != 1:
        raise RuntimeError(
            "Hash anchoring transaction failed."
        )

    if receipt["from"].lower() != (
        deployment["deployer"].lower()
    ):
        raise RuntimeError(
            "Unexpected transaction sender."
        )

    if (
        not receipt["to"]
        or receipt["to"].lower()
        != contract.address.lower()
    ):
        raise RuntimeError(
            "Unexpected transaction destination."
        )

    events = (
        contract.events.HashStored()
        .process_receipt(
            receipt,
            errors=STRICT,
        )
    )

    if len(events) != 1:
        raise RuntimeError(
            "Expected exactly one HashStored event."
        )

    event = events[0]

    if event["address"].lower() != (
        contract.address.lower()
    ):
        raise RuntimeError(
            "Unexpected event emitter."
        )

    event_hash = bytes(
        event["args"]["hash"]
    )

    event_label = event["args"]["label"]

    if event_hash != record["digest"]:
        raise RuntimeError(
            "On-chain hash mismatch."
        )

    if event_label != record["result_id"]:
        raise RuntimeError(
            "On-chain label mismatch."
        )

    block = w3.eth.get_block(
        receipt["blockNumber"]
    )

    timestamp = int(
        event["args"]["timestamp"]
    )

    if timestamp != block["timestamp"]:
        raise RuntimeError(
            "On-chain timestamp mismatch."
        )

    gas_used = int(
        receipt["gasUsed"]
    )

    gas_price = int(
        receipt["effectiveGasPrice"]
    )

    return {
        "result_id": record["result_id"],
        "label": event_label,

        "sha256": Web3.to_hex(event_hash),

        "topic": record["topic"],
        "partition": record["partition"],
        "offset": record["offset"],

        "window_seconds": (
            record["payload"]["window_seconds"]
        ),

        "window_start": (
            record["payload"]["window_start"]
        ),

        "contract_address": contract.address,

        "transaction_hash": Web3.to_hex(
            receipt["transactionHash"]
        ),

        "block_number": receipt["blockNumber"],

        "block_hash": Web3.to_hex(
            receipt["blockHash"]
        ),

        "log_index": event["logIndex"],

        "timestamp": timestamp,

        "timestamp_utc": (
            datetime.fromtimestamp(
                timestamp,
                timezone.utc,
            ).isoformat()
        ),

        "gas_used": gas_used,

        "effective_gas_price_wei": gas_price,

        "transaction_fee_wei": (
            gas_used * gas_price
        ),

        "confirmation_duration_seconds": (
            round(confirmation_seconds, 6)
            if confirmation_seconds is not None
            else None
        ),

        "recovered_from_chain": recovered,

        "status": receipt["status"],

        "verification_passed": True,
    }


def recover_existing_records(
    w3,
    contract,
    deployment,
    records,
):

    expected = {
        record["result_id"]: record
        for record in records
    }

    recovered = {}

    existing_events = (
        contract.events.HashStored()
        .get_logs(
            from_block=deployment["block_number"],
            to_block="latest",
        )
    )

    for event in existing_events:

        label = event["args"]["label"]

        if label not in expected:
            raise RuntimeError(
                f"Unexpected on-chain label: {label}"
            )

        if label in recovered:
            raise RuntimeError(
                f"Duplicate on-chain label: {label}"
            )

        receipt = w3.eth.get_transaction_receipt(
            event["transactionHash"]
        )

        recovered[label] = verify_receipt(
            w3=w3,
            contract=contract,
            deployment=deployment,
            record=expected[label],
            receipt=receipt,
            recovered=True,
        )

    return recovered


def percentile_95(values):

    if not values:
        return None

    ordered = sorted(values)

    index = math.ceil(
        len(ordered) * 0.95
    ) - 1

    return ordered[index]


def main():

    parser = argparse.ArgumentParser(
        description="Anchor analytical result hashes."
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and hash results without sending transactions.",
    )

    args = parser.parse_args()

    records, source_file_hash = (
        load_validated_results(
            RESULTS_PATH,
            MANIFEST_PATH,
        )
    )

    print(
        f"Validated analytical results: {len(records)}"
    )

    print(
        f"Source file SHA-256: {source_file_hash}"
    )

    print(
        f"Canonicalization: {CANONICALIZATION_VERSION}"
    )

    print(
        "First result ID:",
        records[0]["result_id"],
    )

    print(
        "First result SHA-256:",
        Web3.to_hex(records[0]["digest"]),
    )

    if args.dry_run:

        print("\nDRY RUN PASSED")

        return

    if REPORT_PATH.exists():
        raise FileExistsError(
            "A completed anchor report already exists."
        )

    w3 = connect_web3()

    contract, deployment = (
        load_deployed_contract(w3)
    )

    sender = deployment["deployer"]

    if sender not in w3.eth.accounts:
        raise RuntimeError(
            "Deployment account is unavailable."
        )

    started_at = datetime.now(timezone.utc)

    started = time.perf_counter()

    initial_block = w3.eth.block_number

    recovered = recover_existing_records(
        w3,
        contract,
        deployment,
        records,
    )

    print(
        f"Previously anchored results: {len(recovered)}"
    )

    receipts = []

    new_transactions = 0

    confirmation_durations = []

    print("\nStarting hash anchoring...\n")

    for index, record in enumerate(
        records,
        start=1,
    ):

        result_id = record["result_id"]

        if result_id in recovered:

            result = recovered[result_id]

        else:

            tx_started = time.perf_counter()

            tx_hash = (
                contract.functions.storeHash(
                    record["digest"],
                    result_id,
                )
                .transact({
                    "from": sender,
                })
            )

            receipt = (
                w3.eth.wait_for_transaction_receipt(
                    tx_hash,
                    timeout=120,
                    poll_latency=0.1,
                )
            )

            confirmation_duration = (
                time.perf_counter() - tx_started
            )

            result = verify_receipt(
                w3=w3,
                contract=contract,
                deployment=deployment,
                record=record,
                receipt=receipt,
                confirmation_seconds=confirmation_duration,
            )

            confirmation_durations.append(
                confirmation_duration
            )

            new_transactions += 1

        receipts.append(result)

        if index % 25 == 0 or index == len(records):

            print(
                f"Verified: {index}/{len(records)} | "
                f"New transactions: {new_transactions}"
            )

    duration = (
        time.perf_counter() - started
    )

    unique_results = len({
        record["result_id"]
        for record in receipts
    })

    unique_transactions = len({
        record["transaction_hash"]
        for record in receipts
    })

    if unique_results != len(records):
        raise RuntimeError(
            "Result count validation failed."
        )

    if unique_transactions != len(records):
        raise RuntimeError(
            "Transaction uniqueness validation failed."
        )

    total_gas = sum(
        record["gas_used"]
        for record in receipts
    )

    total_fee = sum(
        record["transaction_fee_wei"]
        for record in receipts
    )

    mean_confirmation = (
        statistics.mean(confirmation_durations)
        if confirmation_durations
        else None
    )

    p95_confirmation = percentile_95(
        confirmation_durations
    )

    summary = {
        "chain_id": w3.eth.chain_id,

        "contract_address": contract.address,

        "source_file_sha256": source_file_hash,

        "canonicalization_version": (
            CANONICALIZATION_VERSION
        ),

        "hash_algorithm": "SHA-256",

        "source_records": len(records),

        "anchored_records": len(receipts),

        "unique_result_ids": unique_results,

        "unique_transaction_hashes": (
            unique_transactions
        ),

        "new_transactions": new_transactions,

        "recovered_records": len(recovered),

        "initial_block": initial_block,

        "final_block": w3.eth.block_number,

        "first_anchor_block": min(
            record["block_number"]
            for record in receipts
        ),

        "last_anchor_block": max(
            record["block_number"]
            for record in receipts
        ),

        "total_gas_used": total_gas,

        "average_gas_used": round(
            total_gas / len(receipts),
            4,
        ),

        "total_transaction_fee_wei": total_fee,

        "duration_seconds": round(duration, 6),

        "effective_new_transactions_per_second": (
            round(new_transactions / duration, 4)
            if duration > 0
            else 0
        ),

        "confirmation_samples": len(
            confirmation_durations
        ),

        "mean_confirmation_seconds": (
            round(mean_confirmation, 6)
            if mean_confirmation is not None
            else None
        ),

        "p95_confirmation_seconds": (
            round(p95_confirmation, 6)
            if p95_confirmation is not None
            else None
        ),

        "started_at_utc": started_at.isoformat(),

        "finished_at_utc": (
            datetime.now(timezone.utc).isoformat()
        ),

        "verification_passed": True,
    }

    report = {
        "summary": summary,
        "records": receipts,
    }

    write_json_report(
        REPORT_PATH,
        report,
    )

    print("\n" + "=" * 60)
    print("HASH ANCHORING REPORT")
    print("=" * 60)

    print(
        json.dumps(
            summary,
            indent=4,
        )
    )

    print(
        f"\nReport saved: {REPORT_PATH}"
    )

    print(
        "\nALL ANALYTICAL HASHES ANCHORED SUCCESSFULLY"
    )


if __name__ == "__main__":
    main()