import hashlib
import json
import time

from datetime import datetime, timezone

import web3 as web3_package

from web3 import Web3

from blockchain.chain import (
    ARTIFACT_PATH,
    DEPLOYMENT_PATH,
    connect_web3,
    load_contract_artifact,
    write_json_report,
)


def main():

    if DEPLOYMENT_PATH.exists():
        raise FileExistsError(
            "A deployment report already exists. "
            "Inspect it before deploying another contract."
        )

    print("Connecting to Anvil...")

    w3 = connect_web3()

    print(f"Chain ID: {w3.eth.chain_id}")
    print(f"Current block: {w3.eth.block_number}")

    accounts = w3.eth.accounts

    if not accounts:
        raise RuntimeError(
            "No development accounts available."
        )

    deployer = accounts[0]

    print(f"Deployer: {deployer}")

    artifact = load_contract_artifact()

    abi = artifact["abi"]

    bytecode = artifact["bytecode"]["object"]

    expected_runtime = Web3.to_bytes(
        hexstr=artifact["deployedBytecode"]["object"]
    )

    contract_factory = w3.eth.contract(
        abi=abi,
        bytecode=bytecode,
    )

    genesis_block = w3.eth.get_block(0)

    print("Deploying HashAnchor...")

    started = time.perf_counter()

    transaction_hash = (
        contract_factory
        .constructor()
        .transact({
            "from": deployer,
        })
    )

    print(
        "Transaction hash:",
        Web3.to_hex(transaction_hash),
    )

    receipt = w3.eth.wait_for_transaction_receipt(
        transaction_hash,
        timeout=120,
        poll_latency=0.1,
    )

    duration = time.perf_counter() - started

    if receipt["status"] != 1:
        raise RuntimeError(
            "Contract deployment transaction failed."
        )

    if not receipt["contractAddress"]:
        raise RuntimeError(
            "Receipt does not contain a contract address."
        )

    address = Web3.to_checksum_address(
        receipt["contractAddress"]
    )

    deployed_code = bytes(
        w3.eth.get_code(address)
    )

    if not deployed_code:
        raise RuntimeError(
            "No contract code found at deployed address."
        )

    bytecode_matches = (
        deployed_code == expected_runtime
    )

    if not bytecode_matches:
        raise RuntimeError(
            "Deployed bytecode differs from compiled artifact."
        )

    block = w3.eth.get_block(
        receipt["blockNumber"]
    )

    gas_used = int(
        receipt["gasUsed"]
    )

    effective_gas_price = int(
        receipt["effectiveGasPrice"]
    )

    transaction_fee = (
        gas_used * effective_gas_price
    )

    report = {
        "contract_name": "HashAnchor",

        "chain_id": w3.eth.chain_id,

        "genesis_block_hash": Web3.to_hex(
            genesis_block["hash"]
        ),

        "client_version": w3.client_version,

        "web3_version": web3_package.__version__,

        "contract_address": address,

        "deployer": deployer,

        "transaction_hash": Web3.to_hex(
            transaction_hash
        ),

        "block_number": receipt["blockNumber"],

        "block_hash": Web3.to_hex(
            receipt["blockHash"]
        ),

        "status": receipt["status"],

        "gas_used": gas_used,

        "effective_gas_price_wei": (
            effective_gas_price
        ),

        "transaction_fee_wei": transaction_fee,

        "deployment_duration_seconds": round(
            duration,
            6,
        ),

        "artifact_sha256": hashlib.sha256(
            ARTIFACT_PATH.read_bytes()
        ).hexdigest(),

        "runtime_bytecode_sha256": hashlib.sha256(
            deployed_code
        ).hexdigest(),

        "runtime_bytecode_bytes": len(
            deployed_code
        ),

        "runtime_bytecode_matches": bytecode_matches,

        "block_timestamp": block["timestamp"],

        "block_timestamp_utc": (
            datetime.fromtimestamp(
                block["timestamp"],
                timezone.utc,
            ).isoformat()
        ),

        "report_created_at_utc": (
            datetime.now(
                timezone.utc
            ).isoformat()
        ),

        "deployment_passed": True,
    }

    write_json_report(
        DEPLOYMENT_PATH,
        report,
    )

    print("\n" + "=" * 60)
    print("SMART CONTRACT DEPLOYMENT REPORT")
    print("=" * 60)

    print(
        json.dumps(
            report,
            indent=4,
        )
    )

    print(
        f"\nReport saved: {DEPLOYMENT_PATH}"
    )

    print(
        "\nHASHANCHOR DEPLOYED SUCCESSFULLY"
    )


if __name__ == "__main__":
    main()