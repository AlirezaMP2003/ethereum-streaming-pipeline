// SPDX-License-Identifier: MIT

pragma solidity 0.8.28;

import {HashAnchor} from "../src/HashAnchor.sol";

interface Vm {

    struct Log {
        bytes32[] topics;
        bytes data;
        address emitter;
    }

    function recordLogs() external;

    function getRecordedLogs()
        external
        returns (Log[] memory);

    function warp(uint256 timestamp) external;

    function prank(address sender) external;
}

contract HashAnchorTest {

    Vm private constant vm = Vm(
        address(
            uint160(
                uint256(
                    keccak256("hevm cheat code")
                )
            )
        )
    );

    bytes32 private constant EVENT_SIGNATURE =
        keccak256("HashStored(bytes32,string,uint256)");

    HashAnchor private anchor;

    function setUp() public {

        anchor = new HashAnchor();

        vm.warp(1_800_000_000);
    }

    function assertHashStored(
        Vm.Log memory entry,
        bytes32 expectedHash,
        string memory expectedLabel,
        uint256 expectedTimestamp
    ) internal view {

        require(
            entry.emitter == address(anchor),
            "Unexpected event emitter"
        );

        require(
            entry.topics.length == 2,
            "Unexpected topic count"
        );

        require(
            entry.topics[0] == EVENT_SIGNATURE,
            "Invalid event signature"
        );

        require(
            entry.topics[1] == expectedHash,
            "Invalid indexed hash"
        );

        (
            string memory actualLabel,
            uint256 actualTimestamp
        ) = abi.decode(
            entry.data,
            (string, uint256)
        );

        require(
            keccak256(bytes(actualLabel)) ==
            keccak256(bytes(expectedLabel)),
            "Incorrect label"
        );

        require(
            actualTimestamp == expectedTimestamp,
            "Incorrect timestamp"
        );
    }

    function testStoresHashAndLabel() public {

        bytes32 digest = sha256(
            bytes("ethereum-analytics-result")
        );

        string memory label = "window-summary-10s";

        vm.recordLogs();

        anchor.storeHash(digest, label);

        Vm.Log[] memory logs =
            vm.getRecordedLogs();

        require(
            logs.length == 1,
            "Expected one event"
        );

        assertHashStored(
            logs[0],
            digest,
            label,
            block.timestamp
        );
    }

    function testUsesCurrentBlockTimestamp() public {

        uint256 expectedTimestamp = 1_800_000_500;

        vm.warp(expectedTimestamp);

        bytes32 digest = sha256(
            bytes("timestamp-test")
        );

        vm.recordLogs();

        anchor.storeHash(
            digest,
            "timestamp-test"
        );

        Vm.Log[] memory logs =
            vm.getRecordedLogs();

        require(
            logs.length == 1,
            "Expected one event"
        );

        assertHashStored(
            logs[0],
            digest,
            "timestamp-test",
            expectedTimestamp
        );
    }

    function testStoresMultipleHashes() public {

        bytes32 firstHash = sha256(
            bytes("first-result")
        );

        bytes32 secondHash = sha256(
            bytes("second-result")
        );

        vm.recordLogs();

        anchor.storeHash(
            firstHash,
            "result-1"
        );

        anchor.storeHash(
            secondHash,
            "result-2"
        );

        Vm.Log[] memory logs =
            vm.getRecordedLogs();

        require(
            logs.length == 2,
            "Expected two events"
        );

        assertHashStored(
            logs[0],
            firstHash,
            "result-1",
            block.timestamp
        );

        assertHashStored(
            logs[1],
            secondHash,
            "result-2",
            block.timestamp
        );
    }

    function testRepeatedHashIsRecorded() public {

        bytes32 digest = sha256(
            bytes("repeated-result")
        );

        vm.recordLogs();

        anchor.storeHash(
            digest,
            "result-1"
        );

        anchor.storeHash(
            digest,
            "result-1"
        );

        Vm.Log[] memory logs =
            vm.getRecordedLogs();

        require(
            logs.length == 2,
            "Expected two independent events"
        );

        assertHashStored(
            logs[0],
            digest,
            "result-1",
            block.timestamp
        );

        assertHashStored(
            logs[1],
            digest,
            "result-1",
            block.timestamp
        );
    }

    function testAllowsDifferentCaller() public {

        bytes32 digest = sha256(
            bytes("different-caller")
        );

        vm.recordLogs();

        vm.prank(address(0xBEEF));

        anchor.storeHash(
            digest,
            "external-caller"
        );

        Vm.Log[] memory logs =
            vm.getRecordedLogs();

        require(
            logs.length == 1,
            "Expected one event"
        );

        assertHashStored(
            logs[0],
            digest,
            "external-caller",
            block.timestamp
        );
    }

    function testFuzz_StoresAnyDigest(
        bytes32 digest
    ) public {

        vm.recordLogs();

        anchor.storeHash(
            digest,
            "fuzz-test"
        );

        Vm.Log[] memory logs =
            vm.getRecordedLogs();

        require(
            logs.length == 1,
            "Expected one event"
        );

        assertHashStored(
            logs[0],
            digest,
            "fuzz-test",
            block.timestamp
        );
    }
}