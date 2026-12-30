// SPDX-License-Identifier: MIT

pragma solidity 0.8.28;

/// @title HashAnchor
/// @notice Anchors analytical result hashes on an Ethereum blockchain.
/// @dev Original analytical data remains off-chain.
contract HashAnchor {

    event HashStored(
        bytes32 indexed hash,
        string label,
        uint256 timestamp
    );

    /// @notice Records an analytical result hash.
    /// @param hash SHA-256 digest of the canonical JSON payload.
    /// @param label Identifier associated with the analytical result.
    function storeHash(
        bytes32 hash,
        string calldata label
    ) external {

        emit HashStored(
            hash,
            label,
            block.timestamp
        );
    }
}