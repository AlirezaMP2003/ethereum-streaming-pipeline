# Ethereum Streaming Pipeline — Phase 1 Report

## 1. Project Objective

The objective of Phase 1 is to implement an executable
historical transaction streaming pipeline.

The pipeline reads Ethereum transactions from a Parquet
dataset, converts each transaction into a JSON message,
and publishes the messages to Apache Kafka at a
configurable target rate.

## 2. Dataset Description

The dataset contains 1,200,000 Ethereum transactions.

Source dataset size: 229.13 MiB

Processed dataset size: 71.03 MiB

Historical timestamp range:

- First: 2021-05-01 03:09:24
- Last: 2021-05-03 09:52:12

The processed dataset was chronologically sorted and
validated.

The final ordering validation reported zero ordering
violations.

The source dataset contained 698 records with missing
recipient addresses. These records are represented
using JSON null because a missing recipient is allowed
by the project data contract.

## 3. System Architecture

The implementation consists of:

1. Parquet Reader
2. Python Data Replayer
3. Transaction Serializer
4. Rate Controller
5. Kafka Producer
6. Kafka Broker
7. Kafka Consumer

Kafka runs in a single-node KRaft configuration.

The topic is raw-tx-stream with one partition and
replication factor one.

## 4. Data Contract

Each JSON message contains the following fields:

- hash
- block_number
- block_timestamp
- from_address
- to_address
- value
- gas
- gas_price
- ingestion_time

The historical block timestamp is preserved from
the source dataset.

The ingestion timestamp is generated in UTC during
the replay process.

The transaction value is represented as a decimal
string in JSON to avoid additional floating-point
conversion during serialization.

The source dataset stores value as float64.
Consequently, any precision loss already present in
the source cannot be reconstructed by this pipeline.

## 5. Benchmark Results

| Target Rate (msg/s) | Delivered | Duration (s) | Actual Rate (msg/s) | Deviation (%) |
|---:|---:|---:|---:|---:|
| 100 | TO_BE_FILLED | TO_BE_FILLED | TO_BE_FILLED | TO_BE_FILLED |
| 500 | TO_BE_FILLED | TO_BE_FILLED | TO_BE_FILLED | TO_BE_FILLED |

All values must be replaced with measurements
from benchmark_summary.json.

Each benchmark must demonstrate at least 10,000
successfully delivered transactions.

## 6. Consumer Verification

The Kafka Consumer verification script checks:

- JSON validity
- Required field presence
- Wei value string representation
- Sequential Kafka offsets
- Chronological event timestamp ordering

Consumer evidence files are stored in outputs/.

## 7. Software and Environment

- Python 3.14.0
- Apache Kafka 4.4.0
- Docker Engine 29.9.3
- Docker Compose 5.7.1
- PyArrow 26.0.1
- DuckDB 2.0.1
- confluent-kafka 2.16.2

Docker Desktop environment:

- 12 CPUs
- 7.618 GiB available memory

## 8. Limitations

The experiment uses one Kafka broker and one partition.
Therefore, the results do not represent a distributed
production Kafka deployment.

The source dataset uses float64 for transaction value.
The pipeline preserves the numeric value available in
the source, but cannot reconstruct precision that
was lost before ingestion.

The benchmark results depend on local hardware,
Docker resource allocation, and system load.

## 9. Conclusion

Phase 1 demonstrates an executable pipeline for
replaying historical Ethereum transactions into Kafka.

The implementation supports configurable message rates,
batch-based Parquet reading, JSON serialization,
delivery tracking, and consumer-side verification.
