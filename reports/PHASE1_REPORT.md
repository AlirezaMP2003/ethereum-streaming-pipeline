# Ethereum Streaming Pipeline — Phase 1 Technical Report

## 1. Project Objective

The objective of Phase 1 is to design and implement an executable historical Ethereum transaction streaming pipeline.

The system reads historical Ethereum transactions from a Parquet dataset, serializes each transaction into a JSON message, and publishes the messages to Apache Kafka at configurable target rates.

The phase focuses on dataset quality assessment, chronological data preparation, Kafka infrastructure deployment, transaction serialization, rate-controlled replay, delivery monitoring, and consumer-side verification.

## 2. Dataset Description and Preparation

### 2.1 Dataset Overview

The source dataset contains 1,200,000 Ethereum transactions stored in Parquet format.

| Property | Value |
|---|---:|
| Total records | 1,200,000 |
| Unique transaction hashes | 1,200,000 |
| Duplicate hashes | 0 |
| Source file size | 229.13 MiB |
| Processed file size | 71.03 MiB |
| Number of columns | 9 |

The historical timestamp range is:

- First timestamp: 2021-05-01 03:09:24
- Last timestamp: 2021-05-03 09:52:12

### 2.2 Data Quality Assessment

The initial profiling process identified several data quality characteristics.

The source dataset contained:

- 698 records with missing recipient addresses.
- Six ordering anomalies involving block number, timestamp, and transaction ordering.
- No duplicate transaction hashes.
- No negative transaction values in the profiling results.

The 698 records with missing recipient addresses were identified as contract creation transactions and retained rather than discarded.

Missing recipient addresses are represented as JSON null in the serialized message.

### 2.3 Dataset Preparation

DuckDB was used to sort the source transactions chronologically and generate the processed Parquet dataset.

The preparation process preserved all 1,200,000 records.

The resulting dataset was independently validated.

Validation results:

| Validation Check | Result |
|---|---|
| Expected row count | 1,200,000 |
| Processed row count | 1,200,000 |
| Column count | 9 |
| Schema validation | Passed |
| Data type validation | Passed |
| Row count validation | Passed |
| Ordering violations | 0 |
| Null ordering keys | 0 |
| Overall validation | Passed |

The final sorting keys were:

1. block_timestamp
2. block_number
3. transaction_index
4. hash

The processed dataset was reduced from 229.13 MiB to 71.03 MiB.

## 3. System Architecture

The implemented streaming pipeline consists of the following components:

1. Parquet Reader
2. Historical Data Replayer
3. Transaction Serializer
4. Rate Controller
5. Kafka Producer
6. Apache Kafka Broker
7. Kafka Consumer
8. Consumer Verification Module

### 3.1 Kafka Infrastructure

Apache Kafka was deployed using Docker Compose.

The broker operates in a single-node KRaft configuration.

Topic configuration:

| Property | Value |
|---|---|
| Topic | raw-tx-stream |
| Partitions | 1 |
| Replication Factor | 1 |
| Broker Nodes | 1 |

The Kafka broker health check and Python producer-consumer connectivity tests were successfully completed.

### 3.2 Transaction Replay

The Python Data Replayer reads transactions from the prepared Parquet dataset in batches.

Each valid transaction is serialized and submitted to Kafka through the configured producer.

The Rate Controller schedules message publication according to the requested target rate.

The replayer also tracks:

- Number of source records scanned
- Number of messages attempted
- Number of successfully delivered messages
- Delivery failures
- Pending deliveries
- Skipped records
- Total and average payload size
- Execution duration
- Actual throughput
- Rate deviation

## 4. Transaction Data Contract

Each transaction message contains the following fields:

| Field | Description |
|---|---|
| hash | Transaction hash |
| block_number | Ethereum block number |
| block_timestamp | Original historical timestamp |
| from_address | Sender address |
| to_address | Recipient address |
| value | Transaction value serialized as a decimal string |
| gas | Gas limit |
| gas_price | Gas price |
| ingestion_time | UTC timestamp generated during replay |

### 4.1 Historical Timestamp Preservation

The original block timestamp is preserved during serialization.

A separate ingestion timestamp is generated in UTC when the transaction enters the streaming pipeline.

This distinction allows historical event time to be separated from processing time.

### 4.2 Wei Representation and Numerical Precision

The transaction value is represented as a decimal string in JSON.

This prevents additional floating-point conversion during JSON serialization.

However, the original Parquet dataset stores the transaction value using float64.

Therefore, the serializer preserves the numeric value available in the source dataset but cannot reconstruct precision that may already have been lost before the replay process.

This limitation is explicitly acknowledged in the implementation.

## 5. Benchmark Methodology

Two benchmark experiments were conducted using the same prepared dataset and a fixed replay limit of 10,000 transactions.

The target rates were:

- 100 messages per second
- 500 messages per second

For each experiment, the following metrics were recorded:

- Number of delivered messages
- Execution duration
- Actual throughput
- Rate deviation
- Delivery failures

The Kafka Consumer verification procedure was executed separately for each benchmark to confirm successful message consumption and chronological ordering.

## 6. Benchmark Results

Two benchmark experiments were conducted using the Ethereum historical transaction dataset.

Each experiment successfully delivered 10,000 transactions to the Kafka topic `raw-tx-stream`.

| Target Rate (msg/s) | Delivered Messages | Duration (s) | Actual Rate (msg/s) | Deviation (%) | Delivery Failures |
|---:|---:|---:|---:|---:|---:|
| 100 | 10,000 | 105.011866 | 95.2273 | -4.7727 | 0 |
| 500 | 10,000 | 25.285974 | 395.4762 | -20.9048 | 0 |

### Benchmark Analysis

At the target rate of 100 messages per second, the pipeline achieved an actual throughput of approximately 95.23 messages per second, corresponding to a deviation of -4.77%.

At the target rate of 500 messages per second, the measured throughput was approximately 395.48 messages per second, corresponding to a deviation of -20.90%.

Both experiments successfully delivered all 10,000 requested messages without delivery failures.

The difference between target and actual throughput can be attributed to processing overhead, message serialization, producer delivery handling, and the limitations of the local execution environment.

The results demonstrate that the pipeline supports configurable replay rates and successfully handles both benchmark workloads.

The detailed benchmark metrics and consumer verification evidence are stored in the `outputs/` directory.

### 6.1 Measured Performance

| Metric | Experiment 1 | Experiment 2 |
|---|---:|---:|
| Target rate (msg/s) | 100 | 500 |
| Messages attempted | 10,000 | 10,000 |
| Messages delivered | 10,000 | 10,000 |
| Delivery failures | 0 | 0 |
| Execution duration (s) | 105.011866 | 25.285974 |
| Actual throughput (msg/s) | 95.2273 | 395.4762 |
| Rate deviation (%) | -4.7727 | -20.9048 |
| Delivery success (%) | 100 | 100 |

### 6.2 Performance Analysis

In the first experiment, the system achieved an actual throughput of 95.2273 messages per second against a target of 100 messages per second.

The deviation from the target was approximately 4.77%.

In the second experiment, the measured throughput was 395.4762 messages per second against a target of 500 messages per second.

The deviation was approximately 20.90%.

Both experiments successfully delivered all 10,000 transactions without recorded delivery failures.

The measured throughput was lower than the requested target in both experiments.

Possible contributors include local resource constraints, Docker resource allocation, producer overhead, and operating system scheduling.

These factors were not independently isolated in the experiments; therefore, their individual contributions cannot be quantified from the available measurements.

The results demonstrate successful configurable-rate replay and delivery tracking, while also showing that the achieved throughput does not exactly match the requested rate.

## 7. Consumer-Side Verification

A separate Kafka Consumer verification procedure was used to validate the messages produced by the replay process.

The verification checks included:

- JSON message validity
- Required field presence
- Transaction value string representation
- Sequential Kafka offsets
- Chronological event timestamp ordering

### 7.1 Experiment 1: Target Rate 100 msg/s

| Verification Property | Result |
|---|---|
| Starting offset | 23 |
| Last offset | 10022 |
| Messages consumed | 10,000 |
| Schema validation | Passed |
| Chronological ordering | Passed |

### 7.2 Experiment 2: Target Rate 500 msg/s

| Verification Property | Result |
|---|---|
| Starting offset | 10023 |
| Last offset | 20022 |
| Messages consumed | 10,000 |
| Schema validation | Passed |
| Chronological ordering | Passed |

Both consumer verification runs completed successfully.

The corresponding evidence files are:

- `consumer_evidence_23_10000.json`
- `consumer_evidence_10023_10000.json`

The replay metrics and consumer verification evidence are retained in the project's `outputs/` directory.

## 8. Software Testing

Automated unit tests were implemented for the main components of the project.

The test suite covers:

- Dataset validation
- Transaction schema
- JSON serialization
- Rate controller
- Replay metrics
- Historical data replayer

Final test execution:

| Result | Count |
|---|---:|
| Tests executed | 38 |
| Passed | 38 |
| Failed | 0 |

Command:

```powershell
python -m unittest discover -s tests -v
```

All 38 tests passed.

## 9. Software and Experimental Environment

The project was developed and tested using the following environment:

| Component | Version |
|---|---|
| Operating System | Windows |
| Python | 3.14.0 |
| Apache Kafka | 4.4.0 |
| Docker Engine | 29.9.3 |
| Docker Compose | 5.7.1 |
| PyArrow | 26.0.1 |
| DuckDB | 2.0.1 |
| confluent-kafka | 2.16.2 |

Docker Desktop environment:

- 12 CPUs
- 7.618 GiB available memory

## 10. Limitations

The experiment uses a single Kafka broker and one partition. Therefore, the benchmark results do not represent a distributed production Kafka deployment.

The source dataset stores transaction values using the float64 data type. Although the pipeline serializes transaction values as decimal strings to avoid additional floating-point conversions during JSON serialization, precision information already lost in the source dataset cannot be reconstructed. Therefore, exact recovery of the original Wei values cannot be guaranteed.

The benchmark results depend on local hardware resources, Docker resource allocation, and system load. Consequently, actual throughput may vary across different execution environments.

### 10.1 Single-Broker Configuration

The experiments use one Kafka broker and one partition.

Consequently, the measured throughput does not represent a distributed Kafka cluster with multiple brokers and partitions.

### 10.2 Source Numerical Precision

The source dataset stores transaction values as float64.

Although the serializer represents the available value as a decimal string, it cannot recover precision already lost in the original dataset.

### 10.3 Local Execution Environment

The measured throughput depends on the local execution environment, Docker resource allocation, operating system scheduling, and producer configuration.

The experiments do not establish the maximum theoretical capacity of Kafka.

### 10.4 Benchmark Scope

Each target rate was evaluated using 10,000 transactions.

The results represent the observed behavior of the implemented pipeline under these experimental conditions and should not be generalized to larger distributed deployments without further testing.

## 11. Conclusion

Phase 1 successfully implemented an executable historical Ethereum transaction streaming pipeline.

The system reads chronologically prepared transactions from Parquet, serializes them into JSON messages, and publishes them to Apache Kafka using a configurable rate controller.

The dataset preparation and independent validation procedures confirmed the preservation of all 1,200,000 records and eliminated the identified ordering violations.

The two benchmark experiments each delivered 10,000 messages without delivery failures.

Consumer-side verification confirmed message schema validity and chronological event ordering in both experiments.

Furthermore, all 38 automated tests passed.

The completed implementation establishes the technical foundation for subsequent development phases involving large-scale data streaming and analytics.

## 12. Project Milestones

| Milestone | Description | Status |
|---|---|---|
| Milestone 01 | Environment and Repository Setup | Completed |
| Milestone 02 | Dataset Profiling and Preparation | Completed |
| Milestone 03 | Kafka Infrastructure and Transaction Producer | Completed |
| Milestone 04 | Historical Data Replayer and Benchmarking | Completed |

Final Git tag: `milestone-04`

GitHub Repository:

https://github.com/AlirezaMP2003/ethereum-streaming-pipeline
