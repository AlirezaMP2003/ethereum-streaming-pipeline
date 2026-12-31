# Ethereum Streaming Pipeline

A reproducible Python-based data engineering pipeline for replaying historical Ethereum transactions from Parquet datasets into Apache Kafka at configurable message rates.

## Phase 1 — Historical Ethereum Transaction Streaming

### 1. Project Overview

This project implements an executable historical Ethereum transaction streaming pipeline using Python, Apache Kafka, and Parquet.

The pipeline reads transactions from a chronologically ordered Parquet dataset, converts them into JSON messages, and publishes them to a Kafka topic using a configurable rate controller.

The implementation includes:

- Dataset profiling and quality assessment
- Chronological dataset preparation
- Kafka infrastructure deployment
- Transaction schema validation
- JSON serialization
- Configurable message rate control
- Historical transaction replay
- Delivery metrics and performance benchmarking
- Consumer-side message verification

### 2. System Architecture

```text
Ethereum Parquet Dataset
          |
          v
     Parquet Reader
          |
          v
    Historical Replayer
          |
          +------> Rate Controller
          |
          v
  Transaction Serializer
          |
          v
     Kafka Producer
          |
          v
     Kafka Broker
          |
          v
     raw-tx-stream
          |
          v
     Kafka Consumer
          |
          v
  Consumer Verification
```

Kafka operates in a single-node KRaft configuration.

### 3. Dataset Overview

The source dataset contains 1,200,000 Ethereum transactions.

| Property | Value |
|---|---:|
| Total records | 1,200,000 |
| Unique transaction hashes | 1,200,000 |
| Duplicate hashes | 0 |
| Source file size | 229.13 MiB |
| Processed file size | 71.03 MiB |
| Missing recipient addresses | 698 |
| Ordering violations after preparation | 0 |

Historical timestamp range:

- First transaction: `2021-05-01 03:09:24`
- Last transaction: `2021-05-03 09:52:12`

The processed dataset is chronologically ordered and independently validated.

The 698 records with missing recipient addresses were retained and represented as JSON `null`.

### 4. Technology Stack

| Component | Version |
|---|---|
| Python | 3.14.0 |
| Apache Kafka | 4.4.0 |
| Docker Engine | 29.9.3 |
| Docker Compose | 5.7.1 |
| PyArrow | 26.0.1 |
| DuckDB | 2.0.1 |
| confluent-kafka | 2.16.2 |

### 5. Repository Structure

```text
ethereum-streaming-pipeline/
│
├── producer/
│   ├── __init__.py
│   ├── schema.py
│   ├── serializer.py
│   ├── kafka_producer.py
│   ├── rate_controller.py
│   ├── metrics.py
│   └── replayer.py
│
├── scripts/
│   ├── analyze_recipients.py
│   ├── inspect_dataset.py
│   ├── investigate_anomalies.py
│   ├── prepare_dataset.py
│   ├── validate_dataset.py
│   ├── verify_kafka_messages.py
│   ├── summarize_benchmarks.py
│   ├── kafka_producer_smoke.py
│   ├── kafka_consumer_smoke.py
│   ├── send_one_real_transaction.py
│   └── test_real_record_serialization.py
│
├── tests/
│   ├── test_metrics.py
│   ├── test_rate_controller.py
│   ├── test_replayer.py
│   ├── test_schema.py
│   ├── test_serializer.py
│   └── test_validate_dataset.py
│
├── data/
│   ├── raw/
│   └── processed/
│
├── outputs/
│   ├── dataset_profile.json
│   ├── dataset_validation.json
│   ├── benchmark_summary.json
│   ├── benchmark_summary.csv
│   ├── replay_metrics_*.json
│   └── consumer_evidence_*.json
│
├── reports/
│   ├── DATA_QUALITY.md
│   └── PHASE1_REPORT.md
│
├── compose.yaml
├── requirements.txt
├── .gitignore
└── README.md
```

### 6. Installation

Clone the repository:

```powershell
git clone https://github.com/AlirezaMP2003/ethereum-streaming-pipeline.git

cd ethereum-streaming-pipeline
```

Create a virtual environment:

```powershell
python -m venv .venv

.\.venv\Scripts\Activate.ps1
```

Install dependencies:

```powershell
python -m pip install -r requirements.txt
```

Place the authorized source dataset at:

```text
data/raw/ethereum_1.2M.parquet
```

### 7. Dataset Preparation

Inspect the source dataset:

```powershell
python .\scripts\inspect_dataset.py
```

Investigate identified anomalies:

```powershell
python .\scripts\investigate_anomalies.py
```

Prepare the chronologically sorted dataset:

```powershell
python .\scripts\prepare_dataset.py
```

Validate the processed dataset:

```powershell
python .\scripts\validate_dataset.py
```

The processed dataset is expected at:

```text
data/processed/ethereum_sorted.parquet
```

### 8. Start Kafka Infrastructure

Start the Kafka broker:

```powershell
docker compose up -d broker
```

Check the broker status:

```powershell
docker compose ps
```

Create the topic:

```powershell
docker exec ethereum-kafka `
  /opt/kafka/bin/kafka-topics.sh `
  --create `
  --if-not-exists `
  --topic raw-tx-stream `
  --bootstrap-server localhost:9092 `
  --partitions 1 `
  --replication-factor 1
```

### 9. Run Automated Tests

Execute the complete test suite:

```powershell
python -m unittest discover -s tests -v
```

Final Phase 1 test results:

- Total tests: 38
- Passed: 38
- Failed: 0

### 10. Run Historical Data Replayer

Replay 10,000 transactions at a target rate of 100 messages per second:

```powershell
python -m producer.replayer `
  --rate 100 `
  --limit 10000
```

Replay 10,000 transactions at a target rate of 500 messages per second:

```powershell
python -m producer.replayer `
  --rate 500 `
  --limit 10000
```

The replayer generates execution metrics, including delivery statistics, throughput, duration, payload size, and rate deviation.

### 11. Consumer Verification

Capture the starting Kafka offset before each replay:

```powershell
$raw = docker exec ethereum-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic raw-tx-stream --time -1

$startOffset = [int](($raw -split ":")[-1])
```

After the replay completes:

```powershell
python -m scripts.verify_kafka_messages `
  --offset $startOffset `
  --count 10000 `
  --timeout 180
```

The verification process checks:

- JSON message validity
- Required field presence
- Transaction value string representation
- Sequential Kafka offsets
- Chronological event timestamp ordering

### 12. Benchmark Results

Two benchmark experiments were conducted using 10,000 transactions per experiment.

| Metric | Target 100 msg/s | Target 500 msg/s |
|---|---:|---:|
| Messages delivered | 10,000 | 10,000 |
| Duration (s) | 105.011866 | 25.285974 |
| Actual throughput (msg/s) | 95.2273 | 395.4762 |
| Rate deviation (%) | -4.7727 | -20.9048 |
| Delivery failures | 0 | 0 |
| Delivery success (%) | 100 | 100 |

Both experiments completed successfully without recorded delivery failures.

Actual throughput was lower than the requested target rates.

### 13. Data Contract

Each serialized transaction message contains:

| Field | Description | JSON Representation |
|---|---|---|
| hash | Transaction hash | String |
| block_number | Ethereum block number | Integer |
| block_timestamp | Historical event timestamp | ISO 8601 string |
| from_address | Sender address | String |
| to_address | Recipient address | String or null |
| value | Transaction value in Wei | Decimal string |
| gas | Gas limit | Integer |
| gas_price | Gas price | Integer |
| ingestion_time | UTC ingestion timestamp | ISO 8601 string |

The original historical block timestamp is preserved.

The ingestion timestamp is generated during replay and normalized to UTC.

The transaction value is converted to a decimal string to prevent additional floating-point conversion during JSON serialization.

**Numerical precision limitation:** The source dataset stores transaction values as `float64`. Therefore, the serializer cannot reconstruct precision information that may already have been lost in the source data.

### 14. Output Artifacts

The `outputs/` directory contains:

- Dataset profiling reports
- Dataset validation reports
- Replay metrics in JSON format
- Consumer verification evidence
- Benchmark summaries in JSON and CSV formats

The `reports/` directory contains:

- `DATA_QUALITY.md`
- `PHASE1_REPORT.md`

### 15. Limitations

- The experiment uses one Kafka broker and one partition.
- The deployment is intended for educational and experimental purposes, not production-scale distributed streaming.
- The original dataset uses `float64` for transaction values, limiting recoverable numerical precision.
- Actual throughput depends on hardware resources, Docker configuration, producer overhead, and operating system scheduling.
- The benchmark results do not represent the maximum theoretical capacity of Apache Kafka.

### 16. Project Status

**Phase 1 — Completed**

| Milestone | Description | Status |
|---|---|---|
| Milestone 01 | Environment and Repository Setup | Completed |
| Milestone 02 | Dataset Profiling and Preparation | Completed |
| Milestone 03 | Kafka Infrastructure and Transaction Producer | Completed |
| Milestone 04 | Historical Data Replayer and Benchmarking | Completed |

Final Git tag: `milestone-04`

GitHub Repository:

https://github.com/AlirezaMP2003/ethereum-streaming-pipeline



## Phase 2 — Streaming Analytics

Phase 2 extends the historical Ethereum transaction
pipeline with Apache Spark Structured Streaming and
local blockchain-based integrity verification.

### Infrastructure

The infrastructure includes:

- Apache Kafka 4.4.0
- Apache Spark 3.5.10
- Containerized Python Data Replayer
- Spark Kafka Connector 3.5.10
- Persistent Kafka storage and dependency caching

### Start Kafka

```powershell
docker compose up -d broker
```

### Build the Data Replayer

```powershell
docker compose build replayer
```

### Run the Containerized Tests

```powershell
docker compose run --rm --no-deps --entrypoint python replayer -m unittest discover -s tests -v
```

### Validate the Spark Environment

```powershell
docker compose run --rm --no-deps spark
```

### Spark Integration

Spark connects to Kafka using the internal Docker
network endpoint `broker:19092`.

The `analysis-results` topic is reserved for finalized
streaming analytics.

Detailed infrastructure configuration and validation
results are documented in
[PHASE2_INFRASTRUCTURE.md](reports/PHASE2_INFRASTRUCTURE.md).

### Development Status

- [x] Containerized Data Replayer
- [x] Apache Spark runtime
- [x] Spark Kafka source and sink integration
- [ ] Event-time processing and watermarking
- [ ] Streaming analytical queries
- [ ] Persistent Checkpointing
- [ ] Local blockchain integration
- [ ] Performance evaluation

### Structured Streaming Processing

The streaming processing layer supports:

- Explicit transaction schema and data validation
- Event-time tumbling windows of 10, 30, and 60 seconds
- Configurable watermark delay
- Decimal-based financial aggregations
- Persistent Spark checkpoints
- Kafka analytics output
- Deterministic result identifiers

Validated experiments include:

- Processing 10,000 historical transactions
- Independent aggregation verification
- Checkpoint recovery
- Late-arriving event handling
- Kafka output verification

Detailed results are available in
[PHASE2_STREAMING.md](reports/PHASE2_STREAMING.md).

### Advanced Ethereum Analytics

The advanced streaming pipeline produces unified
JSON results containing:

- Transaction statistics
- Wei value aggregations
- Gas-price statistics
- Top sender and recipient addresses
- Statistical anomaly detection

Run the main analytics experiment:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_advanced_experiment.ps1
```

The validated main experiment processed 50,000
transactions using 10-, 30-, and 60-second windows
and produced 350 valid analytics results.

Export validated results:

```powershell
python -m scripts.export_analysis_results
```

See [PHASE2_ANALYTICS.md](reports/PHASE2_ANALYTICS.md)
for detailed methodology, results, and limitations.

## Phase 2 — Blockchain Integrity

The project provides a blockchain-based integrity layer
for validated Ethereum streaming analytics.

### Features

- Solidity HashAnchor smart contract
- Local Anvil blockchain
- Containerized Web3.py client
- Deterministic JSON serialization
- SHA-256 hash anchoring
- Transaction receipt and event verification
- Gas consumption and confirmation metrics
- Tampering detection
- Blockchain persistence verification

### Compile and Test the Contract

```powershell
$blockchainPath = (Resolve-Path .\blockchain).Path

docker run --rm `
    --entrypoint forge `
    --mount "type=bind,source=$blockchainPath,target=/workspace" `
    --workdir /workspace `
    ghcr.io/foundry-rs/foundry:v1.7.1 `
    test -vv
```

### Start Anvil

```powershell
docker compose up -d --wait anvil
docker compose build blockchain-client
```

### Deploy the Smart Contract

```powershell
docker compose run --rm blockchain-client `
    -m blockchain.deploy_contract
```

### Validate and Anchor Analytical Results

The validated analytical JSONL export and its manifest
must first be generated using the analytics export workflow.

```powershell
docker compose run --rm blockchain-client `
    -m blockchain.anchor_results --dry-run

docker compose run --rm blockchain-client `
    -m blockchain.anchor_results
```

Deployment and anchoring commands must not be repeated
on a completed run without inspecting the existing
deployment and anchoring reports.

### Verify Blockchain Integrity

```powershell
docker compose run --rm blockchain-client `
    -m blockchain.verify_integrity `
    --stage before-restart
```

### Verify Persistence

```powershell
docker compose stop anvil

docker compose up -d --wait anvil

docker compose run --rm blockchain-client `
    -m blockchain.verify_integrity `
    --stage after-restart
```

### Experimental Results

| Metric | Result |
|---|---:|
| Anchored analytical results | 350 |
| Successful anchoring transactions | 350 |
| Anchoring duration (s) | 9.101198 |
| Anchoring throughput (tx/s) | 38.4565 |
| Mean confirmation duration (ms) | 23.043 |
| Tampering detection | Passed |
| Persistence verification | Passed |

Detailed documentation:

[Phase 2 Blockchain Report](reports/PHASE2_BLOCKCHAIN.md)

These measurements represent a local Anvil development
environment, not Ethereum mainnet performance.

## Phase 2 — Performance Evaluation and Fault Tolerance

The pipeline was evaluated using five concurrent streaming benchmarks
with configurable replay rates and event-time window sizes.

### Performance Results

| Target Rate (msg/s) | Actual Producer Rate | Spark Throughput | Mean Latency (s) |
|---:|---:|---:|---:|
| 100 | 97.56 | 161.68 | 30.46 |
| 500 | 452.47 | 407.86 | 18.45 |
| 1000 | 808.26 | 383.10 | 23.25 |

All normal benchmark runs completed without missing inputs,
duplicate results, missing finalized windows, or watermark drops.

![Streaming performance](outputs/phase2/evidence/performance/rate_throughput.svg)

### Fault Recovery

A controlled SIGKILL experiment interrupted Spark after publishing
a micro-batch to Kafka but before committing its checkpoint.

- Source transactions: 10,000
- Previously committed transactions: 4,000
- Transactions processed during recovery: 6,000
- Raw analytical results: 39
- Duplicate results: 4
- Unique validated results: 35
- Missing input records: 0
- Missing finalized windows: 0
- Independent validation mismatches: 0

![Fault recovery](outputs/phase2/evidence/performance/fault_recovery.svg)

### Run Performance Benchmarks

```powershell
.\scripts\run_performance_experiment.ps1 -Rate 100 -WindowSeconds 10
.\scripts\run_performance_experiment.ps1 -Rate 500 -WindowSeconds 10
.\scripts\run_performance_experiment.ps1 -Rate 1000 -WindowSeconds 10

.\scripts\run_performance_experiment.ps1 -Rate 500 -WindowSeconds 30
.\scripts\run_performance_experiment.ps1 -Rate 500 -WindowSeconds 60

python -m scripts.measure_performance
```

### Run Fault Recovery Experiment

```powershell
python -m scripts.run_fault_tolerance_experiment --baseline-run-id <baseline-run-id>
```

Replace `<baseline-run-id>` with the run ID of a validated
500 messages/s, 10-second benchmark.

### Documentation

- [Performance evaluation report](reports/PHASE2_PERFORMANCE.md)
- [Benchmark metrics](outputs/phase2/evidence/performance/performance_metrics.csv)
- [Performance and recovery evidence](outputs/phase2/evidence/performance/)
