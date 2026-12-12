# Ethereum Streaming Pipeline

A reproducible Python-based data engineering pipeline for replaying historical Ethereum transactions from Parquet datasets into Apache Kafka at configurable message rates.

## Phase 1 — Historical Ethereum Transaction Streaming

### Project Overview

This project implements an executable historical transaction streaming pipeline using Python, Apache Kafka, and Parquet.

The pipeline reads chronologically ordered Ethereum transactions, serializes them into JSON messages, and publishes them to a Kafka topic using a configurable rate controller.

The implementation includes dataset profiling, data preparation, schema validation, transaction serialization, delivery tracking, replay metrics, and consumer-side verification.

### System Architecture

```text
Ethereum Parquet Dataset
          |
          v
    Parquet Reader
          |
          v
    Data Replayer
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

Kafka runs in a single-node KRaft configuration.

### Dataset

The source dataset contains 1,200,000 Ethereum transactions.

| Property | Value |
|---|---:|
| Source dataset size | 229.13 MiB |
| Processed dataset size | 71.03 MiB |
| Total transactions | 1,200,000 |
| Unique transaction hashes | 1,200,000 |
| Duplicate hashes | 0 |
| Missing recipient addresses | 698 |
| Ordering violations after preparation | 0 |

Historical timestamp range:

- First transaction: `2021-05-01 03:09:24`
- Last transaction: `2021-05-03 09:52:12`

The processed dataset is chronologically ordered and independently validated.

The raw and processed Parquet datasets are excluded from the public repository.

### Technology Stack

| Component | Version |
|---|---|
| Python | 3.14.0 |
| Apache Kafka | 4.4.0 |
| Docker Engine | 29.9.3 |
| Docker Compose | 5.7.1 |
| PyArrow | 26.0.1 |
| DuckDB | 2.0.1 |
| confluent-kafka | 2.16.2 |

### Repository Structure

```text
ethereum-streaming-pipeline/
│
├── producer/
│   ├── schema.py
│   ├── serializer.py
│   ├── kafka_producer.py
│   ├── rate_controller.py
│   ├── metrics.py
│   └── replayer.py
│
├── scripts/
│   ├── inspect_dataset.py
│   ├── prepare_dataset.py
│   ├── validate_dataset.py
│   └── verify_kafka_messages.py
│
├── tests/
│
├── data/
│   ├── raw/
│   └── processed/
│
├── outputs/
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
└── README.md
```

### Installation

Clone the repository:

```powershell
git clone https://github.com/AlirezaMP2003/ethereum-streaming-pipeline.git

cd ethereum-streaming-pipeline
```

Create and activate a virtual environment:

```powershell
python -m venv .venv

.\.venv\Scripts\Activate.ps1
```

Install dependencies:

```powershell
python -m pip install --upgrade pip

python -m pip install -r requirements.txt
```

Place the authorized Parquet dataset in the expected data directory:

```text
data/raw/ethereum_1.2M.parquet
```

The processed dataset is expected at:

```text
data/processed/ethereum_sorted.parquet
```

### Start Kafka

Start the Kafka broker:

```powershell
docker compose up -d broker
```

Check its status:

```powershell
docker compose ps
```

Create the Kafka topic:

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

### Run Automated Tests

Execute the complete test suite:

```powershell
python -m unittest discover -s tests -v
```

Phase 1 test result: 38 tests passed.

### Run Data Replayer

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

The replayer records delivery statistics, execution duration, throughput, payload size, and delivery failures.

### Verify Kafka Messages

Capture the current topic offset before starting a replay:

```powershell
$raw = docker exec ethereum-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic raw-tx-stream --time -1

$startOffset = [int](($raw -split ":")[-1])
```

After the replay, verify the expected messages:

```powershell
python -m scripts.verify_kafka_messages `
  --offset $startOffset `
  --count 10000 `
  --timeout 180
```

The verification process checks JSON validity, required fields, value representation, sequential Kafka offsets, and chronological event timestamp ordering.

### Benchmark Results

| Target Rate (msg/s) | Delivered | Duration (s) | Actual Rate (msg/s) | Deviation (%) |
|---:|---:|---:|---:|---:|
| 100 | 10,000 | 105.011866 | 95.2273 | -4.7727 |
| 500 | 10,000 | 25.285974 | 395.4762 | -20.9048 |

Both experiments completed with zero delivery failures.

The measured throughput was below the requested target rates. These results represent the performance of the local experimental environment.

### Data Contract

Each serialized transaction message contains:

- `hash`
- `block_number`
- `block_timestamp`
- `from_address`
- `to_address`
- `value`
- `gas`
- `gas_price`
- `ingestion_time`

The original historical block timestamp is preserved.

The ingestion timestamp is generated in UTC during replay.

The transaction value is serialized as a decimal string to avoid additional floating-point conversion during JSON serialization.

**Precision limitation:** The original dataset stores transaction values as `float64`. Consequently, precision already lost in the source dataset cannot be recovered by the serializer.

### Output Artifacts

Generated results are stored in the `outputs/` directory:

- Dataset profiling reports
- Dataset validation reports
- Replay metrics in JSON format
- Consumer verification evidence
- Benchmark summary in JSON and CSV formats

### Limitations

- The experiment uses one Kafka broker and one partition.
- The deployment is intended for an educational streaming experiment, not a production distributed environment.
- The source dataset stores transaction values as `float64`, limiting recoverable numerical precision.
- Actual throughput depends on local hardware, Docker resource allocation, and operating system scheduling.
- The benchmark results should not be interpreted as the maximum capacity of Apache Kafka.

### Project Status

**Phase 1 — Completed**

Completed milestones:

- Milestone 01: Environment and repository setup
- Milestone 02: Dataset profiling and preparation
- Milestone 03: Kafka infrastructure and transaction producer
- Milestone 04: Configurable historical data replayer, metrics, and benchmarking

Final Git tag: `milestone-04`

Repository: https://github.com/AlirezaMP2003/ethereum-streaming-pipeline
