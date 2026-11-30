@'
# Ethereum Streaming Pipeline

A reproducible data engineering pipeline for replaying historical
Ethereum transactions into Apache Kafka.


## Phase 1 — Ethereum Transaction Streaming

### Project Overview

This project implements a historical Ethereum transaction
replay pipeline using Apache Kafka and Python.

The pipeline reads transactions from a Parquet dataset,
serializes them into JSON messages, and publishes them
to a Kafka topic at a configurable target rate.

### Architecture

Parquet Dataset
      |
      v
Python Data Replayer
      |
      v
Transaction Serializer
      |
      v
Rate Controller
      |
      v
Kafka Producer
      |
      v
raw-tx-stream
      |
      v
Kafka Consumer

### Environment

- Python: 3.14.0
- Apache Kafka: 4.4.0
- Docker Engine: 29.9.3
- Docker Compose: 5.7.1
- PyArrow: 26.0.1
- DuckDB: 2.0.1
- confluent-kafka: 2.16.2

### Installation

Create and activate a virtual environment:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Install dependencies:

```powershell
python -m pip install -r requirements.txt
```

### Start Kafka

```powershell
docker compose up -d broker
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

### Run Data Replayer

Replay 10,000 transactions at 100 messages per second:

```powershell
python -m producer.replayer `
  --rate 100 `
  --limit 10000
```

Replay 10,000 transactions at 500 messages per second:

```powershell
python -m producer.replayer `
  --rate 500 `
  --limit 10000
```

### Verify Kafka Messages

The verification script accepts a starting offset
and the expected number of messages.

Example:

```powershell
python -m scripts.verify_kafka_messages `
  --offset 3 `
  --count 20
```

Replace the offset with the actual starting offset
of the corresponding replay run.

### Benchmark Summary

Generate the benchmark summary:

```powershell
python -m scripts.summarize_benchmarks
```

Results are stored in:

- outputs/replay_metrics_*.json
- outputs/consumer_evidence_*.json
- outputs/benchmark_summary.json
- outputs/benchmark_summary.csv

### Data Contract

Each transaction message contains:

- hash
- block_number
- block_timestamp
- from_address
- to_address
- value
- gas
- gas_price
- ingestion_time

The historical block timestamp is preserved.
The ingestion timestamp is generated during replay.

The transaction value and gas price are represented
as decimal strings or integers according to the
defined JSON contract.

### Data and Repository Policy

The raw and processed Parquet datasets are not included
in the public repository.

Users must obtain the authorized dataset separately
and place it in the expected data directory.

### Limitations

This phase uses a single Kafka broker and a single partition.
It is intended for an educational streaming experiment,
not a production distributed deployment.

The source dataset stores transaction values using
float64. Any precision loss already present in the
source cannot be recovered by serialization.
