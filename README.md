@'
# Ethereum Streaming Pipeline

A reproducible data engineering pipeline for replaying historical
Ethereum transactions into Apache Kafka.

## Project Overview

This project reads historical Ethereum transaction records from
Parquet files, transforms them into JSON messages, and publishes
them to Apache Kafka at configurable target rates.

## Architecture

Historical Parquet Dataset
        |
        v
Python Data Replayer
        |
        v
JSON Serialization
        |
        v
Apache Kafka
        |
        v
Kafka Consumer

## Technology Stack

- Python
- Apache Kafka
- Docker
- Docker Compose
- Apache Parquet
- Git

## Project Status

Phase 1 - In Progress

## Main Objectives

- Read historical Ethereum transactions.
- Validate transaction records.
- Preserve event timestamps.
- Record ingestion timestamps.
- Publish JSON messages to Kafka.
- Support configurable message limits and rates.
- Benchmark throughput at 100 and 500 messages per second.

## Data Policy

The original dataset is not included in this repository.
Users must obtain the dataset separately.

## License

To be determined.
'@ | Set-Content -Encoding utf8 README.md