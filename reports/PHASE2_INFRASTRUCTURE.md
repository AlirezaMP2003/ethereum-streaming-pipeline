# Phase 2 — Streaming Infrastructure

## 1. Objective

Milestone 05 extends the Phase 1 Ethereum transaction
replay pipeline with a containerized Python runtime
and an Apache Spark Structured Streaming environment.

The existing dataset, transaction schema, Kafka broker,
and Phase 1 implementation are preserved.

## 2. Software Environment

| Component | Version |
|---|---|
| Docker Engine | 29.9.3 |
| Docker Compose | 5.7.1 |
| Apache Kafka | 4.4.0 |
| Apache Spark | 3.5.10 |
| Scala | 2.12.18 |
| Java | 17.0.21.1 |
| Producer Python | 3.14.8 |
| Spark Python | 3.10.12 |
| PyArrow | 26.0.1 |
| DuckDB | 2.0.1 |
| confluent-kafka | 2.16.2 |

## 3. Containerized Data Replayer

The existing Python replayer is packaged using a
version-pinned Python Docker image.

The processed Parquet dataset is mounted as read-only.
Replay metrics are persisted outside the container.

The Producer communicates with Kafka through the
internal Docker endpoint broker:19092.

All 38 existing automated tests passed inside the
Linux container.

## 4. Spark Runtime Configuration

Spark runs in local mode with four processing threads.

| Parameter | Value |
|---|---|
| Spark master | local[4] |
| Driver memory | 2 GiB |
| Container memory limit | 4 GiB |
| CPU capacity limit | 4 |
| Session timezone | UTC |
| Shuffle partitions | 8 |
| Spark Web UI port | 4040 |

These settings are initial experimental parameters
and may be adjusted during performance evaluation.

## 5. Kafka Integration

The Spark Kafka integration uses the following
version-matched Maven artifact:

org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10

Downloaded dependencies are cached outside the
Spark container using a persistent bind mount.

The initial dependency resolution requires internet
access.

## 6. Kafka Topics

| Topic | Purpose |
|---|---|
| raw-tx-stream | Historical transaction stream |
| analysis-results | Final streaming analytics |
| phase2-replay-smoke | Containerized Producer testing |
| phase2-spark-smoke-results | Spark Kafka roundtrip testing |

Each project topic initially uses one partition and
a replication factor of one.

## 7. Infrastructure Validation

The infrastructure was validated through:

- Successful Producer Docker image construction.
- Execution of 38 automated tests inside Docker.
- Delivery and consumption of 20 real transactions.
- Spark local computation validation.
- Spark Structured Streaming Kafka source and sink
  validation.
- Roundtrip comparison of Kafka message keys and values.

The roundtrip test uses an isolated Kafka output topic
and a temporary checkpoint.

## 8. Experimental Evidence

Execution evidence is available in:

- outputs/phase2/evidence/containerized_replayer_smoke.json
- outputs/phase2/evidence/spark_kafka_roundtrip.txt

The short replay smoke test is intended for functional
validation rather than performance benchmarking.

## 9. Limitations

The current setup uses a single Kafka broker and
Spark local mode.

Successful message delivery in the smoke test does not
establish an end-to-end exactly-once guarantee.

Persistent streaming checkpoints, event-time windows,
watermarks, analytical queries, and fault-tolerance
experiments will be implemented in later milestones.

## 10. Conclusion

Milestone 05 establishes the executable and validated
infrastructure required for Phase 2 streaming analytics.