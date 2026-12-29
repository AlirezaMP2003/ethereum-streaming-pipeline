# Phase 2 — Advanced Ethereum Transaction Analytics

## 1. Objective

This milestone implements and validates five analytical
operations on historical Ethereum transactions using
Apache Spark Structured Streaming and Apache Kafka.

## 2. Implemented Analytics

The pipeline computes:

- Transaction count
- Total and average transaction value in Wei
- Average, minimum, and maximum gas price
- Top sender and recipient addresses
- Statistical anomaly detection

Each finalized window produces one unified JSON result.

## 3. Methodology

The implementation uses event-time tumbling windows
of 10, 30, and 60 seconds with a 120-second watermark.

Address activity is ranked by transaction frequency,
using alphabetical address ordering to resolve ties.

Missing recipient addresses are excluded from
recipient rankings.

Statistical anomaly detection uses population Z-scores
with a threshold of 3.0 and a minimum population
size of 10 observations.

Gas-price anomalies are evaluated in both tails.
Transaction-value and address-activity anomalies
are evaluated in the upper tail.

Up to five anomaly samples per category are included
in the result without limiting the total anomaly count.

## 4. Streaming Architecture

The pipeline uses stateful window aggregation followed
by foreachBatch processing of finalized windows.

Address rankings and anomaly detection operate on
bounded DataFrames containing finalized observations.

Results are serialized as JSON and published to
the analysis-results Kafka topic.

Each logical result has a stable SHA-256 identifier.

Persistent checkpoints are maintained independently
for each experiment and window configuration.

## 5. Initial Integration Experiment

The initial experiment processed 10,000 transactions
using 10-second windows.

Results:

- Finalized windows: 35
- Finalized transactions: 8,371
- Pending transactions: 1,629
- Dropped late records: 0

Independent validation found no mismatches.

Anomaly counts:

| Category | Count |
|---|---:|
| Transaction value | 81 |
| Gas price | 250 |
| Sender activity | 115 |
| Recipient activity | 86 |

An orderly checkpoint restart processed zero additional
input records and produced zero duplicate results.

## 6. Main Experiment

The main experiment processed the same chronological
range of 50,000 Ethereum transactions independently
using three window sizes.

Configuration:

- Target replay rate: 500 messages per second
- Input start offset: 30083
- Input end offset (exclusive): 80083
- Watermark: 120 seconds
- Maximum offsets per trigger: 5000

| Window (s) | Reference Windows | Finalized Windows | Pending Windows | Finalized Transactions | Duration (s) |
|---:|---:|---:|---:|---:|---:|
| 10 | 200 | 192 | 8 | 48129 | 57.011582 |
| 30 | 108 | 103 | 5 | 48129 | 58.708019 |
| 60 | 58 | 55 | 3 | 48129 | 55.973546 |

A total of 350 validated analytics results were
published to Kafka, exceeding the minimum requirement
of 100 results.

Each experiment processed the same 50,000 source
transactions. The results represent three different
window configurations, not three independent datasets.

## 7. Anomaly Detection Results

| Window (s) | Value | Gas Price | Sender Activity | Recipient Activity |
|---:|---:|---:|---:|---:|
| 10 | 509 | 1546 | 697 | 460 |
| 30 | 379 | 1631 | 525 | 305 |
| 60 | 252 | 1725 | 402 | 191 |

In this experiment, increasing window size reduced
the number of detected value and address-activity
anomalies while increasing gas-price anomalies.

These differences reflect changes in the statistical
population of each window.

Anomalies are statistical observations and should
not be interpreted as confirmed fraudulent activity.

## 8. Independent Validation

All analytics results were independently verified
using Python.

The verification uses integer and Decimal arithmetic,
Counter-based address rankings, population statistics,
and independent SHA-256 result identifier calculations.

All 350 results passed validation.

- Aggregation mismatches: 0
- Address ranking mismatches: 0
- Anomaly detection mismatches: 0
- Threshold borderline observations: 0

## 9. Analytics Export

Validated analytics results are exported as JSON Lines
records containing Kafka offset metadata and the
original analytical payload.

The exported results will be used in the blockchain
integrity verification milestone.

An export manifest records the SHA-256 digest of the
complete file and its record count.

## 10. Limitations

The original dataset represents transaction values
using float64. Precision already lost in the source
cannot be reconstructed.

Transaction values are preserved using integer and
decimal representations. Z-score calculations use
floating-point statistical operations.

Retaining transaction observations increases state
storage requirements compared with simple aggregations.

The reported execution durations describe the Spark
analytics runs. They do not measure end-to-end
producer-to-consumer latency.

The Kafka sink uses at-least-once delivery semantics.
Failure recovery during active processing will be
evaluated separately.

## 11. Conclusion

Milestone 07 successfully implements and independently
validates all five required analytical operations.

The main experiment generated 350 valid analytics
results, establishing the foundation for blockchain
hash anchoring and performance evaluation.