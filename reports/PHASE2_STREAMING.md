# Phase 2 — Structured Streaming Processing

## 1. Objective

This milestone implements event-time processing of historical
Ethereum transactions using Apache Spark Structured Streaming
and Apache Kafka.

## 2. Streaming Architecture

The streaming pipeline consists of:

- Kafka transaction source
- Explicit transaction schema
- Input validation
- Event-time processing
- Watermark management
- Tumbling window aggregations
- Persistent checkpoints
- Kafka analytics sink

## 3. Input Validation

The pipeline processed 10,000 Ethereum transactions
from the following Kafka offset range:

- Start offset: 20083
- Exclusive end offset: 30083
- Valid transactions: 10,000
- Invalid transactions: 0
- Micro-batches: 5
- Contiguous offsets: Yes

Transaction values are processed using decimal types
to avoid additional floating-point precision loss.

## 4. Window Aggregations

The implementation supports 10-second, 30-second,
and 60-second tumbling windows.

Each window computes:

- Transaction count
- Total transaction value in Wei
- Average transaction value in Wei
- Average gas price
- Minimum gas price
- Maximum gas price

The watermark delay is configured to 120 seconds.

## 5. Window Validation Results

| Window (s) | Reference Windows | Finalized Windows | Pending Windows | Finalized Transactions | Pending Transactions |
|---:|---:|---:|---:|---:|---:|
| 10 | 42 | 35 | 7 | 8371 | 1629 |
| 30 | 20 | 16 | 4 | 8020 | 1980 |
| 60 | 11 | 8 | 3 | 7567 | 2433 |

All aggregation results matched an independent
Python reference implementation.

No records were dropped by the watermark
during the chronological replay experiment.

Pending windows represent incomplete event-time
progress, not transaction loss.

## 6. Checkpoint Recovery

A persistent checkpoint was reused across two
consecutive streaming executions.

| Metric | First Execution | Restart |
|---|---:|---:|
| Input records | 10000 | 0 |
| Output records | 35 | 0 |

The Spark query ID remained unchanged.
The Spark run ID changed after restarting.

This demonstrates successful checkpoint recovery
following an orderly shutdown.

## 7. Late-arriving Data Validation

A controlled experiment used six synthetic
transactions across two streaming executions.

The experiment verified:

- Acceptance of an allowed late-arriving event
- Rejection of an event beyond the watermark
- Preservation of finalized window results
- Recovery of aggregation state from checkpoints

Three windows were finalized, one transaction
was dropped, and one transaction remained pending.

All 12 validation checks passed.

## 8. Kafka Output Verification

The 35 finalized window results were consumed
from Kafka and compared against the independent
reference aggregation results.

All window values, result identifiers,
Kafka keys, and offsets were validated.

No mismatches were detected.

## 9. Limitations

The experiments use a single Kafka broker
and one partition.

The Kafka sink provides at-least-once delivery
semantics. The orderly restart experiment
does not establish exactly-once delivery
under arbitrary failures.

Failure recovery during active processing
will be evaluated in a separate experiment.

## 10. Conclusion

Milestone 06 establishes a validated event-time
stream processing foundation for advanced
Ethereum transaction analytics and blockchain-based
integrity verification.