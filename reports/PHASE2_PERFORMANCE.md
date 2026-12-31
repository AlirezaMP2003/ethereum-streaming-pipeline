# Phase 2 — Performance Evaluation and Fault Tolerance

## 1. Experimental Setup

- Workload: the first 10,000 historical transactions.
- One Kafka broker and one partition per topic.
- Spark 3.5.10, local[4], 2 GiB driver memory.
- Eight shuffle partitions.
- Processing-time trigger: five seconds.
- Watermark: 120 seconds of event time.
- Maximum offsets per trigger: 2,000.
- Five independently validated benchmark runs.
- Producer and Spark execute concurrently.

## 2. Measurement Methodology

Producer throughput is the delivered message count divided by replay duration. Spark throughput is input rows divided by the total trigger execution time of batches containing input records. The overall Spark rate additionally reflects startup, waiting and finalization time.

Transaction latency is measured between the Kafka input and output LogAppendTime timestamps. Only transactions belonging to finalized windows are included. P95 uses the nearest-rank percentile method.

## 3. Replay Rate Evaluation

| Target msg/s | Producer msg/s | Spark rows/s | Overall Spark rows/s | Mean latency (s) | P95 (s) |
|---:|---:|---:|---:|---:|---:|
| 100 | 97.56 | 161.68 | 82.85 | 30.46 | 39.73 |
| 500 | 452.47 | 407.86 | 221.54 | 18.45 | 21.22 |
| 1000 | 808.26 | 383.10 | 215.82 | 23.25 | 26.68 |

![Rate throughput](../outputs/phase2/evidence/performance/rate_throughput.svg)

![Rate latency](../outputs/phase2/evidence/performance/rate_latency.svg)

## 4. Window Size Evaluation

| Window (s) | Finalized windows | Finalized transactions | Pending transactions | Spark rows/s | Mean latency (s) | P95 (s) |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 35 | 8371 | 1629 | 407.86 | 18.45 | 21.22 |
| 30 | 16 | 8020 | 1980 | 493.15 | 19.47 | 22.63 |
| 60 | 8 | 7567 | 2433 | 498.16 | 19.09 | 22.59 |

![Window throughput](../outputs/phase2/evidence/performance/window_throughput.svg)

![Window coverage](../outputs/phase2/evidence/performance/window_coverage.svg)

![Window latency](../outputs/phase2/evidence/performance/window_latency.svg)

## 5. Fault Tolerance

The Spark container was killed using SIGKILL after Kafka publication but before the corresponding micro-batch was committed to the checkpoint.

| Metric | Observed value |
|---|---:|
| Container exit code | 137 |
| Interrupted batch | 2 |
| Previously committed transactions | 4000 |
| Transactions processed during recovery | 6000 |
| Total committed transactions | 10000 |
| Raw output records | 39 |
| Duplicate results | 4 |
| Unique output records | 35 |
| Missing inputs | 0 |
| Missing finalized windows | 0 |
| Recovery wall-clock seconds | 41.480066 |
| Same query ID | True |
| Different Spark run ID | True |
| Independent validation mismatches | 0 |

![Fault recovery](../outputs/phase2/evidence/performance/fault_recovery.svg)

Duplicate results are identified using deterministic result IDs. Identical duplicate payloads are removed, while conflicting payloads are rejected. The deduplicated output is written to an isolated topic and independently validated.

## 6. Findings

All five normal benchmark runs completed without missing input records, duplicate input/output records, missing finalized windows, or watermark drops.

Among the tested replay rates, the 500 messages/s configuration provided the lowest observed mean latency and highest measured Spark throughput for the 10-second window.

Larger windows produced fewer analytical records and achieved higher observed Spark throughput. Their finalized transaction coverage differed because of the finite replay and watermark.

The fault-recovery experiment demonstrated checkpoint continuity, reprocessing of the interrupted batch, and successful deduplication without missing finalized results.

## 7. Limitations

- Each configuration was measured once; these results do not establish a statistically robust maximum service capacity.
- All experiments use the same 10,000 source transactions.
- Pending windows are not lost data.
- Latency comparisons across window sizes cover different sets of finalized transactions.
- Kafka timestamps measure broker-to-broker latency, including event-time window finalization.
- Recovery duration includes container startup and completion of the remaining workload.
- The fault was deliberately injected at a controlled boundary.
- The original Kafka sink has at-least-once semantics; deduplication is a separate verification step.
- This is a local single-broker, single-machine experiment, not a distributed production benchmark.

## 8. Reproducibility

Benchmark summaries, raw timing reports, validation results, fault-recovery evidence and charts are available under `outputs/phase2/evidence/performance/`.
