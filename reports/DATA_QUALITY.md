# Data Quality Assessment

## 1. Dataset Overview

| Property | Result |
|---|---|
| Dataset | ethereum_1.2M.parquet |
| Total Records | 1,200,000 |
| Total Columns | 21 |
| File Size | 229.13 MiB |
| Row Groups | 48 |
| Format | Apache Parquet 2.6 |
| Processing Method | Batch Processing |
| Batch Size | 25,000 |

## 2. Data Completeness and Uniqueness

- All 1,200,000 records were processed.
- No null values were detected by the initial profiling process.
- All transaction hashes were unique.
- No duplicate transaction hashes were detected.

## 3. Recipient Address Analysis

A total of 698 records contain the literal string `"None"` in the `to_address` column.

These are string values, not actual null values.

Further SQL analysis showed:

- All 698 records have syntactically valid `receipt_contract_address` values.
- 668 records have `receipt_status = 1`.
- 30 records have `receipt_status = 0`.

The exact semantic interpretation of these records requires confirmation from the dataset documentation.

**Proposed handling:** Normalize the literal string `"None"` to JSON `null` in the serialization layer. Preserve the original transaction records.

## 4. Numeric Precision Assessment

The `value` column is stored as `double` (IEEE 754 float64).

| Metric | Result |
|---|---:|
| Total values | 1,200,000 |
| Zero values | 625,986 |
| Non-zero values | 574,014 |
| Negative values | 0 |
| Fractional float values | 0 |
| Values above 2^53 | 474,533 |
| Maximum observed value | Approximately 6.35 × 10^22 |

The source data type introduces a potential numerical precision limitation.

Converting float64 values to integers cannot reconstruct precision that may already have been lost during dataset generation.

The final JSON serialization strategy must therefore be validated before claiming exact Wei preservation.

## 5. Timestamp Analysis

The dataset contains two timestamp columns:

- `block_timestamp`
- `event_time`

No differences were detected between these columns in the 1,200,000 records.

Observed timestamp range:

- Start: 2021-05-01 03:09:24
- End: 2021-05-03 09:52:12

The `block_timestamp` field will be retained as the historical transaction event time.

The `ingestion_time` field will be generated separately during Kafka replay.

## 6. Ordering Analysis

Six ordering regressions were detected in each of the following checks:

- Block number ordering
- Timestamp ordering
- Transaction ordering

All six violations occurred at the same record boundaries.

Chronological replay is recommended by the project specification.

The original dataset will remain unchanged. A separately prepared dataset may be generated for chronological replay.

## 7. Processing Decisions

| Issue | Planned Handling |
|---|---|
| Missing recipient sentinel | Normalize `"None"` to JSON null |
| Duplicate hashes | No removal required based on current results |
| Timestamp fields | Preserve block_timestamp |
| Ingestion time | Generate at replay time |
| Ordering regressions | Investigate and prepare chronological copy |
| Numeric precision | Validate source limitations before serialization |

## 8. Limitations

The dataset is stored locally and is not included in the repository.

The numerical precision of the original `value` field cannot currently be guaranteed because its Parquet type is float64.

The dataset's receipt status semantics and recipient sentinel values require further source-level validation.

## 9. Reproducibility

The analysis was performed using:

- Python 3.14
- PyArrow 26.0.1
- DuckDB 2.0.1

All profiling operations used batch-based processing.