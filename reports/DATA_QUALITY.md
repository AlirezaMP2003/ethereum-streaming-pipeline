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

## 10. Dataset Preparation

DuckDB was used to prepare a chronologically ordered dataset while preserving the original Parquet file.

The preparation process included:

- Column projection from 21 to 9 columns.
- Global chronological sorting.
- Zstandard (ZSTD) compression.
- Configured DuckDB memory limit of 2 GB.
- Parallel execution using four threads.
- Bidirectional data integrity verification using `EXCEPT ALL`.

### Sorting Keys

1. `block_timestamp`
2. `block_number`
3. `transaction_index`
4. `hash`

### Preparation Results

| Metric | Result |
|---|---:|
| Source records | 1,200,000 |
| Output records | 1,200,000 |
| Unique transaction hashes | 1,200,000 |
| Data differences | 0 |
| Source size | 229.13 MiB |
| Prepared size | 71.03 MiB |
| File size reduction | Approximately 69% |
| Preparation and integrity-check duration | 4.402 seconds |

No transaction records were removed during preparation. All selected column values were preserved.

## 11. Independent Dataset Validation

The prepared dataset was independently validated using PyArrow.

| Validation criterion | Result |
|---|---|
| Schema validation | Passed |
| Data type preservation | Passed |
| Row count validation | Passed |
| Chronological ordering | Passed |
| Ordering violations | 0 |
| Timestamp regressions | 0 |
| Block number regressions | 0 |
| Null ordering keys | 0 |
| Validation duration | 3.7725 seconds |

The validation process confirmed that the prepared dataset is chronologically ordered and suitable for historical transaction replay.

## 12. Automated Testing

The dataset validator was tested using synthetic Parquet fixtures.

The following scenarios were tested:

- Valid chronologically sorted dataset.
- Incorrectly ordered dataset.
- Missing transaction records.
- Missing dataset file.

All four automated tests passed successfully.

Total test execution time: 0.082 seconds.

The automated tests do not require access to the original dataset.

## 13. Remaining Limitations

The original `value` column remains encoded as float64. Dataset preparation preserves the stored values but cannot recover numerical precision potentially lost during the creation of the source dataset.

The recipient sentinel string `"None"` is preserved in the prepared Parquet file and will be normalized during JSON serialization.

The reported execution times are specific to the local development environment and should not be interpreted as distributed-system performance benchmarks.