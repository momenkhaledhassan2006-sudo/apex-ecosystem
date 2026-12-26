# Core-Ingest: LOBSTER Data Ingestion & Parquet Lake Service

**Core-Ingest** is the Phase 0 data pipeline of Apex-Ecosystem. It parses raw LOBSTER (Limit Order Book) message CSVs with explicit row-level validation, enforces `POLARS_TICK_SCHEMA` from `apex_contracts`, partitions data into a Hive-style Zstandard Parquet lake (`symbol=X/date=Y`), and executes lazy streaming VWAP queries with Polars.

## System Architecture

* **DataFrame & Query Engine:** Polars (`LazyFrame` predicate/projection pushdown + `engine="streaming"`)
* **Validation:** Explicit Python line-by-line schema & domain checks (`ingest.py`) + strict Polars dtype verification (`partitioner.py`) against `POLARS_TICK_SCHEMA` from `apex_contracts`
* **Storage:** Hive-partitioned local data lake (`symbol=X/date=Y`) with `zstd` compression
* **Observability:** `@traced` spans on `load_ticks` and `write_partitioned_parquet` via `apex_telemetry`

## Performance Benchmarks (i5-14400F)

Benchmarked on a 9-file mixed-depth LOBSTER dataset (Levels 10, 30, and 50) across 5 equities (`AAPL`, `AMZN`, `GOOG`, `INTC`, `MSFT`):

| Metric | Result | Notes |
| :--- | :--- | :--- |
| **Batch Processing Time** | `2.80 seconds` | Ingested, validated, and partitioned `2,571,287` rows across 9 files. |
| **Disk Footprint Reduction** | `78.1%` vs. CSV | Raw CSV (`101.03 MB`) -> `zstd` Parquet (`22.16 MB`; `45.6%` smaller than uncompressed Parquet `40.76 MB`). |
| **Lazy Streaming Query (VWAP)** | `0.0156 seconds` | Multi-ticker VWAP over the partitioned lake using `engine="streaming"`. |

## Strict Contract Enforcement

Core-Ingest deliberately refuses automatic CSV type inference:

* `ingest.py` validates column count, numeric parsing, timestamp finiteness/range `[0, 86400)`, valid LOBSTER `event_type in {1, 2, 3, 4, 5, 7}` (including trading halt messages `event_type == 7` with `size == 0` and `price in {-1, 0, 1}`), valid `direction in {-1, 1}`, and positive `size`/`price` for non-halt messages.
* `partitioner.py` checks every column and dtype against `POLARS_TICK_SCHEMA` before writing, raising `SchemaMismatchError` on mismatch.

## Directory Structure

```text
services/core-ingest/
├── data/
│   ├── raw/            # LOBSTER_SampleFiles_ReadMe.txt + sample_lobster_message.csv
│   └── lake/           # Zstd-compressed, Hive-partitioned Parquet files
├── ingest.py           # Strict LOBSTER CSV validator and Polars loader
├── partitioner.py      # Schema-guarded Hive Parquet writer
├── lazy_query.py       # Polars LazyFrame streaming VWAP query
├── benchmark_compression.py
└── test_*.py           # Unit tests for ingestion and partitioning
```

## Quick Start

**Run the test suite (from repo root):**

```bash
pytest services/core-ingest/ -v
```

**Run the lazy streaming VWAP query:**

```bash
python services/core-ingest/lazy_query.py
```
