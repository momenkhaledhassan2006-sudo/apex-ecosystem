# Core-Ingest: High-Throughput LOB Data Engine

**Core-Ingest** is the foundational data pipeline of the Apex Ecosystem. It is a strictly typed, multithreaded ingestion engine designed to process LOBSTER (Limit Order Book) tick data, validate it against central contracts, and partition it into a highly compressed, larger-than-RAM capable Parquet data lake.

## 🚀 System Architecture

*   **Engine:** Polars (Rust-backed multithreaded processing)
*   **Validation:** Strict typing mapped to centralized Pydantic contracts (`apex_contracts`)
*   **Storage:** Hive-partitioned local data lake (`symbol=X/date=Y`)
*   **Compression:** `zstd` (Optimized for high-frequency trading data footprints)
*   **Querying:** Out-of-core streaming via Polars LazyFrames (Predicate & Projection Pushdown)

## 📊 Performance Benchmarks (i5-14400F)

The pipeline was benchmarked against a mixed-depth LOBSTER dataset (Levels 10, 30, and 50) across 5 major equities (AAPL, AMZN, GOOG, INTC, MSFT).

| Metric | Result | Notes |
| :--- | :--- | :--- |
| **Batch Processing Time** | `2.80 seconds` | Ingested, validated, and partitioned **2,571,287 rows**. |
| **Disk Footprint Reduction** | `78.1%` | Raw CSV (101.03 MB) → `zstd` Parquet (22.16 MB). |
| **Out-of-Core Query (VWAP)** | `0.0156 seconds` | Multi-ticker VWAP calculated with flatlined RAM using `engine="streaming"`. |

*Note: The zstd compression algorithm was selected after benchmarking against uncompressed (59.7% reduction) and Snappy (68.1% reduction), as it provided the absolute lowest disk footprint with negligible (~18ms) write-latency overhead.*

## 🛡️ Strict Contract Enforcement

Unlike standard data science pipelines that rely on schema inference (e.g., `pl.read_csv()`), Core-Ingest deliberately refuses to infer data types.

It imports the canonical `Tick` schema from the `apex_contracts` micro-package. If a raw LOBSTER file is missing a column, contains an invalid event type, or maps to an incorrect dtype, the engine traps it and throws a custom `SchemaMismatchError` or `MalformedRowError`. **Malformed data is never allowed into the lake.**

## 📂 Directory Structure

```text
core-ingest/
├── data/
│   ├── raw/          # Raw LOBSTER CSV files
│   └── lake/         # Zstd-compressed, Hive-partitioned Parquet files
├── ingest.py         # Multi-threaded Polars ingestion and strict coercion
├── partitioner.py    # Hive-style data lake writer
├── lazy_query.py     # Out-of-core VWAP aggregation benchmark
└── test_*.py         # Pytest suite for edge cases and strict validation

```
## ⚙️ Quick Start

**Run the test suite (from repo root):**
```bash
pytest services/core-ingest/ -v 
```

**Run a larger-than-RAM query:**
```BASH
python services/core-ingest/lazy_query.py