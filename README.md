# Apex-Ecosystem

A monorepo of small, connected data-engineering and systems services, built one tested, working piece at a time. 

Currently, this repository houses a **strictly-typed ingestion pipeline and larger-than-RAM Parquet Data Lake** for high-frequency exchange order data. It is growing into a point-in-time-correct feature store, a low-latency limit-order-book reconstruction engine, and an OpenTelemetry observability mesh.

## 🟢 Current State: Phase 0 Complete (`core-ingest`)

The foundational data spine of the ecosystem is fully operational. `services/core-ingest` parses raw exchange order-message files (LOBSTER format) into a strictly-typed [Polars](https://pola.rs/) engine, validates them against central contracts, and partitions them into an optimized Data Lake.

*   **Strict Contracts (`libs/apex_contracts`):** Data is never inferred. It is strictly cast against Pydantic-style dataclass schemas. Malformed rows are caught, logged, and trigger a `MalformedRowError` in strict mode to prevent silent data corruption.
*   **Hive-Partitioned Data Lake:** Clean data is partitioned by `symbol` and `date` using column-based Parquet storage.
*   **Optimized Compression:** Utilizes `zstd` compression, heavily reducing the disk footprint of high-frequency trading data.
*   **Larger-Than-RAM Querying:** Built to scale indefinitely. Leverages Polars `LazyFrames`, predicate/projection pushdown, and out-of-core streaming (`engine="streaming"`) to query terabytes of data without exhausting system RAM.

## 📊 Performance Benchmarks

The engine was benchmarked against a mixed-depth LOBSTER dataset (2.57 million rows) across 5 major equities (AAPL, AMZN, GOOG, INTC, MSFT) on an i5-14400F CPU:

| Metric | Result | Notes |
| :--- | :--- | :--- |
| **Batch Processing** | `2.80 seconds` | Ingested, validated, and partitioned 2.57M rows natively using all CPU cores. |
| **Storage Reduction** | `78.1% smaller` | Raw CSV (101.03 MB) → `zstd` Parquet Lake (22.16 MB). |
| **Out-of-Core Query** | `0.0156 seconds` | Multi-ticker VWAP calculation via pushdown optimization and streaming execution. |

## 📂 Repository Architecture

## 📂 Repository Architecture

```text
apex-ecosystem/
├── docs/                     # Engineering journey logs, scratchpads, and architecture maps
├── infra/                    # Infrastructure and docker-compose configurations
├── packages/
│   └── apex_contracts/       # Centralized, strictly-typed data schemas
├── services/
│   └── core-ingest/          # Multithreaded ingestion engine & Data Lake
├── src/
│   └── apex_ecosystem/       # Shared application source code
├── run_full_pipeline.py      # End-to-end batch pipeline execution script
├── README.md
└── ROADMAP.md
