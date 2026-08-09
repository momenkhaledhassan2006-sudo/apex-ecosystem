# Apex-Ecosystem — Phase 0 Foundation

Phase 0 sets up the strict-typed ingestion and observability base for Apex-Ecosystem, a quantitative finance platform for high-frequency market data. It validates raw LOBSTER limit order book messages against strict schemas, converts them into Hive-style Parquet partitions, and sends microsecond-level OpenTelemetry traces to a local Arize Phoenix dashboard.

## Quickstart

### 1) Start Phoenix

```bash
docker compose -f infra/docker-compose.yml up -d phoenix
```

### 2) Run the pipeline

```bash
python run_full_pipeline.py
```

### 3) Open traces

Visit **http://localhost:6006** to view the execution timeline and any captured data failures.

## Architecture

Phase 0 is built from three micro-packages:

* **`apex_contracts`** — central source of truth for shared data contracts, including frozen `@dataclass` models and strict Polars schemas.
* **`core-ingest`** — the ingestion layer. It parses raw LOBSTER CSV files, validates rows strictly, and writes Zstandard-compressed Parquet files partitioned by `symbol/date`.
* **`observa-mesh`** (`apex_telemetry`) — the observability layer. It provides a `@traced` decorator that measures function latency and captures unhandled exceptions.

## Performance

Standard batch run on raw LOBSTER ticks:

| Symbol | Date       | Rows    | Latency |
| ------ | ---------- | ------- | ------- |
| INTC   | 2012-06-21 | 624,040 | 0.763s  |
| MSFT   | 2012-06-21 | 668,765 | 0.691s  |
| AAPL   | 2012-06-21 | 400,391 | 0.385s  |
| AMZN   | 2012-06-21 | 269,748 | 0.265s  |
| GOOG   | 2012-06-21 | 147,916 | 0.149s  |

**Total throughput:** 2.5M+ rows processed and partitioned in **2.75 seconds**.

## Observability

All `core-ingest` functions are wrapped with `@traced`, which sends OTLP spans to Arize Phoenix on port `6006`.

This makes it easy to:

* track latency by function
* inspect the full execution waterfall
* surface failures like `MalformedRowError` directly in the Phoenix UI

## Current Limitations

* **Memory-bound ingestion:** `load_ticks` currently validates rows in standard Python before handing them to Polars. This is safe, but it may run into memory limits on very large files.
* **Sequential batching:** `run_full_pipeline.py` processes files one by one. Future phases can parallelize ingestion with `asyncio` or `ProcessPoolExecutor`.
