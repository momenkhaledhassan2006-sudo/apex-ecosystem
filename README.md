# Apex-Ecosystem — Phase 0 Foundation

Phase 0 establishes the strictly typed ingestion, Parquet partitioning, lazy analytical querying, and observability base for **Apex-Ecosystem**, a modular market-data engineering platform. It validates raw LOBSTER limit order book message CSVs against explicit schemas, writes Hive-partitioned Zstandard Parquet datasets, queries execution VWAP via Polars streaming lazy frames, and emits microsecond-level OpenTelemetry traces to a local Arize Phoenix server.

## Installation & Quickstart

### 1) Install local packages and dependencies

```bash
python -m venv .venv
# Linux / macOS:
source .venv/bin/activate
# Windows PowerShell:
.venv\Scripts\Activate.ps1

pip install -e packages/apex_contracts -e packages/apex_telemetry
pip install -r services/core-ingest/requirements.txt
```

### 2) Run the unit tests (offline)

```bash
pytest services/core-ingest/ packages/apex_telemetry/tests/ -v
```

### 3) Run the lazy VWAP query over the sample Parquet lake

```bash
python services/core-ingest/lazy_query.py
```

### 4) Start Arize Phoenix and run full batch ingestion (optional, requires LOBSTER CSVs)

```bash
docker compose -f infra/docker-compose.yml up -d phoenix
# Place LOBSTER *_message_<level>.csv files in services/core-ingest/data/raw/, then:
python run_full_pipeline.py
# Or trigger an explicit MalformedRowError trace without full raw data:
python inject_failure.py
```

Visit **http://localhost:6006** to inspect captured traces and error spans. Set `OTEL_EXPORTER_OTLP_ENDPOINT` to override the default `http://127.0.0.1:6006/v1/traces` target.

## Architecture

Phase 0 is built from three local components:

* **`packages/apex_contracts`** — shared data contract package defining the Pydantic `Tick` model and canonical `POLARS_TICK_SCHEMA` (`Int64` fixed-point prices in 1/10,000 USD to avoid floating-point rounding drift).
* **`services/core-ingest`** — LOBSTER message ingestion (`ingest.py`), schema-checked Hive Parquet writer (`partitioner.py`), streaming VWAP query (`lazy_query.py`), and compression benchmark (`benchmark_compression.py`).
* **`packages/apex_telemetry`** (*Observa-Mesh*) — typed sync/async `@traced` decorator recording `apex.duration_us` (microsecond `perf_counter_ns` timing) and single-recorded exception spans via OpenTelemetry OTLP/HTTP.

## Benchmarks

Historical single-machine (`i5-14400F`) benchmarks on raw LOBSTER sample files (`2012-06-21`):

| Symbol | Date       | Rows (1-file per-symbol run) | Latency |
| ------ | ---------- | ---------------------------- | ------- |
| INTC   | 2012-06-21 | 624,040                      | 0.763s  |
| MSFT   | 2012-06-21 | 668,765                      | 0.691s  |
| AAPL   | 2012-06-21 | 400,391                      | 0.385s  |
| AMZN   | 2012-06-21 | 269,748                      | 0.265s  |
| GOOG   | 2012-06-21 | 147,916                      | 0.149s  |

- **Single-depth 5-symbol subtotal:** `2,110,860` rows in `2.253s`.
- **9-file mixed-depth batch run (Levels 10/30/50):** `2,571,287` rows processed in `2.80s`.
- **Parquet compression benchmark (`101.03 MB` raw CSV across 9 files):**
  - Uncompressed Parquet: `40.76 MB` (`59.7%` reduction vs. CSV, `0.0853s`)
  - Snappy Parquet: `32.26 MB` (`68.1%` reduction vs. CSV, `0.0955s`)
  - Zstd Parquet: `22.16 MB` (`78.1%` reduction vs. CSV / `45.6%` vs. uncompressed Parquet, `0.1036s`)

## Observability

Both `ingest.load_ticks` and `partitioner.write_partitioned_parquet` (as well as `run_full_pipeline.process_partition`) are decorated with `@traced`, sending OTLP/HTTP spans to Arize Phoenix on port `6006` (`http://127.0.0.1:6006/v1/traces`).

## Current Limitations

* **Row-by-row Python validation:** `load_ticks` parses and validates CSV lines in pure Python before constructing the Polars DataFrame. This keeps malformed-row diagnostics explicit, but is single-threaded and memory-bound compared to native Polars expression-based quarantine pipelines.
* **Single-run compression timings:** Compression benchmarks record a single un-flushed write timing on mixed-depth files without read-latency measurements.
* **Phase 0 scope:** Downstream services sketched in [ROADMAP.md](ROADMAP.md) (`Chronos-Store`, `LOB-Constructor`, `Apex-Sim`, etc.) are design plans only and are not yet implemented.
