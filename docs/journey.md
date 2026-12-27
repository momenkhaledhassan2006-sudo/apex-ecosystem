# Project Journey & Friction Log

## August 2026 — Solving the `core-ingest` Test Fixture Issue

**Component:** `core-ingest` (Chunk 2)

One of the first issues I ran into was a `FileNotFoundError` when running the unit tests. The tests were expecting a mock dataset that wasn't actually included in the repository.

Instead of bypassing the tests, I recreated a small, targeted LOBSTER fixture in `data/raw/` with the edge cases the pipeline needed to handle. This gave me a controlled dataset to properly test the ingestion logic.

After adding the fixture, the full `pytest` suite passed successfully, including tests for:

* Schema validation
* Capturing malformed rows
* Timestamp ordering
* Direction/value bounds

It was a relatively small issue, but it reinforced an important part of the development process: when a test depends on external data, having a realistic and deliberately designed fixture makes debugging much easier than simply trying to make the test pass.

---

## Architectural Decision Record — Polars vs. Pandas

**Date:** August 2026
**Component:** `core-ingest` (Chunks 1 & 2)

### Context

The pipeline needs to ingest and strictly validate high-frequency Level 10 limit order book data from LOBSTER. During development, I was already working with more than 400,000 real AAPL ticks with microsecond-level timestamps, so the choice of data-processing engine could have a noticeable impact as the dataset grows.

### Decision

I decided to use **Polars** as the primary data-processing engine instead of the more familiar and widely used **Pandas**.

### Why Polars?

**Multithreaded execution.**
Polars is built in Rust and is designed to take advantage of multiple CPU cores. For a data-intensive pipeline, this gives it a significant performance advantage over the traditional single-threaded Pandas workflow.

**Stricter data types.**
For financial data, I don't want malformed values or unexpected type conversions to quietly make their way further down the pipeline and eventually affect calculations. Polars' stricter type system makes these problems more visible early on. For example, I can explicitly enforce fields such as `price` as `Int64` and fail fast when the data doesn't match the expected schema.

**Better memory efficiency.**
Polars also supports lazy execution, allowing the query engine to optimize the execution plan before actually processing the data. This should become increasingly useful as I move from relatively small test datasets toward larger historical order-book datasets.

### The Trade-off

Pandas has a much larger ecosystem, years of community support, and almost universal compatibility with Python's data science and machine-learning libraries. When something goes wrong with Pandas, there is usually a Stack Overflow answer, GitHub issue, or existing example somewhere.

With Polars, I'm accepting a smaller ecosystem and a steeper learning curve. I may also need to convert Polars DataFrames to Pandas or NumPy when working with a downstream quantitative or machine-learning library that doesn't support Polars directly.

For this project, I think that trade-off is worth it. The pipeline is fundamentally data-ingestion and validation heavy, so performance, memory efficiency, and strict schema handling matter more to me at this stage than having the largest possible ecosystem.

## August 2026 — Extracting Shared Data Contracts (`apex_contracts`)

**Friction:** The `Tick` schema was hardcoded inside `core-ingest`, making it difficult to maintain consistently across the project.

**Resolution:** Extracted the schema into `apex_contracts`, set up as an editable local package under `packages/apex_contracts`. This gives the project a single source of truth for the `Tick` schema across all services.

## August 2026 — Batch Integration & Missing Constants

**Component:** `core-ingest` / `apex_contracts`

**Friction:** While migrating the `Tick` schema to the centralized `apex_contracts` package, I accidentally removed the `VALID_EVENT_TYPES` and `VALID_DIRECTIONS` constants from `ingest.py`. The batch script immediately failed with a `NameError`.

**Resolution:** Re-added the validation constants below the imported schema and ran the full pipeline across 9 LOBSTER message files covering Level 10, 30, and 50 depths for AAPL, AMZN, GOOG, INTC, and MSFT.

**Result:** The pipeline successfully processed, validated, and partitioned **2.5+ million rows** into a Hive-style data lake (`symbol=X/date=Y`) with Zstandard compression in **2.80 seconds**.

**Why it mattered:** This was the first real batch test of the integrated pipeline and confirmed that the centralized schema and strict validation worked beyond a small test fixture.

## August 2026 — Batch Compression Benchmarks

**Component:** Data lake / Parquet storage

**Friction:** I needed quantitative evidence to justify using `zstd` as the default compression algorithm for the data lake.

**Resolution:** Built a benchmark that combined 2.57 million rows from the raw LOBSTER files and wrote them as uncompressed, Snappy, and Zstd Parquet files.

**Result:** `zstd` reduced the disk footprint by **78.1%** compared with raw CSV (`101.03 MB -> 22.16 MB`, or **45.6%** compared with uncompressed Parquet at `40.76 MB`), while adding only about **18 ms** of write overhead.

**Why it mattered:** The benchmark gave me concrete evidence for the Phase 0 architecture decision and confirmed that `zstd` provides substantial storage savings with minimal write-time cost.


## August 2026 — Lazy Queries & Polars API Upgrade

**Component:** Data lake / Polars querying

**Friction:** The data lake will eventually grow beyond available RAM, so I needed to verify that the pipeline could query Parquet data without loading everything into memory.

**Resolution:** Built a Polars `LazyFrame` query to calculate VWAP across AAPL, AMZN, GOOG, INTC, and MSFT. The query uses predicate and projection pushdown to filter data at the Parquet layer and avoid reading unnecessary rows and columns.

**Result:** The multi-ticker VWAP query processed **2.57 million rows in 0.0156 seconds** while maintaining a flat RAM footprint, demonstrating the benefits of lazy execution for larger datasets.

**Additional Friction:** During testing, `.collect(streaming=True)` triggered a deprecation warning in Polars 1.25.0.

**Resolution:** Updated the query to use the newer `engine="streaming"` syntax, keeping the implementation compatible with the current Polars API.


### Post-Refactor Unit Test Catch

**Friction Point:** After completing the entire batch pipeline and lazy query benchmarks, I ran `pytest` to verify the codebase. It immediately failed with an `ImportError` for `MalformedRowError`. During the `apex_contracts` migration, the custom error class was accidentally deleted. The batch pipeline still succeeded only because the raw LOBSTER data was perfectly clean (the "happy path"), meaning the error was never triggered.

**Resolution:** Restored the `MalformedRowError` class and `MalformedRow` dataclass to `ingest.py`. This incident perfectly proved the value of unit tests—they catch the regression in the edge cases that real-world clean data temporarily hides.

## August 2026 — Telemetry Test Brittleness

**Component:** `observa-mesh` / `apex_telemetry` (Chunk 1)

**Friction:** The `pytest` suite failed because the tests assumed simplified function names and raw error messages. In reality, Python's `__qualname__` includes `<locals>` for nested functions, while OpenTelemetry automatically adds the exception type to formatted error descriptions.

**Resolution:** Updated the tests to assert against the function's actual `__qualname__` and use substring matching for OpenTelemetry error messages. The decorator itself was working correctly—the issue was with brittle test assumptions.

**Why it mattered:** Reinforced that tests should verify the intended behavior without making unnecessary assumptions about implementation details or library-specific formatting.

## August 2026 — OpenTelemetry Port Routing with Arize Phoenix

**Component:** `observa-mesh` (Chunk 2)

**Friction:** I initially assumed the standard OTLP HTTP port (`4318`), which led to repeated `ConnectionResetError` failures when sending telemetry to Arize Phoenix.

**Resolution:** Traced the connection issue to Phoenix's port configuration and found that its Web UI and OTLP HTTP receiver both use port `6006`. Updated the `OTLPSpanExporter` with the correct endpoint override, after which telemetry was routed successfully.

**Why it mattered:** Reinforced that standard OpenTelemetry defaults aren't universal—when integrating with a specific backend, its actual endpoint configuration needs to be verified rather than assumed.

## August 2026 — Decorator Integration Syntax Issues

**Component:** `observa-mesh` / `core-ingest` (Chunk 3)

**Friction:** Integrating the `@traced` decorator into existing pipeline files caused `IndentationError` and `SyntaxError` failures. The issues came from duplicate `def` statements and accidentally breaking docstring triple-quotes during copy-pasting.

**Resolution:** Cleaned up the affected function definitions and placed each decorator directly above its target function. After fixing the syntax and docstrings, the batch pipeline ran successfully.

**Why it mattered:** A small integration change can fail before the code even reaches its logic. It reinforced the importance of checking Python structure and syntax when modifying existing files.


## August 2026 — Validating Observability with Failure Injection

**Component:** `observa-mesh` (Chunk 4)

**Friction:** I needed to verify that the telemetry layer was doing more than measuring execution time—that it could actually capture unhandled pipeline failures without hiding the original traceback. This also depended on keeping ingestion strict (`strict=True`), so malformed data would fail loudly instead of being silently dropped.

**Resolution:** Built a failure-injection script, `inject_failure.py`, that fed intentionally corrupted LOBSTER CSV data into `core-ingest`. The `@traced` decorator intercepted the resulting `MalformedRowError`, marked the span as failed, and propagated the full traceback to the Arize Phoenix UI.

**Why it mattered:** This confirmed that the observability layer captures real pipeline failures while preserving the information needed to debug them.
