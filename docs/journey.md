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


**Friction:** The `Tick` schema was hardcoded inside `core-ingest`, making it difficult to maintain consistently across the project.

**Resolution:** Extracted the schema into `apex_contracts`, set up as an editable local package under `packages/apex_contracts`. This gives the project a single source of truth for the `Tick` schema across all services.
