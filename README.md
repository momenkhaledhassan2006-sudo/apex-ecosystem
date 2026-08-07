# Apex-Ecosystem

A monorepo of small, connected data-engineering and systems services, built one tested, working piece at a time. Currently: a typed ingestion pipeline for high-frequency exchange order data. Growing into: a point-in-time-correct feature store, a low-latency limit-order-book reconstruction engine, and an observability layer tying them together.

## What's actually running right now

**`services/core-ingest`** — parses raw exchange order-message files (LOBSTER format: microsecond-precision timestamps, order lifecycle events, price/size/direction) into a strictly-typed [Polars](https://pola.rs/) DataFrame.

- Every row is validated against an explicit schema (correct column count, numeric fields, in-range event-type and direction codes, positive size/price) before it's accepted.
- Malformed rows are never silently dropped — they're collected, logged with the specific reason, and (in `strict=True` mode) raised as a `MalformedRowError` carrying every bad row found, not just the first.
- Containerized: `docker compose -f infra/docker-compose.yml up` builds the service and runs its test suite.

```bash
cd services/core-ingest
pip install -r requirements.txt
python3 ingest.py data/raw/sample_lobster_message.csv   # run it directly
python3 -m pytest test_ingest.py -v                       # or run the tests
```

Sample output against the included demo file (8 rows, 1 deliberately malformed, to exercise the validation path):

```
[ingest] flagged 1 malformed row(s) out of 8 total:
    line 5: non-numeric field (could not convert string to float: 'BADROW') -> 'BADROW,x,not_a_number,abc,price,1'

[ingest] loaded 7 clean rows, schema:
Schema({'time': Float64, 'event_type': Int64, 'order_id': Int64, 'size': Int64, 'price': Int64, 'direction': Int64})
```

## Known limitations, stated plainly

- The included sample data is a small hand-built demo file so the pipeline is runnable with zero setup. It hasn't yet been run against a full real LOBSTER sample day (that's the very next step — see `ROADMAP.md`).
- `direction`'s sign convention (currently: -1 = sell, 1 = buy) is implemented per LOBSTER's commonly documented convention but not yet cross-checked against a real downloaded sample's official readme — flagged in the code as a specific thing to verify, not assumed silently correct.
- No performance benchmarking yet. The eventual point of this pipeline is to feed a sub-millisecond order-book reconstruction engine, so throughput will matter — it doesn't yet, at this size of data, and this README won't claim a number until one is actually measured.

## Where this is going

This is chunk 1-2 of a larger, multi-service plan — a limit-order-book reconstruction engine, a point-in-time-correct feature store, and a backtesting engine layered on top of this ingestion pipeline, aimed at production-grade data-engineering and quantitative-systems work. Full plan, reasoning, and the math behind it: [`ROADMAP.md`](./ROADMAP.md).

## Stack

Python, Polars, Docker, pytest — growing to include Redis, a Kafka-compatible event stream, and OpenTelemetry-based tracing as the next services come online.
