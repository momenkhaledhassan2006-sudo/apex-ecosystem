# Roadmap

## The idea

Apex-Ecosystem is a set of small, individually-real services that together answer one question honestly: *given a stream of raw exchange data, can you reconstruct exactly what happened, store it without ever leaking future information into the past, and measure how fast and correct each piece is — with real numbers, not claims?* That's a data-engineering and systems problem before it's anything else, which is why it's built as one.

## Status: 1 of ~10 services started, chunk 2 of ~5 done on that one

**Done:**
- `services/core-ingest` — typed, validated ingestion of raw order-message data (this repo, right now).

**Next, in order:**
1. Partition the ingested data into a compressed, queryable columnar store (Parquet), organized by symbol and date.
2. Add microsecond-precision tracing across this pipeline, so "how fast is this" is a measured number (p50/p99 latency), not a guess.
3. Build a feature store with a provable point-in-time-correctness guarantee — a test suite that proves no downstream consumer can ever accidentally receive a value from after the moment it asked about.
4. Reconstruct the full limit order book from raw order events, first for correctness, then optimized for speed (cache-aligned, JIT-compiled).
5. Layer an event-driven backtesting engine on top, reporting risk metrics corrected for the common ways naive backtests lie to you (overfitting from testing too many variants, unrealistic fills that ignore real order-book depth).

## Why this shape

Each service is scoped to be independently real and useful — `core-ingest` doesn't need the feature store to exist to be worth building well, and it isn't waiting on anything downstream to be tested properly. The output of each one becomes the tested, trusted input to the next, so the connections between services are the actual point, not an afterthought bolted on at the end.

## Why I'm building it

The end target is quantitative-systems and data-engineering work specifically — the same low-latency, correctness-first engineering discipline shows up whether the consumer of this pipeline is a trading strategy or any other latency-sensitive, correctness-critical system. The specific domain (limit order books, backtesting) is the sharpest way I know to force myself to build every piece to a standard where "it mostly works" isn't good enough — a wrong reconstruction or a leaky feature store doesn't fail loudly, it fails by quietly giving you a confident wrong answer, which is exactly the kind of mistake worth learning to systematically prevent.
