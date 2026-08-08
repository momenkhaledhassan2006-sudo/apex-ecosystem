# Core-Ingest Chunk 4: Compression Benchmark (2.57M Rows)

- **Total Rows:** 2,571,287
- **Raw CSV Size:** 101.03 MB

| Compression | Write Time (s) | Size (MB) | Size Reduction (%) |
|---|---|---|---|
| uncompressed | 0.0853 | 40.76 | 59.7% |
| snappy | 0.0955 | 32.26 | 68.1% |
| zstd | 0.1036 | 22.16 | 78.1% |

# Core-Ingest Chunk 5: Larger-than-RAM Lazy Query Benchmark
- **Query:** Multi-Ticker VWAP on Execution Events (AAPL, AMZN, GOOG, INTC, MSFT).
- **Optimizations Proved:** Predicate Pushdown, Projection Pushdown, and Out-of-Core Streaming (`engine="streaming"`).
- **Execution Time:** 0.0156 seconds
- **Result:** Aggregated 5 equities seamlessly without loading the full dataset into RAM.
- 