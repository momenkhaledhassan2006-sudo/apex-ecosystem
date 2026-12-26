"""
core-ingest / lazy_query.py

Apex-Ecosystem, Core-Ingest, Chunk 5: Lazy Out-of-Core Query.
Demonstrates querying Hive-partitioned Parquet datasets using Polars LazyFrames,
predicate/projection pushdown, and streaming execution to compute multi-ticker
Volume Weighted Average Price (VWAP) over execution events.
"""

from __future__ import annotations

import time
from pathlib import Path

import polars as pl

CURRENT_DIR = Path(__file__).resolve().parent
LAKE_DIR = CURRENT_DIR / "data" / "lake"


def build_vwap_query(lake_dir: Path = LAKE_DIR) -> pl.LazyFrame:
    """Build a lazy multi-ticker VWAP query over execution events (types 4 and 5)."""
    lake_path = str(lake_dir / "**" / "*.parquet")
    lazy_df = pl.scan_parquet(lake_path, hive_partitioning=True)

    return (
        lazy_df
        # Predicate Pushdown: Only load execution events (4=Visible, 5=Hidden)
        .filter(pl.col("event_type").is_in([4, 5]))
        # Projection Pushdown: Load only the columns required for VWAP
        .select([pl.col("symbol"), pl.col("price"), pl.col("size")])
        # Cast to Float64 before multiplying to avoid Int64 overflow on multi-year lakes
        .with_columns(
            (pl.col("price").cast(pl.Float64) * pl.col("size").cast(pl.Float64)).alias("total_value"),
            pl.col("size").cast(pl.Float64).alias("size_f64"),
        )
        .group_by("symbol")
        .agg((pl.col("total_value").sum() / pl.col("size_f64").sum()).alias("VWAP_raw"))
        .sort("symbol")
    )


def run_lazy_benchmark(lake_dir: Path = LAKE_DIR) -> pl.DataFrame | None:
    if not lake_dir.exists():
        print(f"Error: Data lake not found at {lake_dir}")
        return None

    print("Initializing LazyFrame computational graph...")
    query = build_vwap_query(lake_dir)

    print("\n=== QUERY EXECUTION PLAN ===")
    print("Notice 'PROJECT' and 'SELECTION' are pushed down to the Parquet scan.")
    print("-" * 40)
    print(query.explain())
    print("-" * 40)

    print("\nExecuting query via Polars streaming engine...")
    start_time = time.perf_counter()
    result_df = query.collect(engine="streaming")
    elapsed = time.perf_counter() - start_time

    # Convert from 1/10000ths of a dollar (LOBSTER convention) to USD
    result_df = result_df.with_columns((pl.col("VWAP_raw") / 10000.0).round(2).alias("VWAP_USD"))

    print(f"Query complete in {elapsed:.4f} seconds.\n")
    print("Multi-Ticker VWAP Results:")
    for row in result_df.iter_rows(named=True):
        print(f"  - {row['symbol']}: ${row['VWAP_USD']:.2f}")
    return result_df


if __name__ == "__main__":
    run_lazy_benchmark()
