"""
core-ingest / lazy_query.py

Apex-Ecosystem, Core-Ingest, Chunk 5: Lazy Out-of-Core Query.
Proves the ability to query larger-than-RAM datasets using Polars LazyFrames,
Hive partition pruning, predicate/projection pushdown, and streaming execution.
Calculates the Volume Weighted Average Price (VWAP) for AAPL executions.
"""

import time
from pathlib import Path
import polars as pl

# Resolve paths
CURRENT_DIR = Path(__file__).resolve().parent
LAKE_DIR = CURRENT_DIR / "data" / "lake"

def run_lazy_benchmark():
    if not LAKE_DIR.exists():
        print(f"Error: Data lake not found at {LAKE_DIR}")
        return

    print("🚀 Initializing LazyFrame computational graph...")
    
    # 1. Initialize Lazy Scanner with Hive Partitioning enabled
    # We use a glob pattern to match all parquet files in the lake
    lake_path = str(LAKE_DIR / "**" / "*.parquet")
    
    lazy_df = pl.scan_parquet(lake_path, hive_partitioning=True)

    # 2. Build the Query Plan
    # Filter 1: Partition Pruning (Only load AAPL, skip AMZN, GOOG, etc.)
    # Filter 2: Predicate Pushdown (Only load Execution events: 4=Visible, 5=Hidden)
    query = (
        lazy_df
        .filter(pl.col("symbol") == "AAPL")
        .filter(pl.col("event_type").is_in([4, 5]))
        .select([
            pl.col("price"),
            pl.col("size")
        ])
        .with_columns([
            (pl.col("price") * pl.col("size")).alias("total_value")
        ])
        .select([
            (pl.col("total_value").sum() / pl.col("size").sum()).alias("VWAP_raw")
        ])
    )

    print("\n=== QUERY EXECUTION PLAN ===")
    print("Notice 'PROJECT' (Projection Pushdown) and 'SELECTION' (Predicate Pushdown).")
    print("These optimizations occur at the disk level before data enters RAM.")
    print("-" * 40)
    print(query.explain())
    print("-" * 40)

    # 3. Execute Out-of-Core (Streaming)
    print("\n⚡ Executing streaming query (RAM usage flatlined)...")
    start_time = time.perf_counter()
    
    # engine="streaming" forces batched execution for larger-than-RAM datasets
    result_df = query.collect(engine="streaming")
    
    elapsed = time.perf_counter() - start_time

    # LOBSTER prices are in 1/10000ths of a cent, divide by 10000 for actual dollar format
    vwap_value = result_df["VWAP_raw"][0] / 10000

    print(f"✅ Query Complete in {elapsed:.4f} seconds!")
    print(f"📊 AAPL VWAP: ${vwap_value:.2f}")

if __name__ == "__main__":
    run_lazy_benchmark()