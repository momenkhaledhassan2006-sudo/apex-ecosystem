"""
core-ingest / lazy_query.py

Apex-Ecosystem, Core-Ingest, Chunk 5: Lazy Out-of-Core Query.
Proves the ability to query larger-than-RAM datasets using Polars LazyFrames,
predicate/projection pushdown, and streaming execution.
Calculates the Volume Weighted Average Price (VWAP) for ALL symbols in the lake.
"""

import time
from pathlib import Path
import polars as pl

CURRENT_DIR = Path(__file__).resolve().parent
LAKE_DIR = CURRENT_DIR / "data" / "lake"

def run_lazy_benchmark():
    if not LAKE_DIR.exists():
        print(f"Error: Data lake not found at {LAKE_DIR}")
        return

    print("🚀 Initializing LazyFrame computational graph...")
    
    # 1. Initialize Lazy Scanner (Hive Partitioning parses the 'symbol' from the folder structure)
    lake_path = str(LAKE_DIR / "**" / "*.parquet")
    lazy_df = pl.scan_parquet(lake_path, hive_partitioning=True)

    # 2. Build the Query Plan (Multi-Ticker VWAP)
    query = (
        lazy_df
        # Predicate Pushdown: Only load Execution events (4=Visible, 5=Hidden)
        .filter(pl.col("event_type").is_in([4, 5]))
        # Projection Pushdown: Load ONLY the columns we need
        .select([
            pl.col("symbol"), 
            pl.col("price"),
            pl.col("size")
        ])
        # Math: Price * Size
        .with_columns([
            (pl.col("price") * pl.col("size")).alias("total_value")
        ])
        # Aggregation: Group by ticker to get VWAP for everything in the lake
        .group_by("symbol")
        .agg([
            (pl.col("total_value").sum() / pl.col("size").sum()).alias("VWAP_raw")
        ])
        # Sort alphabetically so the output is clean
        .sort("symbol")
    )

    print("\n=== QUERY EXECUTION PLAN ===")
    print("Notice 'PROJECT' and 'SELECTION' are still active at the disk layer.")
    print("-" * 40)
    print(query.explain())
    print("-" * 40)

    # 3. Execute Out-of-Core (Streaming)
    print("\n⚡ Executing streaming query across ALL datasets (RAM usage flatlined)...")
    start_time = time.perf_counter()
    
    # engine="streaming" forces batched execution for larger-than-RAM datasets
    result_df = query.collect(engine="streaming")
    
    elapsed = time.perf_counter() - start_time

    # 4. Format Output
    # Convert from 1/10000ths of a cent to actual dollars
    result_df = result_df.with_columns(
        (pl.col("VWAP_raw") / 10000).round(2).alias("VWAP_USD")
    )

    print(f"✅ Query Complete in {elapsed:.4f} seconds!\n")
    print("📊 Multi-Ticker VWAP Results:")
    for row in result_df.iter_rows(named=True):
        print(f"  - {row['symbol']}: ${row['VWAP_USD']:.2f}")

if __name__ == "__main__":
    run_lazy_benchmark()