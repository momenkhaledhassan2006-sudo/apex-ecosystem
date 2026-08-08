"""
core-ingest / benchmark_compression.py

Apex-Ecosystem, Core-Ingest, Chunk 4: Compression benchmark.
Measures write latency and physical disk footprint for uncompressed, 
snappy, and zstd Parquet formats across the entire raw dataset.
"""

import sys
import time
import shutil
import re
from pathlib import Path
import polars as pl

# Ensure Python can find our core-ingest modules
CURRENT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(CURRENT_DIR))

from ingest import load_ticks

RAW_DIR = CURRENT_DIR / "data" / "raw"
BENCHMARK_DIR = CURRENT_DIR / "data" / "benchmark"
FILENAME_PATTERN = re.compile(r"^([A-Z]+)_(\d{4}-\d{2}-\d{2})_.*_message_\d+\.csv$")

def run_benchmark() -> None:
    if not RAW_DIR.exists():
        print(f"Error: {RAW_DIR} not found.")
        return

    message_files = list(RAW_DIR.glob("*_message_*.csv"))
    if not message_files:
        print("No message files found to benchmark.")
        return

    print(f"Loading {len(message_files)} files into a single massive DataFrame...")
    
    dataframes = []
    total_raw_size_bytes = 0

    # Load everything into memory
    for file_path in message_files:
        match = FILENAME_PATTERN.match(file_path.name)
        if match:
            symbol, date_str = match.groups()
            total_raw_size_bytes += file_path.stat().st_size
            df = load_ticks(file_path, symbol=symbol, date_str=date_str, strict=True)
            dataframes.append(df)
            
    # Concatenate all individual dataframes into one giant dataframe
    giant_df = pl.concat(dataframes)
    raw_size_mb = total_raw_size_bytes / (1024 * 1024)
    
    print(f"✅ Loaded {giant_df.height:,} total rows.")
    print(f"💾 Total Raw CSV Size on Disk: {raw_size_mb:.2f} MB\n")
    
    configs = [
        {"name": "uncompressed", "compression": "uncompressed"},
        {"name": "snappy", "compression": "snappy"},
        {"name": "zstd", "compression": "zstd"},
    ]

    # Clean the benchmark directory for a fresh run
    if BENCHMARK_DIR.exists():
        shutil.rmtree(BENCHMARK_DIR)
    BENCHMARK_DIR.mkdir(parents=True)

    results = []
    print("Starting heavy write benchmarks (this will spike your CPU)...\n")

    for config in configs:
        out_path = BENCHMARK_DIR / f"{config['name']}.parquet"
        
        # Time only the disk-write phase
        start_time = time.perf_counter()
        giant_df.write_parquet(
            out_path,
            compression=config["compression"],
            row_group_size=100_000 
        )
        elapsed = time.perf_counter() - start_time
        size_mb = out_path.stat().st_size / (1024 * 1024)
        
        results.append({
            "Compression": config["name"],
            "Write Time (s)": elapsed,
            "Size (MB)": size_mb
        })
        print(f"[{config['name']}] Write: {elapsed:.4f}s | Disk Size: {size_mb:.2f} MB")

    print("\n=== CHUNK 4 BENCHMARK REPORT ===")
    print(f"Total Rows: {giant_df.height:,}")
    print(f"Raw CSV Size: {raw_size_mb:.2f} MB")
    print("| Compression | Write Time (s) | Size (MB) | Size Reduction (%) |")
    print("|---|---|---|---|")
    
    for res in results:
        reduction = ((raw_size_mb - res['Size (MB)']) / raw_size_mb) * 100
        print(f"| {res['Compression']} | {res['Write Time (s)']:.4f} | {res['Size (MB)']:.2f} | {reduction:.1f}% |")

if __name__ == "__main__":
    run_benchmark()