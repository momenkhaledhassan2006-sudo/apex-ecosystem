from __future__ import annotations

import re
import sys
import time
from collections import defaultdict
from pathlib import Path

import polars as pl
from opentelemetry import trace

REPO_ROOT = Path(__file__).resolve().parent
CORE_INGEST_DIR = REPO_ROOT / "services" / "core-ingest"
sys.path.insert(0, str(CORE_INGEST_DIR))

from apex_telemetry import configure_otlp_tracing, traced  # noqa: E402
from ingest import load_ticks  # noqa: E402
from partitioner import LakeConfig, write_partitioned_parquet  # noqa: E402

RAW_DIR = CORE_INGEST_DIR / "data" / "raw"
LAKE_DIR = CORE_INGEST_DIR / "data" / "lake"

# Matches LOBSTER message filenames such as: AAPL_2012-06-21_34200000_57600000_message_10.csv
FILENAME_PATTERN = re.compile(r"^([A-Z]+)_(\d{4}-\d{2}-\d{2})_.*_message_\d+\.csv$")


@traced
def process_partition(symbol: str, date_str: str, files: list[Path], lake_dir: Path = LAKE_DIR) -> int:
    """Ingest all raw files for a (symbol, date) partition and write once to avoid silent overwrites."""
    frames: list[pl.DataFrame] = []
    for file_path in sorted(files):
        print(f"\nProcessing: {symbol} on {date_str} (File: {file_path.name})")
        frames.append(load_ticks(file_path, symbol=symbol, date_str=date_str, strict=True))

    combined = pl.concat(frames, how="vertical").sort("time", maintain_order=True)
    config = LakeConfig(base_path=lake_dir)
    write_partitioned_parquet(combined, config)
    return combined.height


def main() -> int:
    if not RAW_DIR.exists():
        print(f"Error: {RAW_DIR} does not exist.")
        return 1

    grouped: dict[tuple[str, str], list[Path]] = defaultdict(list)
    for file_path in sorted(RAW_DIR.glob("*_message_*.csv")):
        match = FILENAME_PATTERN.match(file_path.name)
        if match:
            grouped[(match.group(1), match.group(2))].append(file_path)

    total_files = sum(len(v) for v in grouped.values())
    print(f"Found {total_files} LOBSTER message file(s) across {len(grouped)} (symbol, date) partition(s).")
    if total_files == 0:
        print(
            "No full LOBSTER files matching '<SYMBOL>_<YYYY-MM-DD>_*_message_<LEVEL>.csv' found in "
            f"{RAW_DIR}. (Only the sample fixture is tracked in Git.)"
        )
        return 0

    overall_start = time.perf_counter()
    failures = 0
    for (symbol, date_str), files in sorted(grouped.items()):
        t0 = time.perf_counter()
        try:
            n_rows = process_partition(symbol, date_str, files, lake_dir=LAKE_DIR)
            print(f"Success: {n_rows:,} rows partitioned for {symbol}/{date_str} in {time.perf_counter() - t0:.4f}s")
        except Exception as exc:
            failures += 1
            print(f"FAILED on {symbol}/{date_str}: {exc}")

    print(f"\nBatch processing complete in {time.perf_counter() - overall_start:.2f} seconds ({failures} failure(s)).")
    return 1 if failures else 0


if __name__ == "__main__":
    configure_otlp_tracing("core-ingest-batch")
    exit_code = main()
    trace.get_tracer_provider().force_flush()
    sys.exit(exit_code)
