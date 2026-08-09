"""
core-ingest / partitioner.py

Apex-Ecosystem, Core-Ingest, Chunk 3: Partition strictly-typed data by symbol 
and date, and write to a Parquet data lake using zstd compression.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import polars as pl
from apex_contracts import POLARS_TICK_SCHEMA

from apex_telemetry import traced

from apex_telemetry import traced

@dataclass(frozen=True)
class LakeConfig:
    base_path: Path

@traced
def write_partitioned_parquet(df: pl.DataFrame, config: LakeConfig) -> None:
 """
    Partition a typed Polars DataFrame into a Hive-style data lake.
    Organizes files by symbol and date with Zstandard compression.
    """ 
    
@dataclass(frozen=True)
class LakeConfig:
    """Strict configuration for the data lake output."""
    base_path: Path
    # Defaulting to Hive-style partitioning columns
    partition_cols: list[str] = field(default_factory=lambda: ["symbol", "date"])
    # Forced zstd compression for high-frequency trading data footprint optimization
    compression: str = "zstd"


class SchemaMismatchError(Exception):
    """Raised when the incoming DataFrame does not strictly match the canonical Tick schema."""
    pass


def write_partitioned_parquet(df: pl.DataFrame, config: LakeConfig) -> None:
    """
    Writes a DataFrame to a Hive-partitioned Parquet dataset.
    Enforces strict schema validation against apex_contracts before writing to 
    prevent polluting the lake with malformed data.
    """
    # 1. Strict Schema Validation
    df_schema = df.schema
    for col_name, expected_dtype in POLARS_TICK_SCHEMA.items():
        if col_name not in df_schema:
            raise SchemaMismatchError(f"Missing required column: '{col_name}'")
        
        if df_schema[col_name] != expected_dtype:
            raise SchemaMismatchError(
                f"Column '{col_name}' has wrong dtype. "
                f"Expected {expected_dtype}, got {df_schema[col_name]}"
            )

    # 2. Ensure the base data lake directory exists
    config.base_path.mkdir(parents=True, exist_ok=True)

    # 3. Write Partitioned Data via Polars native Parquet engine
    df.write_parquet(
        config.base_path,
        partition_by=config.partition_cols,
        compression=config.compression,
    )