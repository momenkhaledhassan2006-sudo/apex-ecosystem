"""Tests for partitioner.py -- Core-Ingest Chunk 3.

Run with: pytest test_partitioner.py -v
"""

from datetime import date
from pathlib import Path

import polars as pl
import pytest

from partitioner import LakeConfig, SchemaMismatchError, write_partitioned_parquet


def get_valid_df() -> pl.DataFrame:
    """Helper fixture to generate a valid DataFrame matching apex_contracts."""
    return pl.DataFrame(
        {
            "time": [34200.0, 34200.1],
            "event_type": [1, 4],
            "order_id": [12345, 12346],
            "size": [100, 200],
            "price": [1500000, 1500500],
            "direction": [1, -1],
            "symbol": ["AAPL", "AAPL"],
            "date": [date(2012, 6, 21), date(2012, 6, 21)],
        }
    )


def test_write_partitioned_parquet_success(tmp_path: Path):
    """Proves a valid DataFrame is successfully written into Hive partitions."""
    df = get_valid_df()
    config = LakeConfig(base_path=tmp_path)
    
    write_partitioned_parquet(df, config)
    
    # Verify Hive partition structure: base_path / symbol=AAPL / date=2012-06-21
    expected_partition_dir = tmp_path / "symbol=AAPL" / "date=2012-06-21"
    assert expected_partition_dir.exists(), "Hive partition directory was not created."
    
    # Verify the compressed Parquet file actually exists inside
    parquet_files = list(expected_partition_dir.glob("*.parquet"))
    assert len(parquet_files) > 0, "No Parquet file found in the partition."


def test_write_partitioned_parquet_missing_column(tmp_path: Path):
    """Proves dropping a required column triggers our custom SchemaMismatchError."""
    # Deliberately drop the 'price' column
    df = get_valid_df().drop("price")
    config = LakeConfig(base_path=tmp_path)
    
    with pytest.raises(SchemaMismatchError, match="Missing required column: 'price'"):
        write_partitioned_parquet(df, config)


def test_write_partitioned_parquet_wrong_dtype(tmp_path: Path):
    """Proves providing the correct column with the wrong dtype triggers the error."""
    # Deliberately cast 'price' from Int64 to Float64
    df = get_valid_df().with_columns(pl.col("price").cast(pl.Float64))
    config = LakeConfig(base_path=tmp_path)
    
    with pytest.raises(SchemaMismatchError, match="Column 'price' has wrong dtype"):
        write_partitioned_parquet(df, config)


def test_write_partitioned_parquet_is_traced_and_vwap_query_matches(tmp_path: Path):
    from lazy_query import build_vwap_query

    assert hasattr(write_partitioned_parquet, "__wrapped__"), "write_partitioned_parquet must be @traced"
    df = get_valid_df()
    write_partitioned_parquet(df, LakeConfig(base_path=tmp_path))

    # Only row 1 is an execution (event_type == 4, price=1500500, size=200) -> VWAP_raw == 1500500.0
    res = build_vwap_query(tmp_path).collect(engine="streaming")
    assert res.height == 1
    assert res["symbol"][0] == "AAPL"
    assert res["VWAP_raw"][0] == pytest.approx(1500500.0)
    