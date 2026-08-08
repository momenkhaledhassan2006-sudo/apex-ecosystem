"""Tests for ingest.py -- Core-Ingest Chunk 1-2.

Run with: pytest test_ingest.py -v
"""
from pathlib import Path

# Resolve sample path relative to test_ingest.py location
SAMPLE_PATH = Path(__file__).parent / "data/raw/sample_lobster_message.csv"
TEST_SYMBOL = "AAPL"
TEST_DATE = "2012-06-21"


import polars as pl
import pytest

from ingest import MalformedRowError, load_ticks

SAMPLE_PATH = "data/raw/sample_lobster_message.csv"
TEST_SYMBOL = "AAPL"
TEST_DATE = "2012-06-21"


def test_loads_clean_rows_with_correct_schema():
    df = load_ticks(SAMPLE_PATH, symbol=TEST_SYMBOL, date_str=TEST_DATE)
    
    # Core LOBSTER columns
    assert df.schema["time"] == pl.Float64
    assert df.schema["event_type"] == pl.Int64
    assert df.schema["order_id"] == pl.Int64
    assert df.schema["size"] == pl.Int64
    assert df.schema["price"] == pl.Int64
    assert df.schema["direction"] == pl.Int64
    
    # New partition columns
    assert df.schema["symbol"] == pl.String
    assert df.schema["date"] == pl.Date


def test_malformed_row_is_flagged_not_silently_dropped():
    # the sample file has exactly one deliberately malformed row (line 5);
    # confirm it's excluded from the clean result...
    df = load_ticks(SAMPLE_PATH, symbol=TEST_SYMBOL, date_str=TEST_DATE, strict=False)
    assert df.height == 7  # 8 total rows, 1 malformed

    # ...and confirm strict mode surfaces it loudly instead of swallowing it
    with pytest.raises(MalformedRowError) as exc_info:
        load_ticks(SAMPLE_PATH, symbol=TEST_SYMBOL, date_str=TEST_DATE, strict=True)
    assert exc_info.value.malformed_rows[0].line_number == 5


def test_output_is_sorted_by_time():
    df = load_ticks(SAMPLE_PATH, symbol=TEST_SYMBOL, date_str=TEST_DATE)
    times = df["time"].to_list()
    assert times == sorted(times)


def test_direction_values_are_valid():
    df = load_ticks(SAMPLE_PATH, symbol=TEST_SYMBOL, date_str=TEST_DATE)
    assert set(df["direction"].unique().to_list()).issubset({-1, 1})