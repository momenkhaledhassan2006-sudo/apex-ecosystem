"""Tests for ingest.py -- Core-Ingest Chunk 1-2.

Run with: pytest test_ingest.py -v
"""

import polars as pl
import pytest
from pathlib import Path

from ingest import MalformedRowError, load_ticks

# Resolves to the absolute path of the core-ingest folder, guaranteeing the file is found
CURRENT_DIR = Path(__file__).resolve().parent
SAMPLE_PATH = CURRENT_DIR / "data" / "raw" / "sample_lobster_message.csv"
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


def test_trading_halt_event_type_7_accepted_and_invalid_halt_rejected(tmp_path: Path):
    csv_file = tmp_path / "halt.csv"
    csv_file.write_text(
        "34200.000000,7,0,0,-1,-1\n"
        "34205.000000,7,0,0,0,-1\n"
        "34210.000000,7,0,0,1,-1\n",
        encoding="utf-8",
    )
    df = load_ticks(csv_file, symbol=TEST_SYMBOL, date_str=TEST_DATE, strict=True)
    assert df.height == 3
    assert df["event_type"].to_list() == [7, 7, 7]

    bad_halt = tmp_path / "bad_halt.csv"
    bad_halt.write_text("34200.000000,7,0,10,500000,1\n", encoding="utf-8")
    with pytest.raises(MalformedRowError):
        load_ticks(bad_halt, symbol=TEST_SYMBOL, date_str=TEST_DATE, strict=True)


def test_equal_timestamps_preserve_fifo_order_and_reject_nonfinite_time(tmp_path: Path):
    tie_file = tmp_path / "ties.csv"
    tie_file.write_text(
        "34200.500000,1,101,100,500000,1\n"
        "34200.500000,4,102,50,500000,1\n"
        "34200.500000,3,103,50,500000,1\n",
        encoding="utf-8",
    )
    df = load_ticks(tie_file, symbol=TEST_SYMBOL, date_str=TEST_DATE, strict=True)
    assert df["order_id"].to_list() == [101, 102, 103]

    nan_file = tmp_path / "nan.csv"
    nan_file.write_text("nan,1,101,100,500000,1\n", encoding="utf-8")
    with pytest.raises(MalformedRowError):
        load_ticks(nan_file, symbol=TEST_SYMBOL, date_str=TEST_DATE, strict=True)