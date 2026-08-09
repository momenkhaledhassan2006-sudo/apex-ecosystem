"""
core-ingest / ingest.py

Apex-Ecosystem, Core-Ingest, Chunk 1-2: parse raw LOBSTER-format order-message
files into a strictly-typed Polars DataFrame, coercing dtypes and flagging
malformed rows explicitly rather than silently dropping them.

LOBSTER message file columns (per LOBSTER's own documentation):
    time       : seconds after midnight, decimal precision to the
                 microsecond (float)
    event_type : int, one of {1,2,3,4,5,7}
                 1 = new limit order submission
                 2 = partial cancellation
                 3 = total deletion
                 4 = visible limit order execution
                 5 = hidden limit order execution
                 7 = trading halt indicator
    order_id   : int, exchange order reference number
    size       : int, number of shares
    price      : int, price in units of 1/10000 dollar (LOBSTER convention)
    direction  : int, -1 = sell, 1 = buy

Note: confirm the exact sign convention for `direction` against LOBSTER's
official readme once you're working against a real downloaded sample --
this demo uses the commonly documented convention, but LOBSTER's docs are
the ground truth, not this comment.

Usage:
    python ingest.py data/raw/sample_lobster_message.csv
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path

import polars as pl

from dataclasses import dataclass
from typing import List
from apex_telemetry import traced

@dataclass
class MalformedRow:
    line_number: int
    raw_line: str
    reason: str

class MalformedRowError(Exception):
    """Raised when strict validation fails on malformed LOBSTER data."""
    def __init__(self, message: str, malformed_rows: list[MalformedRow] = None):
        super().__init__(message)
        self.malformed_rows = malformed_rows or []

from apex_contracts import POLARS_TICK_SCHEMA

COLUMN_NAMES = ["time", "event_type", "order_id", "size", "price", "direction"]
RAW_SCHEMA = {k: v for k, v in POLARS_TICK_SCHEMA.items() if k not in ("symbol", "date")}

from apex_contracts import POLARS_TICK_SCHEMA

COLUMN_NAMES = ["time", "event_type", "order_id", "size", "price", "direction"]
RAW_SCHEMA = {k: v for k, v in POLARS_TICK_SCHEMA.items() if k not in ("symbol", "date")}

# Re-add the validation constants here:
VALID_EVENT_TYPES = {1, 2, 3, 4, 5, 7}
VALID_DIRECTIONS = {-1, 1}
# ---------------------------------------------------------------------------
# Loader
# ---------------------------------------------------------------------------
@traced
def load_ticks(path: str | Path, symbol: str, date_str: str, strict: bool = False) -> pl.DataFrame:

    """Parse a raw LOBSTER message CSV into a strictly-typed Polars
    DataFrame.

    Malformed rows (wrong column count, non-numeric fields, an event_type or
    direction outside the values LOBSTER actually documents) are never
    silently dropped. They're collected and reported via `.malformed_rows`
    on the returned DataFrame's metadata dict... except Polars DataFrames
    don't carry arbitrary metadata, so instead: this function always prints
    a one-line summary of anything malformed, and if `strict=True` it raises
    `MalformedRowError` (carrying every malformed row) instead of returning
    a partial frame -- so a caller can choose "warn and continue" or
    "fail loudly", but can never accidentally get a silently-truncated
    result.

    Appends `symbol` and `date` columns to the resulting DataFrame based on the 
    provided arguments, strictly cast to pl.String and pl.Date.

    Returns a DataFrame of only the rows that parsed and validated cleanly.
    """
    path = Path(path)
    good_rows: list[tuple] = []
    malformed: list[MalformedRow] = []

    with path.open("r") as f:
        for line_number, raw_line in enumerate(f, start=1):
            raw_line = raw_line.rstrip("\n")
            if not raw_line.strip():
                continue

            fields = raw_line.split(",")
            if len(fields) != len(COLUMN_NAMES):
                malformed.append(
                    MalformedRow(
                        line_number,
                        raw_line,
                        f"expected {len(COLUMN_NAMES)} columns, got {len(fields)}",
                    )
                )
                continue

            try:
                time_val = float(fields[0])
                event_type = int(fields[1])
                order_id = int(fields[2])
                size = int(fields[3])
                price = int(fields[4])
                direction = int(fields[5])
            except ValueError as exc:
                malformed.append(MalformedRow(line_number, raw_line, f"non-numeric field ({exc})"))
                continue

            if event_type not in VALID_EVENT_TYPES:
                malformed.append(
                    MalformedRow(line_number, raw_line, f"event_type {event_type} not in {VALID_EVENT_TYPES}")
                )
                continue
            if direction not in VALID_DIRECTIONS:
                malformed.append(
                    MalformedRow(line_number, raw_line, f"direction {direction} not in {VALID_DIRECTIONS}")
                )
                continue
            if size <= 0 or price <= 0:
                malformed.append(MalformedRow(line_number, raw_line, "non-positive size or price"))
                continue

            good_rows.append((time_val, event_type, order_id, size, price, direction))

    if malformed:
        print(f"[ingest] flagged {len(malformed)} malformed row(s) out of "
              f"{len(good_rows) + len(malformed)} total:")
        for row in malformed[:10]:
            print(f"    line {row.line_number}: {row.reason} -> {row.raw_line!r}")
        if len(malformed) > 10:
            print(f"    ... and {len(malformed) - 10} more")
        if strict:
                raise MalformedRowError(f"Strict mode enabled: {len(malformed)} malformed rows detected.", malformed)

    df = pl.DataFrame(good_rows, schema=RAW_SCHEMA, orient="row")
    
    # Append strictly typed partition columns
    df = df.with_columns([
        pl.lit(symbol).cast(pl.String).alias("symbol"),
        pl.lit(date_str).str.strptime(pl.Date, "%Y-%m-%d").alias("date")
    ])
    
    return df.sort("time")

# ---------------------------------------------------------------------------
# Demo entry point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    csv_path = sys.argv[1] if len(sys.argv) > 1 else "data/raw/sample_lobster_message.csv"
    # Using dummy symbol and date for the demo execution
    df = load_ticks(csv_path, symbol="AAPL", date_str="2012-06-21")
    print(f"\n[ingest] loaded {df.height} clean rows, schema:")
    print(df.schema)
    print(f"\n[ingest] first few rows:")
    print(df.head())
