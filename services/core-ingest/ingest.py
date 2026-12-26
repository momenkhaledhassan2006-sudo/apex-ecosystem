"""
core-ingest / ingest.py

Apex-Ecosystem, Core-Ingest, Chunk 1-2: parse raw LOBSTER-format order-message
files into a strictly-typed Polars DataFrame, coercing dtypes and flagging
malformed rows explicitly rather than silently dropping them.

LOBSTER message file columns (per services/core-ingest/data/raw/LOBSTER_SampleFiles_ReadMe.txt):
    time       : seconds after midnight, decimal precision to the nanosecond (float in [0, 86400))
    event_type : int, one of {1, 2, 3, 4, 5, 7}
                 1 = new limit order submission
                 2 = partial cancellation
                 3 = total deletion
                 4 = visible limit order execution
                 5 = hidden limit order execution
                 7 = trading halt indicator (size == 0, price in {-1, 0, 1})
    order_id   : int, exchange order reference number (0 for hidden/halt messages)
    size       : int, number of shares (> 0 for event_type in {1..5}; 0 for halt type 7)
    price      : int, price in units of 1/10000 USD (> 0 for {1..5}; {-1, 0, 1} for halt type 7)
    direction  : int, -1 = sell limit order, 1 = buy limit order

Usage:
    python services/core-ingest/ingest.py services/core-ingest/data/raw/sample_lobster_message.csv
"""

from __future__ import annotations

import math
import sys
from dataclasses import dataclass
from pathlib import Path

import polars as pl
from apex_contracts import POLARS_TICK_SCHEMA
from apex_telemetry import traced

COLUMN_NAMES = ["time", "event_type", "order_id", "size", "price", "direction"]
RAW_SCHEMA = {k: v for k, v in POLARS_TICK_SCHEMA.items() if k not in ("symbol", "date")}

VALID_EVENT_TYPES = {1, 2, 3, 4, 5, 7}
VALID_DIRECTIONS = {-1, 1}
VALID_HALT_PRICES = {-1, 0, 1}


@dataclass(frozen=True)
class MalformedRow:
    line_number: int
    raw_line: str
    reason: str


class MalformedRowError(Exception):
    """Raised when strict validation fails on malformed LOBSTER data."""

    def __init__(self, message: str, malformed_rows: list[MalformedRow] | None = None):
        super().__init__(message)
        self.malformed_rows = malformed_rows or []


# ---------------------------------------------------------------------------
# Loader
# ---------------------------------------------------------------------------
@traced
def load_ticks(path: str | Path, symbol: str, date_str: str, strict: bool = False) -> pl.DataFrame:
    """Parse a raw LOBSTER message CSV into a strictly-typed Polars DataFrame.

    Malformed rows (wrong column count, non-numeric fields, non-finite or
    out-of-day timestamps, invalid event_type/direction, or invalid size/price
    for the message type) are never silently dropped. This function always logs
    a summary of malformed rows, and when ``strict=True`` it raises
    ``MalformedRowError`` carrying every ``MalformedRow``.

    Appends ``symbol`` (``pl.String``) and ``date`` (``pl.Date``) columns and
    returns rows stably sorted by ``time`` (preserving FIFO order on ties).
    """
    path = Path(path)
    good_rows: list[tuple] = []
    malformed: list[MalformedRow] = []

    with path.open("r", encoding="utf-8") as f:
        for line_number, raw_line in enumerate(f, start=1):
            raw_line = raw_line.rstrip("\r\n")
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

            if not math.isfinite(time_val) or not (0.0 <= time_val < 86400.0):
                malformed.append(
                    MalformedRow(line_number, raw_line, f"time {time_val} outside [0, 86400)")
                )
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
            if event_type == 7:
                # Per LOBSTER specification: trading halt messages have size == 0 and price in {-1, 0, 1}
                if size != 0 or price not in VALID_HALT_PRICES:
                    malformed.append(
                        MalformedRow(
                            line_number,
                            raw_line,
                            f"invalid trading halt fields (size={size}, price={price})",
                        )
                    )
                    continue
            else:
                if size <= 0 or price <= 0:
                    malformed.append(MalformedRow(line_number, raw_line, "non-positive size or price"))
                    continue

            good_rows.append((time_val, event_type, order_id, size, price, direction))

    if malformed:
        print(
            f"[ingest] flagged {len(malformed)} malformed row(s) out of "
            f"{len(good_rows) + len(malformed)} total:"
        )
        for row in malformed[:10]:
            print(f"    line {row.line_number}: {row.reason} -> {row.raw_line!r}")
        if len(malformed) > 10:
            print(f"    ... and {len(malformed) - 10} more")
        if strict:
            raise MalformedRowError(
                f"Strict mode enabled: {len(malformed)} malformed rows detected.", malformed
            )

    df = pl.DataFrame(good_rows, schema=RAW_SCHEMA, orient="row")

    # Append strictly typed partition columns
    df = df.with_columns(
        [
            pl.lit(symbol).cast(pl.String).alias("symbol"),
            pl.lit(date_str).str.strptime(pl.Date, "%Y-%m-%d").alias("date"),
        ]
    )

    # maintain_order=True preserves FIFO exchange sequence for equal timestamps
    return df.sort("time", maintain_order=True)


# ---------------------------------------------------------------------------
# Demo entry point
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    default_sample = Path(__file__).resolve().parent / "data" / "raw" / "sample_lobster_message.csv"
    csv_path = Path(sys.argv[1]) if len(sys.argv) > 1 else default_sample
    df = load_ticks(csv_path, symbol="AAPL", date_str="2012-06-21")
    print(f"\n[ingest] loaded {df.height} clean rows, schema:")
    print(df.schema)
    print("\n[ingest] first few rows:")
    print(df.head())
