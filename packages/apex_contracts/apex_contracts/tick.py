from datetime import date
from pydantic import BaseModel, Field
import polars as pl

class Tick(BaseModel):
    """Canonical schema for a single LOBSTER limit order book message event."""
    time: float = Field(..., description="Seconds after midnight")
    event_type: int = Field(..., description="1:New, 2:Cancel, 3:Delete, 4:Exec, 5:Hidden, 7:Halt")
    order_id: int
    size: int
    price: int = Field(..., description="Price in units of 1/10000 USD")
    direction: int = Field(..., description="-1: Sell, 1: Buy")
    symbol: str
    date: date

# Standard Polars Schema mapping exported for ingest pipelines
POLARS_TICK_SCHEMA = {
    "time": pl.Float64,
    "event_type": pl.Int64,
    "order_id": pl.Int64,
    "size": pl.Int64,
    "price": pl.Int64,
    "direction": pl.Int64,
    "symbol": pl.String,
    "date": pl.Date,
}