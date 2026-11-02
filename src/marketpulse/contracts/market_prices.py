"""Authoritative schema and business key for the Raw ``market_prices`` dataset.

Single source of truth for the contract documented in
docs/data-contracts/market_prices.md. Both ``marketpulse.ingestion.validation``
and ``marketpulse.transform.bronze`` import ``SCHEMA`` and ``BUSINESS_KEY``
from here rather than redeclaring them, so the three previously independent
copies (two validators plus the markdown table) collapse to one code-level
definition that the markdown table describes.
"""

from __future__ import annotations

from typing import Final

import polars as pl

__all__ = ["BUSINESS_KEY", "NULLABLE_COLUMNS", "SCHEMA"]

SCHEMA: Final = pl.Schema(
    {
        "symbol": pl.String(),
        "trade_date": pl.Date(),
        "open": pl.Float64(),
        "high": pl.Float64(),
        "low": pl.Float64(),
        "close": pl.Float64(),
        "volume": pl.Int64(),
        "adj_close": pl.Float64(),
        "source_system": pl.String(),
        "ingestion_timestamp": pl.Datetime("us", "UTC"),
    }
)

BUSINESS_KEY: Final = ("symbol", "trade_date")

# adj_close is the one column Yahoo legitimately omits for some symbol/date
# combinations; every other column must always be populated.
NULLABLE_COLUMNS: Final = ("adj_close",)
