"""Authoritative schema and business key for the Bronze ``market_prices`` dataset.

Single source of truth for the contract documented in
docs/data-contracts/bronze_market_prices.md. ``SCHEMA`` is Raw's
:data:`marketpulse.contracts.market_prices.SCHEMA` plus the platform and
lineage metadata Bronze adds, expressed as composition rather than a second
hand-written column list, so a future change to Raw's schema does not need a
matching edit here to stay correct.

The business key is unchanged from Raw -- ADR-0004 and ADR-0005 both state
the vintage axis Bronze adds is additional to ``(symbol, trade_date)``, not a
replacement for it -- so it is re-exported rather than redefined.
"""

from __future__ import annotations

from typing import Final

import polars as pl

from marketpulse.contracts.market_prices import BUSINESS_KEY
from marketpulse.contracts.market_prices import SCHEMA as _RAW_SCHEMA

__all__ = ["BUSINESS_KEY", "RECORD_HASH_COLUMNS", "SCHEMA"]

SCHEMA: Final = pl.Schema(
    {
        **_RAW_SCHEMA,
        "processing_timestamp": pl.Datetime("us", "UTC"),
        "ingestion_date": pl.Date(),
        "record_hash": pl.UInt64(),
    }
)

# The business key plus every value column -- deliberately excludes every
# metadata column (ingestion_timestamp, source_system) so that re-running
# Bronze over unchanged source values reproduces the same hash regardless of
# when it ran. This is an idempotency / future-change-detection signal, not a
# row-identity key: (symbol, trade_date) remains what identifies a row.
RECORD_HASH_COLUMNS: Final = (
    "symbol",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "adj_close",
)
