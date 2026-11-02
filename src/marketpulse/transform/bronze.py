"""Raw to Bronze standardization: schema enforcement and platform metadata.

Bronze does not transform business meaning. A row that enters as one equity
bar leaves as the same equity bar -- typed, schema-enforced, and carrying
platform metadata that downstream layers can rely on without re-deriving it.
Aggregation, cross-source conforming, and business metrics are Silver/Gold
concerns; see docs/data-contracts/bronze_market_prices.md and ADR-0004.

Standardizing column *names* is mostly enforcement rather than active
renaming today: Yahoo's raw column names (src/marketpulse/ingestion/yahoo.py)
are already the canonical ones this module expects. The schema check below is
what would catch a future source whose native names differ.
"""

from __future__ import annotations

import datetime as dt
from typing import Final

import polars as pl

from marketpulse.core.errors import DataQualityError
from marketpulse.core.logging import get_logger

__all__ = ["standardize"]

_log = get_logger(__name__)

# Matches docs/data-contracts/market_prices.md exactly: this is the schema
# Raw promises to deliver, and the gate Bronze enforces before deriving
# anything from it.
_EXPECTED_RAW_SCHEMA: Final[dict[str, pl.DataType]] = {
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

# The business key plus every value column -- deliberately excludes every
# metadata column (ingestion_timestamp, source_system) so that re-running
# Bronze over unchanged source values reproduces the same hash regardless of
# when it ran. This is an idempotency / future-change-detection signal, not a
# row-identity key: (symbol, trade_date) remains what identifies a row.
_RECORD_HASH_COLUMNS: Final[tuple[str, ...]] = (
    "symbol",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "adj_close",
)


def _check_raw_schema(frame: pl.DataFrame, *, source: str) -> None:
    """Reject a raw frame that does not match the published Raw contract.

    A malformed or incompatible raw file cannot be salvaged by Bronze: there
    is no business rule to fall back on for a missing or mistyped column, so
    this aborts the one file rather than attempting a partial standardization.

    Raises:
        DataQualityError: If a required column is missing or mistyped.
    """
    missing = sorted(set(_EXPECTED_RAW_SCHEMA) - set(frame.schema))
    if missing:
        msg = "Raw frame is missing required columns"
        raise DataQualityError(msg, source=source, missing=missing)

    mismatched = {
        column: (str(frame.schema[column]), str(expected))
        for column, expected in _EXPECTED_RAW_SCHEMA.items()
        if frame.schema[column] != expected
    }
    if mismatched:
        msg = "Raw frame column dtype mismatch"
        raise DataQualityError(msg, source=source, mismatched=mismatched)


def standardize(frame: pl.DataFrame, *, source: str) -> pl.DataFrame:
    """Standardize a Raw frame into the Bronze schema.

    Enforces the Raw contract, then adds the platform and lineage metadata
    every Bronze row carries: a processing timestamp distinct from the
    ingestion timestamp (so ingestion-to-Bronze latency stays measurable), the
    Hive partition column derived from it, and a content hash over the
    business key and value columns.

    Args:
        frame: A frame read directly from one ``data/raw/*.parquet`` file,
            unmodified.
        source: Path or identifier of the raw file, attached to every error
            as context.

    Returns:
        A frame with every column in ``_EXPECTED_RAW_SCHEMA`` plus
        ``processing_timestamp``, ``ingestion_date``, and ``record_hash``.
        Row count and row order are preserved; no row is dropped, reordered,
        or deduplicated here -- that is
        :func:`marketpulse.transform.validation.split`'s job.

    Raises:
        DataQualityError: If ``frame`` does not match the published Raw
            contract (see docs/data-contracts/market_prices.md).
    """
    _check_raw_schema(frame, source=source)

    processing_timestamp = dt.datetime.now(tz=dt.UTC)

    standardized = frame.with_columns(
        processing_timestamp=pl.lit(processing_timestamp),
        ingestion_date=pl.col("ingestion_timestamp").dt.date(),
        record_hash=pl.struct(_RECORD_HASH_COLUMNS).hash(),
    )

    _log.debug(
        "transform.bronze.standardized",
        extra={"source": source, "rows": standardized.height},
    )
    return standardized
