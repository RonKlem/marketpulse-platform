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

The Raw schema checked against, and the record-hash column set, come from
:mod:`marketpulse.contracts.market_prices` and
:mod:`marketpulse.contracts.bronze_market_prices` -- the single source of
truth for these contracts, matching docs/data-contracts/market_prices.md.
"""

from __future__ import annotations

import datetime as dt
from typing import Final

import polars as pl

from marketpulse.contracts.bronze_market_prices import RECORD_HASH_COLUMNS
from marketpulse.contracts.market_prices import SCHEMA
from marketpulse.core.errors import DataQualityError
from marketpulse.core.logging import get_logger

__all__ = ["standardize"]

_log = get_logger(__name__)

_EXPECTED_RAW_SCHEMA: Final = SCHEMA

_RECORD_HASH_COLUMNS: Final = RECORD_HASH_COLUMNS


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
