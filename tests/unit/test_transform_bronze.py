"""Raw to Bronze standardization -- hermetic, no I/O."""

from __future__ import annotations

import datetime as dt

import polars as pl
import pytest

from marketpulse.core.errors import DataQualityError
from marketpulse.transform.bronze import standardize


def _raw_frame(**overrides: object) -> pl.DataFrame:
    """A small, schema-correct, two-row raw frame for one symbol."""
    data: dict[str, object] = {
        "symbol": ["SPY", "SPY"],
        "trade_date": pl.Series(["2026-01-02", "2026-01-05"]).str.to_date(),
        "open": [472.10, 473.55],
        "high": [473.90, 475.20],
        "low": [471.50, 472.80],
        "close": [472.65, 475.10],
        "volume": [74_120_000, 68_905_000],
        "adj_close": [472.65, 475.10],
        "source_system": ["yahoo_finance", "yahoo_finance"],
        "ingestion_timestamp": [
            dt.datetime(2026, 1, 9, tzinfo=dt.UTC),
            dt.datetime(2026, 1, 9, tzinfo=dt.UTC),
        ],
    }
    data.update(overrides)
    return pl.DataFrame(
        data,
        schema_overrides={
            "symbol": pl.String,
            "open": pl.Float64,
            "high": pl.Float64,
            "low": pl.Float64,
            "close": pl.Float64,
            "volume": pl.Int64,
            "adj_close": pl.Float64,
            "source_system": pl.String,
        },
    )


class TestSchemaEnforcement:
    def test_missing_column_is_rejected(self) -> None:
        frame = _raw_frame().drop("volume")
        with pytest.raises(DataQualityError, match="missing required columns"):
            standardize(frame, source="test")

    def test_wrong_dtype_is_rejected(self) -> None:
        frame = _raw_frame().with_columns(pl.col("close").cast(pl.Utf8))
        with pytest.raises(DataQualityError, match="dtype mismatch"):
            standardize(frame, source="test")

    def test_error_carries_the_source_identifier(self) -> None:
        with pytest.raises(DataQualityError) as exc_info:
            standardize(_raw_frame().drop("volume"), source="data/raw/spy.parquet")
        assert exc_info.value.context["source"] == "data/raw/spy.parquet"

    def test_valid_frame_passes_without_raising(self) -> None:
        standardize(_raw_frame(), source="test")


class TestRowConservation:
    def test_row_count_and_values_are_unchanged(self) -> None:
        """Bronze standardizes; it must never drop, add, or reorder rows."""
        raw = _raw_frame()
        standardized = standardize(raw, source="test")
        assert standardized.height == raw.height
        assert standardized["symbol"].to_list() == raw["symbol"].to_list()
        assert standardized["trade_date"].to_list() == raw["trade_date"].to_list()


class TestPlatformMetadata:
    def test_processing_timestamp_column_is_added(self) -> None:
        standardized = standardize(_raw_frame(), source="test")
        assert standardized.schema["processing_timestamp"] == pl.Datetime("us", "UTC")
        assert standardized["processing_timestamp"].null_count() == 0

    def test_processing_timestamp_is_one_value_for_the_whole_run(self) -> None:
        """Matches ingestion_timestamp's own convention: one stamp per run, not per row."""
        standardized = standardize(_raw_frame(), source="test")
        assert standardized["processing_timestamp"].n_unique() == 1

    def test_ingestion_date_is_derived_from_ingestion_timestamp(self) -> None:
        standardized = standardize(_raw_frame(), source="test")
        assert standardized.schema["ingestion_date"] == pl.Date
        expected = dt.date(2026, 1, 9)
        assert standardized["ingestion_date"].to_list() == [expected, expected]

    def test_record_hash_column_is_added(self) -> None:
        standardized = standardize(_raw_frame(), source="test")
        assert standardized.schema["record_hash"] == pl.UInt64
        assert standardized["record_hash"].null_count() == 0


class TestRecordHash:
    def test_identical_value_columns_hash_identically(self) -> None:
        """record_hash must be stable across re-runs of unchanged source data."""
        raw = _raw_frame(
            trade_date=pl.Series(["2026-01-02", "2026-01-02"]).str.to_date(),
            open=[472.10, 472.10],
            high=[473.90, 473.90],
            low=[471.50, 471.50],
            close=[472.65, 472.65],
            volume=[74_120_000, 74_120_000],
            adj_close=[472.65, 472.65],
        )
        standardized = standardize(raw, source="test")
        assert standardized["record_hash"][0] == standardized["record_hash"][1]

    def test_different_value_columns_hash_differently(self) -> None:
        standardized = standardize(_raw_frame(), source="test")
        assert standardized["record_hash"][0] != standardized["record_hash"][1]

    def test_hash_is_insensitive_to_metadata_columns(self) -> None:
        """Excluding ingestion_timestamp from the hash is what makes a re-run
        over unchanged source values idempotent: the hash must not change
        just because the platform touched the row again later.
        """
        first = standardize(_raw_frame(), source="test")
        second_raw = _raw_frame(
            ingestion_timestamp=[
                dt.datetime(2099, 1, 1, tzinfo=dt.UTC),
                dt.datetime(2099, 1, 1, tzinfo=dt.UTC),
            ],
        )
        second = standardize(second_raw, source="test")
        assert first["record_hash"].to_list() == second["record_hash"].to_list()

    def test_null_adj_close_hashes_differently_than_populated(self) -> None:
        """A null in a hashed column must be distinguishable, not silently
        coerced to some default value that collides with a populated row.
        """
        with_value = _raw_frame(adj_close=[472.65, 475.10])
        with_null = _raw_frame(adj_close=[None, None])
        hashed_value = standardize(with_value, source="test")["record_hash"]
        hashed_null = standardize(with_null, source="test")["record_hash"]
        assert hashed_value.to_list() != hashed_null.to_list()
