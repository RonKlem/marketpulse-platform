"""Row-level Bronze quality rules -- hermetic, no I/O.

Every predicate is exercised individually, together, and against the
specific Kleene-logic hazard documented in
:mod:`marketpulse.transform.validation`: a naive null-propagating predicate
can make a row vanish from both the valid and rejected outputs instead of
landing in exactly one of them.
"""

from __future__ import annotations

import datetime as dt

import polars as pl
import pytest

from marketpulse.transform.validation import split


def _standardized_frame(**overrides: object) -> pl.DataFrame:
    """A single-row frame shaped like :func:`marketpulse.transform.bronze.standardize`'s output."""
    data: dict[str, object] = {
        "symbol": ["SPY"],
        "trade_date": pl.Series(["2026-01-02"]).str.to_date(),
        "open": [472.10],
        "high": [473.90],
        "low": [471.50],
        "close": [472.65],
        "volume": [74_120_000],
        "adj_close": [472.65],
        "source_system": ["yahoo_finance"],
        "ingestion_timestamp": [dt.datetime(2026, 1, 9, tzinfo=dt.UTC)],
        "processing_timestamp": [dt.datetime(2026, 1, 9, 1, tzinfo=dt.UTC)],
        "ingestion_date": [dt.date(2026, 1, 9)],
        "record_hash": [1],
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
            "record_hash": pl.UInt64,
        },
    )


def _concat(*frames: pl.DataFrame) -> pl.DataFrame:
    return pl.concat(frames, how="vertical")


class TestValidRow:
    def test_a_clean_row_is_kept_and_not_rejected(self) -> None:
        valid, rejected = split(_standardized_frame())
        assert valid.height == 1
        assert rejected.height == 0

    def test_valid_output_does_not_carry_a_reasons_column(self) -> None:
        valid, _rejected = split(_standardized_frame())
        assert "rejection_reasons" not in valid.columns


class TestDuplicateBusinessKey:
    def test_two_rows_with_the_same_key_are_both_rejected(self) -> None:
        frame = _concat(_standardized_frame(), _standardized_frame())
        valid, rejected = split(frame)
        assert valid.height == 0
        assert rejected.height == 2
        assert all("duplicate_business_key" in r for r in rejected["rejection_reasons"])

    def test_two_rows_both_missing_trade_date_are_flagged_as_duplicates_of_each_other(
        self,
    ) -> None:
        """A null business key does not exempt a row from the duplicate check --
        two rows that are both missing trade_date are indistinguishable and
        must both be flagged.
        """
        frame = _concat(
            _standardized_frame(trade_date=[None]),
            _standardized_frame(trade_date=[None]),
        )
        _valid, rejected = split(frame)
        assert rejected.height == 2
        assert all("duplicate_business_key" in r for r in rejected["rejection_reasons"])


class TestMissingTimestamp:
    def test_null_trade_date_is_rejected(self) -> None:
        _valid, rejected = split(_standardized_frame(trade_date=[None]))
        assert rejected.height == 1
        assert "missing_timestamp" in rejected["rejection_reasons"][0]

    def test_null_ingestion_timestamp_is_rejected(self) -> None:
        _valid, rejected = split(_standardized_frame(ingestion_timestamp=[None]))
        assert rejected.height == 1
        assert "missing_timestamp" in rejected["rejection_reasons"][0]


class TestInvalidPriceRelationship:
    @pytest.mark.parametrize(
        ("open_", "high", "low", "close"),
        [
            (10.0, 5.0, 9.0, 11.0),  # high < open
            (10.0, 12.0, 9.0, 20.0),  # high < close
            (10.0, 8.0, 9.0, 11.0),  # high < low
            (10.0, 12.0, 15.0, 11.0),  # low > open
            (10.0, 12.0, 9.0, 5.0),  # low > close
        ],
    )
    def test_each_ordering_violation_is_rejected(
        self, open_: float, high: float, low: float, close: float
    ) -> None:
        frame = _standardized_frame(open=[open_], high=[high], low=[low], close=[close])
        _valid, rejected = split(frame)
        assert rejected.height == 1
        assert "invalid_price_relationship" in rejected["rejection_reasons"][0]

    def test_a_correctly_ordered_row_is_not_flagged(self) -> None:
        frame = _standardized_frame(open=[10.0], high=[12.0], low=[9.0], close=[11.0])
        valid, _rejected = split(frame)
        assert valid.height == 1

    @pytest.mark.parametrize("null_column", ["open", "high", "low", "close"])
    def test_a_null_price_column_conservatively_rejects_rather_than_vanishing(
        self, null_column: str
    ) -> None:
        """The Kleene-logic hazard this module exists to guard against: a null
        operand must make the row land in rejected, not disappear from both
        splits.
        """
        frame = _standardized_frame(**{null_column: [None]})
        valid, rejected = split(frame)
        assert valid.height + rejected.height == 1
        assert rejected.height == 1


class TestInvalidVolume:
    def test_negative_volume_is_rejected(self) -> None:
        _valid, rejected = split(_standardized_frame(volume=[-1]))
        assert rejected.height == 1
        assert "invalid_volume" in rejected["rejection_reasons"][0]

    def test_null_volume_is_rejected(self) -> None:
        _valid, rejected = split(_standardized_frame(volume=[None]))
        assert rejected.height == 1
        assert "invalid_volume" in rejected["rejection_reasons"][0]

    def test_zero_volume_is_accepted(self) -> None:
        """A zero-volume session (e.g. a halt) is plausible, not invalid."""
        valid, _rejected = split(_standardized_frame(volume=[0]))
        assert valid.height == 1


class TestMultipleSimultaneousViolations:
    def test_a_row_violating_two_rules_reports_both_reasons(self) -> None:
        frame = _standardized_frame(high=[1.0], volume=[-5])
        _valid, rejected = split(frame)
        assert rejected.height == 1
        reasons = rejected["rejection_reasons"][0]
        assert "invalid_price_relationship" in reasons
        assert "invalid_volume" in reasons


class TestRowConservation:
    """Every row in the input must land in exactly one of the two outputs.

    This is the invariant a naive null-propagating predicate violates
    silently: see the module docstring in
    :mod:`marketpulse.transform.validation`.
    """

    def test_total_row_count_is_conserved_across_valid_and_rejected(self) -> None:
        frame = _concat(
            _standardized_frame(),  # clean
            _standardized_frame(volume=[-1]),  # rejected: bad volume
            _standardized_frame(open=[None]),  # rejected: null price column
            _standardized_frame(trade_date=[None]),  # rejected: missing timestamp
        )
        valid, rejected = split(frame)
        assert valid.height + rejected.height == frame.height

    def test_an_entirely_clean_batch_conserves_row_count(self) -> None:
        frame = _concat(
            _standardized_frame(trade_date=[dt.date(2026, 1, 2)]),
            _standardized_frame(trade_date=[dt.date(2026, 1, 5)]),
        )
        valid, rejected = split(frame)
        assert valid.height + rejected.height == frame.height
        assert valid.height == frame.height

    def test_an_entirely_rejected_batch_conserves_row_count(self) -> None:
        frame = _concat(
            _standardized_frame(volume=[-1]),
            _standardized_frame(volume=[-2]),
        )
        valid, rejected = split(frame)
        assert valid.height + rejected.height == frame.height
        assert rejected.height == frame.height

    def test_an_empty_frame_splits_into_two_empty_frames(self) -> None:
        empty = _standardized_frame().filter(pl.lit(False))
        valid, rejected = split(empty)
        assert valid.height == 0
        assert rejected.height == 0
