"""Bronze service orchestration against a real filesystem and DuckDB, no network.

Mirrors tests/integration/test_ingestion_service.py's shape: real engines
against ``tmp_path``, one scenario per test, asserting on both the returned
results and the actual Parquet output on disk.
"""

from __future__ import annotations

import datetime as dt
from typing import TYPE_CHECKING

import polars as pl

from marketpulse.config.models import MedallionLayer
from marketpulse.transform.service import run_bronze

if TYPE_CHECKING:
    from pathlib import Path

    from marketpulse.config.models import PlatformConfig


def _write_raw_fixture(path: Path, **overrides: object) -> None:
    """Write a minimal, schema-correct raw Parquet file."""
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
    frame = pl.DataFrame(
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
    frame.write_parquet(path)


class TestRunBronze:
    def test_a_clean_raw_file_lands_entirely_in_the_valid_dataset(
        self, config: PlatformConfig
    ) -> None:
        raw_dir = config.storage.layer_path(MedallionLayer.RAW)
        _write_raw_fixture(raw_dir / "spy.parquet")

        results = run_bronze(config)

        assert len(results) == 1
        assert results[0].status == "ok"
        assert results[0].rows_written == 2
        assert results[0].rows_rejected == 0

        valid_path = config.storage.dataset_path(MedallionLayer.BRONZE, "market_prices")
        landed = pl.read_parquet(valid_path, hive_partitioning=True)
        assert landed.height == 2
        assert set(landed["symbol"]) == {"SPY"}

    def test_a_file_with_one_bad_row_splits_across_both_datasets(
        self, config: PlatformConfig
    ) -> None:
        raw_dir = config.storage.layer_path(MedallionLayer.RAW)
        _write_raw_fixture(raw_dir / "spy.parquet", volume=[74_120_000, -1])

        results = run_bronze(config)

        assert results[0].rows_written == 1
        assert results[0].rows_rejected == 1

        valid_path = config.storage.dataset_path(MedallionLayer.BRONZE, "market_prices")
        rejected_path = config.storage.dataset_path(MedallionLayer.BRONZE, "market_prices_rejected")
        assert pl.read_parquet(valid_path, hive_partitioning=True).height == 1
        rejected = pl.read_parquet(rejected_path, hive_partitioning=True)
        assert rejected.height == 1
        assert "invalid_volume" in rejected["rejection_reasons"][0]

    def test_a_file_entirely_rejected_writes_nothing_to_the_valid_dataset(
        self, config: PlatformConfig
    ) -> None:
        """Every row violating a rule must not create an empty valid dataset."""
        raw_dir = config.storage.layer_path(MedallionLayer.RAW)
        _write_raw_fixture(raw_dir / "spy.parquet", volume=[-1, -2])

        results = run_bronze(config)

        assert results[0].rows_written == 0
        assert results[0].rows_rejected == 2

        valid_path = config.storage.dataset_path(MedallionLayer.BRONZE, "market_prices")
        assert not any(valid_path.rglob("*.parquet"))
        rejected_path = config.storage.dataset_path(MedallionLayer.BRONZE, "market_prices_rejected")
        assert pl.read_parquet(rejected_path, hive_partitioning=True).height == 2

    def test_output_is_partitioned_by_symbol_and_ingestion_date(
        self, config: PlatformConfig
    ) -> None:
        raw_dir = config.storage.layer_path(MedallionLayer.RAW)
        _write_raw_fixture(raw_dir / "spy.parquet")

        run_bronze(config)

        valid_path = config.storage.dataset_path(MedallionLayer.BRONZE, "market_prices")
        partition_dirs = {p.relative_to(valid_path).parts[0] for p in valid_path.glob("symbol=*")}
        assert partition_dirs == {"symbol=SPY"}
        nested = list(valid_path.glob("symbol=SPY/ingestion_date=*"))
        assert len(nested) == 1

    def test_a_structurally_broken_file_fails_without_aborting_the_run(
        self, config: PlatformConfig
    ) -> None:
        raw_dir = config.storage.layer_path(MedallionLayer.RAW)
        _write_raw_fixture(raw_dir / "spy.parquet")
        broken = raw_dir / "broken.parquet"
        pl.DataFrame({"symbol": ["QQQ"]}).write_parquet(broken)  # missing every other column

        results = run_bronze(config)

        by_file = {r.raw_file: r for r in results}
        assert by_file["broken.parquet"].status == "failed"
        assert by_file["broken.parquet"].error is not None
        assert by_file["spy.parquet"].status == "ok"

        valid_path = config.storage.dataset_path(MedallionLayer.BRONZE, "market_prices")
        assert pl.read_parquet(valid_path, hive_partitioning=True).height == 2

    def test_a_file_processed_at_the_same_size_and_mtime_is_skipped_on_rerun(
        self, config: PlatformConfig
    ) -> None:
        raw_dir = config.storage.layer_path(MedallionLayer.RAW)
        _write_raw_fixture(raw_dir / "spy.parquet")

        first = run_bronze(config)
        second = run_bronze(config)

        assert first[0].status == "ok"
        assert second[0].status == "skipped"

    def test_a_failed_file_is_retried_on_the_next_run(self, config: PlatformConfig) -> None:
        raw_dir = config.storage.layer_path(MedallionLayer.RAW)
        broken = raw_dir / "broken.parquet"
        pl.DataFrame({"symbol": ["QQQ"]}).write_parquet(broken)

        first = run_bronze(config)
        second = run_bronze(config)

        assert first[0].status == "failed"
        assert second[0].status == "failed"

    def test_no_raw_files_yields_an_empty_result_list(self, config: PlatformConfig) -> None:
        assert run_bronze(config) == []

    def test_results_are_returned_in_sorted_file_name_order(self, config: PlatformConfig) -> None:
        raw_dir = config.storage.layer_path(MedallionLayer.RAW)
        _write_raw_fixture(raw_dir / "zzz.parquet")
        _write_raw_fixture(raw_dir / "aaa.parquet")

        results = run_bronze(config)

        assert [r.raw_file for r in results] == ["aaa.parquet", "zzz.parquet"]
