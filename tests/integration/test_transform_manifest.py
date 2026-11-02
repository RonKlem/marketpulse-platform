"""Bronze processing manifest against a real DuckDB file and tmp_path.

No test in this module materialises ``processed_at`` through Polars: see the
module docstring in :mod:`marketpulse.transform.manifest` for why a
timezone-aware scalar extraction crashes on a host without the ``tzdata``
package (confirmed on this project's own Windows development machine), and
why every accessor here instead uses plain ``duckdb`` cursor results or
column-excluding projections.
"""

from __future__ import annotations

import dataclasses
from typing import TYPE_CHECKING

from marketpulse.transform import manifest

if TYPE_CHECKING:
    from marketpulse.config.models import PlatformConfig


class TestManifestPath:
    def test_manifest_lives_under_a_dedicated_subdirectory(self, config: PlatformConfig) -> None:
        path = manifest.manifest_path(config)
        assert path.parent.name == "_manifest"
        assert path.name == "bronze.duckdb"

    def test_manifest_directory_is_created_when_missing(self, config: PlatformConfig) -> None:
        path = manifest.manifest_path(config)
        assert path.parent.is_dir()

    def test_manifest_directory_is_not_created_when_disabled(self, config: PlatformConfig) -> None:
        disabled = dataclasses.replace(
            config, storage=dataclasses.replace(config.storage, create_missing=False)
        )
        path = manifest.manifest_path(disabled)
        assert not path.parent.exists()


class TestUnseenFile:
    def test_a_file_never_recorded_is_not_already_processed(self, config: PlatformConfig) -> None:
        with manifest.open_manifest(config) as connection:
            result = manifest.already_processed(
                connection, "spy.parquet", size_bytes=100, mtime_ns=111
            )
        assert result is False


class TestRecordSuccess:
    def test_matching_size_and_mtime_is_reported_as_already_processed(
        self, config: PlatformConfig
    ) -> None:
        with manifest.open_manifest(config) as connection:
            manifest.record_success(
                connection,
                "spy.parquet",
                size_bytes=1000,
                mtime_ns=123456789,
                rows_written=10,
                rows_rejected=2,
            )
            result = manifest.already_processed(
                connection, "spy.parquet", size_bytes=1000, mtime_ns=123456789
            )
        assert result is True

    def test_a_changed_mtime_is_not_reported_as_already_processed(
        self, config: PlatformConfig
    ) -> None:
        """A changed mtime means the file may have been rewritten; it must
        be eligible for reprocessing even though its name is unchanged.
        """
        with manifest.open_manifest(config) as connection:
            manifest.record_success(
                connection,
                "spy.parquet",
                size_bytes=1000,
                mtime_ns=123456789,
                rows_written=10,
                rows_rejected=0,
            )
            result = manifest.already_processed(
                connection, "spy.parquet", size_bytes=1000, mtime_ns=999999999
            )
        assert result is False

    def test_a_changed_size_is_not_reported_as_already_processed(
        self, config: PlatformConfig
    ) -> None:
        with manifest.open_manifest(config) as connection:
            manifest.record_success(
                connection,
                "spy.parquet",
                size_bytes=1000,
                mtime_ns=123456789,
                rows_written=10,
                rows_rejected=0,
            )
            result = manifest.already_processed(
                connection, "spy.parquet", size_bytes=2000, mtime_ns=123456789
            )
        assert result is False

    def test_re_recording_the_same_file_does_not_duplicate_its_row(
        self, config: PlatformConfig
    ) -> None:
        with manifest.open_manifest(config) as connection:
            manifest.record_success(
                connection,
                "spy.parquet",
                size_bytes=1000,
                mtime_ns=1,
                rows_written=5,
                rows_rejected=0,
            )
            manifest.record_success(
                connection,
                "spy.parquet",
                size_bytes=2000,
                mtime_ns=2,
                rows_written=7,
                rows_rejected=1,
            )
            row_count = connection.sql(
                "SELECT count(*) FROM bronze_manifest WHERE raw_file = 'spy.parquet'"
            ).fetchone()
        assert row_count == (1,)


class TestRecordFailure:
    def test_a_failed_file_is_never_reported_as_already_processed(
        self, config: PlatformConfig
    ) -> None:
        """A failure must always be eligible for retry on the next run,
        regardless of whether size and mtime are unchanged since the
        failed attempt.
        """
        with manifest.open_manifest(config) as connection:
            manifest.record_failure(
                connection, "broken.parquet", size_bytes=500, mtime_ns=42, error="boom"
            )
            result = manifest.already_processed(
                connection, "broken.parquet", size_bytes=500, mtime_ns=42
            )
        assert result is False

    def test_failure_status_is_recorded(self, config: PlatformConfig) -> None:
        with manifest.open_manifest(config) as connection:
            manifest.record_failure(
                connection, "broken.parquet", size_bytes=500, mtime_ns=42, error="boom"
            )
            row = connection.execute(
                "SELECT status, error FROM bronze_manifest WHERE raw_file = ?",
                ["broken.parquet"],
            ).fetchone()
        assert row == ("failed", "boom")


class TestPersistence:
    def test_state_survives_reconnection(self, config: PlatformConfig) -> None:
        """The manifest is a file on disk; a fresh connection in a later run
        must see what an earlier run recorded.
        """
        with manifest.open_manifest(config) as connection:
            manifest.record_success(
                connection,
                "spy.parquet",
                size_bytes=1000,
                mtime_ns=1,
                rows_written=5,
                rows_rejected=0,
            )

        with manifest.open_manifest(config) as reopened:
            result = manifest.already_processed(
                reopened, "spy.parquet", size_bytes=1000, mtime_ns=1
            )
        assert result is True
