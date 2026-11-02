"""Bronze processing manifest: which raw files have already been landed.

A dedicated DuckDB table, not a shared platform-wide catalog. It tracks
exactly one thing -- whether a given ``data/raw/`` file has already been
standardized into Bronze at its current size and modification time -- so that
re-running ``marketpulse bronze`` does not reprocess unchanged files. Scoped
narrowly to Bronze deliberately: a Silver or Gold layer that later needs
similar tracking should design it against its own real requirements rather
than inherit a schema guessed here (ADR-0004).

This module never reads ``processed_at`` back as a Python value through
Polars. On a host without the ``tzdata`` package installed (confirmed on this
project's own Windows development machine, and not a dependency this
platform can add -- runtime dependencies are pinned to exactly
``{polars, duckdb, pyarrow}``), materialising a single timezone-aware
timestamp scalar out of a Polars column raises ``ZoneInfoNotFoundError`` from
the standard library's ``zoneinfo``, even though the same column round-trips
through Parquet, ``equals()``, and aggregate queries without issue. Every
function here either returns a plain Python bool/int or reads through raw
``duckdb`` cursor results (``fetchone``), never ``.pl()`` on a query that
projects ``processed_at``. Keep it that way: a future convenience accessor
that selects the full manifest as a Polars frame would reintroduce the crash
the moment a caller tries to print or index that column's values.
"""

from __future__ import annotations

import contextlib
import datetime as dt
from typing import TYPE_CHECKING, Final, Literal

import duckdb

from marketpulse.core.errors import AnalyticsError
from marketpulse.core.logging import get_logger

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from marketpulse.config.models import PlatformConfig

__all__ = [
    "ProcessedFileStatus",
    "already_processed",
    "manifest_path",
    "open_manifest",
    "record_failure",
    "record_success",
]

_log = get_logger(__name__)

ProcessedFileStatus = Literal["ok", "failed"]

_MANIFEST_DIR_NAME: Final = "_manifest"
_MANIFEST_FILE_NAME: Final = "bronze.duckdb"

_CREATE_TABLE_SQL: Final = """
    CREATE TABLE IF NOT EXISTS bronze_manifest (
        raw_file VARCHAR PRIMARY KEY,
        file_size_bytes BIGINT NOT NULL,
        file_mtime_ns BIGINT NOT NULL,
        status VARCHAR NOT NULL,
        rows_written BIGINT NOT NULL,
        rows_rejected BIGINT NOT NULL,
        processed_at TIMESTAMPTZ NOT NULL,
        error VARCHAR
    )
"""

_UPSERT_SQL: Final = """
    INSERT INTO bronze_manifest
        (raw_file, file_size_bytes, file_mtime_ns, status,
         rows_written, rows_rejected, processed_at, error)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT (raw_file) DO UPDATE SET
        file_size_bytes = excluded.file_size_bytes,
        file_mtime_ns = excluded.file_mtime_ns,
        status = excluded.status,
        rows_written = excluded.rows_written,
        rows_rejected = excluded.rows_rejected,
        processed_at = excluded.processed_at,
        error = excluded.error
"""


def manifest_path(config: PlatformConfig) -> Path:
    """Return the fixed path of the Bronze processing manifest.

    Deliberately not a configuration field. The manifest is Bronze's own
    bookkeeping, scoped to a fixed, derived location so there is nothing to
    misconfigure; a platform-wide catalog shared with Silver and Gold would
    be a separate, larger design decision (ADR-0004), not a default to back
    into here.

    Args:
        config: Platform configuration, for the storage root.

    Returns:
        ``<storage root>/_manifest/bronze.duckdb``.
    """
    directory = config.storage.root / _MANIFEST_DIR_NAME
    if config.storage.create_missing:
        directory.mkdir(parents=True, exist_ok=True)
    return directory / _MANIFEST_FILE_NAME


@contextlib.contextmanager
def open_manifest(config: PlatformConfig) -> Iterator[duckdb.DuckDBPyConnection]:
    """Open the Bronze manifest database, creating its table if needed.

    A dedicated connection, not the shared
    :class:`~marketpulse.analytics.session.AnalyticsSession`: the manifest is
    a single orchestration-state table, not a Parquet lakehouse zone, and
    reusing ``analytics.duckdb_database`` (which defaults to an in-memory
    database for the lakehouse itself, per
    :class:`~marketpulse.config.models.AnalyticsConfig`) would conflate two
    settings that have nothing to do with each other.

    ``TimeZone`` is forced to UTC on this connection specifically because
    DuckDB renders a ``TIMESTAMPTZ`` value back in the *session's* local time
    zone by default, not UTC -- confirmed to otherwise silently shift
    ``processed_at`` by the host's UTC offset. Forcing it here keeps the
    stored instant's *rendering* consistent regardless of the host; see the
    module docstring for why that rendering is still never pulled through
    Polars as a scalar.

    Args:
        config: Platform configuration, for the storage root.

    Yields:
        An open connection with the manifest table present.

    Raises:
        AnalyticsError: If the connection cannot be established.
    """
    path = manifest_path(config)
    try:
        connection = duckdb.connect(str(path))
    except duckdb.Error as exc:
        msg = "Could not open the Bronze manifest database"
        raise AnalyticsError(msg, path=str(path), reason=str(exc)) from exc

    try:
        connection.execute("SET TimeZone = 'UTC'")
        connection.execute(_CREATE_TABLE_SQL)
        yield connection
    finally:
        connection.close()


def already_processed(
    connection: duckdb.DuckDBPyConnection,
    raw_file: str,
    *,
    size_bytes: int,
    mtime_ns: int,
) -> bool:
    """Report whether ``raw_file`` was already landed at this exact size and mtime.

    A change in either value means the file's content may have changed since
    the last successful run. This is a cheap precondition, not a content
    hash -- like ``make`` or ``rsync``, it trades a false negative
    (reprocessing a file whose content happens to be identical despite a
    changed mtime) for never reading a file just to decide whether to read
    it. Ingestion currently performs a full-refresh overwrite of each raw
    file (docs/data-contracts/market_prices.md), so in practice this will
    usually report ``False`` on every re-ingestion even when the underlying
    values did not change -- a known, documented limitation, not a defect of
    this check.

    A raw file whose most recent recorded attempt *failed* always reports
    ``False`` here, regardless of whether size and mtime are unchanged since
    that failure: a failure is always eligible for retry on the next run.

    Args:
        connection: Open manifest connection from :func:`open_manifest`.
        raw_file: Identifier for the raw file, e.g. its file name under
            ``data/raw/``.
        size_bytes: Current size of the file on disk.
        mtime_ns: Current modification time of the file on disk, in
            nanoseconds (``Path.stat().st_mtime_ns``).

    Returns:
        ``True`` if the manifest's most recent record for ``raw_file`` is a
        success at this exact ``(size_bytes, mtime_ns)``.

    Raises:
        AnalyticsError: If the manifest query fails.
    """
    try:
        row = connection.execute(
            """
            SELECT file_size_bytes, file_mtime_ns
            FROM bronze_manifest
            WHERE raw_file = ? AND status = 'ok'
            """,
            [raw_file],
        ).fetchone()
    except duckdb.Error as exc:
        msg = "Failed to query the Bronze manifest"
        raise AnalyticsError(msg, raw_file=raw_file, reason=str(exc)) from exc

    if row is None:
        return False
    return bool(row[0] == size_bytes and row[1] == mtime_ns)


def _upsert(
    connection: duckdb.DuckDBPyConnection,
    raw_file: str,
    *,
    size_bytes: int,
    mtime_ns: int,
    status: ProcessedFileStatus,
    rows_written: int,
    rows_rejected: int,
    error: str | None,
) -> None:
    try:
        connection.execute(
            _UPSERT_SQL,
            [
                raw_file,
                size_bytes,
                mtime_ns,
                status,
                rows_written,
                rows_rejected,
                dt.datetime.now(tz=dt.UTC),
                error,
            ],
        )
    except duckdb.Error as exc:
        msg = "Failed to record a Bronze manifest entry"
        raise AnalyticsError(msg, raw_file=raw_file, reason=str(exc)) from exc


def record_success(
    connection: duckdb.DuckDBPyConnection,
    raw_file: str,
    *,
    size_bytes: int,
    mtime_ns: int,
    rows_written: int,
    rows_rejected: int,
) -> None:
    """Record that ``raw_file`` was successfully standardized into Bronze.

    Args:
        connection: Open manifest connection from :func:`open_manifest`.
        raw_file: Identifier for the raw file.
        size_bytes: Size of the file on disk at the time it was processed.
        mtime_ns: Modification time of the file on disk at the time it was
            processed, in nanoseconds.
        rows_written: Rows written to the valid Bronze dataset.
        rows_rejected: Rows written to the rejected Bronze dataset.

    Raises:
        AnalyticsError: If the manifest write fails.
    """
    _upsert(
        connection,
        raw_file,
        size_bytes=size_bytes,
        mtime_ns=mtime_ns,
        status="ok",
        rows_written=rows_written,
        rows_rejected=rows_rejected,
        error=None,
    )
    _log.info(
        "transform.bronze.manifest.recorded",
        extra={
            "raw_file": raw_file,
            "status": "ok",
            "rows_written": rows_written,
            "rows_rejected": rows_rejected,
        },
    )


def record_failure(
    connection: duckdb.DuckDBPyConnection,
    raw_file: str,
    *,
    size_bytes: int,
    mtime_ns: int,
    error: str,
) -> None:
    """Record that ``raw_file`` failed standardization.

    Args:
        connection: Open manifest connection from :func:`open_manifest`.
        raw_file: Identifier for the raw file.
        size_bytes: Size of the file on disk at the time of the failed
            attempt.
        mtime_ns: Modification time of the file on disk at the time of the
            failed attempt, in nanoseconds.
        error: Failure message.

    Raises:
        AnalyticsError: If the manifest write fails.
    """
    _upsert(
        connection,
        raw_file,
        size_bytes=size_bytes,
        mtime_ns=mtime_ns,
        status="failed",
        rows_written=0,
        rows_rejected=0,
        error=error,
    )
    _log.warning(
        "transform.bronze.manifest.recorded",
        extra={"raw_file": raw_file, "status": "failed", "error": error},
    )
