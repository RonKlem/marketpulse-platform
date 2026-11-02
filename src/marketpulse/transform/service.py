"""Per-raw-file Bronze orchestration: standardize, split, land, record.

Isolates failures per raw file so one malformed file does not abort a run
across the rest of ``data/raw/``, mirroring
:mod:`marketpulse.ingestion.service`'s per-symbol isolation.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal

import polars as pl

from marketpulse.analytics.session import open_session
from marketpulse.config.models import MedallionLayer
from marketpulse.core.errors import AnalyticsError, DataQualityError
from marketpulse.core.logging import get_logger
from marketpulse.transform import bronze, manifest, validation

if TYPE_CHECKING:
    from pathlib import Path

    import duckdb

    from marketpulse.analytics.session import AnalyticsSession
    from marketpulse.config.models import PlatformConfig

__all__ = ["BronzeFileResult", "run_bronze"]

_log = get_logger(__name__)

VALID_DATASET: Final = "market_prices"
REJECTED_DATASET: Final = "market_prices_rejected"
_PARTITION_COLUMNS: Final = ["symbol", "ingestion_date"]


@dataclass(frozen=True, slots=True, kw_only=True)
class BronzeFileResult:
    """Outcome of processing one ``data/raw/`` file into Bronze.

    Attributes:
        raw_file: File name under ``data/raw/``, e.g. ``"spy.parquet"``.
        status: ``"ok"`` if standardized, split, and landed; ``"skipped"`` if
            the manifest already recorded a success at this file's current
            size and modification time; ``"failed"`` otherwise.
        rows_written: Rows landed in the valid dataset. Zero unless ``status``
            is ``"ok"``.
        rows_rejected: Rows landed in the rejected dataset. Zero unless
            ``status`` is ``"ok"``.
        error: Failure message, or ``None`` if not ``"failed"``.
    """

    raw_file: str
    status: Literal["ok", "skipped", "failed"]
    rows_written: int = 0
    rows_rejected: int = 0
    error: str | None = None


def _read_raw(raw_path: Path) -> pl.DataFrame:
    """Read one raw Parquet file, wrapping I/O failures uniformly.

    Raises:
        AnalyticsError: If the file cannot be read -- an unreadable or
            corrupt path, the same category
            :class:`~marketpulse.analytics.session.AnalyticsSession` raises
            for an unreadable dataset.
    """
    try:
        return pl.read_parquet(raw_path)
    except (OSError, pl.exceptions.PolarsError) as exc:
        msg = "Failed to read raw file"
        raise AnalyticsError(msg, path=str(raw_path), reason=str(exc)) from exc


def _process_one_file(
    session: AnalyticsSession,
    manifest_connection: duckdb.DuckDBPyConnection,
    raw_path: Path,
) -> BronzeFileResult:
    """Standardize, split, land, and record the outcome for one raw file.

    A :class:`~marketpulse.core.errors.DataQualityError` or
    :class:`~marketpulse.core.errors.AnalyticsError` is caught and reported as
    a ``"failed"`` result rather than raised, so a caller iterating over
    several raw files can isolate one bad file. Any other exception is a
    defect, not an operational failure, and propagates uncaught -- the same
    distinction :func:`marketpulse.ingestion.service.ingest_symbol` draws.
    """
    raw_file = raw_path.name
    stat = raw_path.stat()
    size_bytes = stat.st_size
    mtime_ns = stat.st_mtime_ns

    if manifest.already_processed(
        manifest_connection, raw_file, size_bytes=size_bytes, mtime_ns=mtime_ns
    ):
        return BronzeFileResult(raw_file=raw_file, status="skipped")

    try:
        raw_frame = _read_raw(raw_path)
        standardized = bronze.standardize(raw_frame, source=str(raw_path))
        valid, rejected = validation.split(standardized)

        if valid.height:
            session.write(
                valid, MedallionLayer.BRONZE, VALID_DATASET, partition_by=_PARTITION_COLUMNS
            )
        if rejected.height:
            session.write(
                rejected,
                MedallionLayer.BRONZE,
                REJECTED_DATASET,
                partition_by=_PARTITION_COLUMNS,
            )
    except (DataQualityError, AnalyticsError) as exc:
        _log.error(
            "transform.bronze.file.failed",
            extra={"raw_file": raw_file, "error": str(exc)},
        )
        manifest.record_failure(
            manifest_connection,
            raw_file,
            size_bytes=size_bytes,
            mtime_ns=mtime_ns,
            error=str(exc),
        )
        return BronzeFileResult(raw_file=raw_file, status="failed", error=str(exc))

    manifest.record_success(
        manifest_connection,
        raw_file,
        size_bytes=size_bytes,
        mtime_ns=mtime_ns,
        rows_written=valid.height,
        rows_rejected=rejected.height,
    )
    return BronzeFileResult(
        raw_file=raw_file,
        status="ok",
        rows_written=valid.height,
        rows_rejected=rejected.height,
    )


def run_bronze(config: PlatformConfig) -> list[BronzeFileResult]:
    """Standardize every ``data/raw/*.parquet`` file into Bronze.

    Files are processed in sorted order, so a run's output is deterministic
    regardless of filesystem iteration order.

    Args:
        config: Platform configuration.

    Returns:
        One result per raw file found, in sorted file-name order.
    """
    raw_dir = config.storage.layer_path(MedallionLayer.RAW)
    raw_files = sorted(raw_dir.glob("*.parquet"))

    with open_session(config) as session, manifest.open_manifest(config) as manifest_connection:
        return [_process_one_file(session, manifest_connection, raw_path) for raw_path in raw_files]
