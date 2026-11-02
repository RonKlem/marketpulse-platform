"""Medallion transformations: raw to bronze to silver to gold.

Status: Bronze implemented. Silver and Gold not yet implemented (Phase 2).

Bronze standardizes Raw's source-shaped data into a typed, metadata-enriched,
quality-gated dataset -- schema and datatype enforcement, platform and
lineage metadata, row-level quality quarantine. It performs no aggregation,
no cross-dataset joins, and no business metrics; those are Silver and Gold
concerns. See docs/data-contracts/bronze_market_prices.md and ADR-0004 for
the full scope and reasoning.

Transformations are Polars-first and lazy, so predicates and projections push
into the Parquet reader. Logic that will later run on Spark is expressed as SQL
where practical, because DuckDB SQL ports to Spark SQL and Polars expressions do
not (ADR-0002).
"""

from __future__ import annotations

from marketpulse.transform.service import BronzeFileResult, run_bronze

__all__: list[str] = ["BronzeFileResult", "run_bronze"]
