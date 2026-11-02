"""Row-level quality rules for standardized Bronze frames.

These four checks -- duplicate business key, missing timestamp, invalid price
relationship, invalid volume -- are the same *structural* category as
:mod:`marketpulse.ingestion.validation`'s checks: each is a row-level
predicate that needs no domain judgment to evaluate. They are not the
*semantic* expectations (a plausible but wrong value, such as a correctly
ordered but materially stale price) that :mod:`marketpulse.quality` is scoped
to once its own Phase 2 design exists -- see that package's docstring and
ADR-0004.

Every predicate here must be null-safe. Polars' comparison operators follow
Kleene (three-valued) logic: a comparison against a null operand evaluates to
``null``, not ``False``. A naive ``frame.filter(~is_bad)`` /
``frame.filter(is_bad)`` split silently drops a row whose ``is_bad`` is itself
null from *both* halves -- it is neither kept nor rejected, which breaks the
"every row is accounted for" invariant a quarantine design depends on. Every
predicate below is resolved to a definite boolean (via ``fill_null`` or an
explicit ``is_null`` check) before it is used to split the frame, and
``split`` asserts the conservation invariant by construction rather than
trusting each predicate to have gotten it right.

The business key checked by :func:`_duplicate_business_key` comes from
:mod:`marketpulse.contracts.bronze_market_prices`, the single source of truth
for this dataset's contract.
"""

from __future__ import annotations

import polars as pl

from marketpulse.contracts.bronze_market_prices import BUSINESS_KEY

__all__ = ["split"]

_REASON_DUPLICATE_KEY: str = "duplicate_business_key"
_REASON_MISSING_TIMESTAMP: str = "missing_timestamp"
_REASON_INVALID_PRICE: str = "invalid_price_relationship"
_REASON_INVALID_VOLUME: str = "invalid_volume"


def _duplicate_business_key() -> pl.Expr:
    """Flag every row sharing a ``(symbol, trade_date)`` key with another.

    ``is_duplicated`` on a struct already returns a definite (non-null)
    boolean even when a field is null -- two rows both missing ``trade_date``
    for the same symbol are indistinguishable from each other and are
    correctly flagged as duplicates of one another.
    """
    return pl.struct(*BUSINESS_KEY).is_duplicated()


def _missing_timestamp() -> pl.Expr:
    """Flag a row missing either its business or operational timestamp."""
    return pl.col("trade_date").is_null() | pl.col("ingestion_timestamp").is_null()


def _invalid_price_relationship() -> pl.Expr:
    """Flag a row whose high/low/open/close ordering is impossible.

    A null in any of the four price columns makes the relationship
    unverifiable rather than merely false, and a Kleene-logic comparison
    against it returns ``null``. ``fill_null(True)`` resolves that
    indeterminate case to "invalid" -- an unverifiable price relationship is
    treated the same as a violated one, which is the conservative reading and
    the one that preserves row conservation.
    """
    ordering_violated = (
        (pl.col("high") < pl.col("low"))
        | (pl.col("high") < pl.col("open"))
        | (pl.col("high") < pl.col("close"))
        | (pl.col("low") > pl.col("open"))
        | (pl.col("low") > pl.col("close"))
    )
    return ordering_violated.fill_null(True)


def _invalid_volume() -> pl.Expr:
    """Flag a row with a missing or negative volume."""
    return pl.col("volume").is_null() | (pl.col("volume") < 0)


def split(frame: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Split a standardized Bronze frame into valid and rejected rows.

    Args:
        frame: Output of :func:`marketpulse.transform.bronze.standardize`.

    Returns:
        A ``(valid, rejected)`` pair. ``rejected`` carries every input column
        plus ``rejection_reasons``, a comma-joined list of every rule a row
        violated. ``valid`` carries the input columns unchanged.
        ``valid.height + rejected.height == frame.height`` always: every row
        in ``frame`` lands in exactly one of the two outputs.
    """
    violations: dict[str, pl.Expr] = {
        _REASON_DUPLICATE_KEY: _duplicate_business_key(),
        _REASON_MISSING_TIMESTAMP: _missing_timestamp(),
        _REASON_INVALID_PRICE: _invalid_price_relationship(),
        _REASON_INVALID_VOLUME: _invalid_volume(),
    }

    reason_terms = [
        pl.when(expr).then(pl.lit(reason)).otherwise(None) for reason, expr in violations.items()
    ]
    reasons = pl.concat_list(reason_terms).list.drop_nulls().list.join(", ")

    annotated = frame.with_columns(rejection_reasons=reasons)
    is_bad = annotated["rejection_reasons"] != ""

    valid = annotated.filter(~is_bad).drop("rejection_reasons")
    rejected = annotated.filter(is_bad)

    if valid.height + rejected.height != frame.height:
        # A bug in one of the predicates above, not a data problem: a
        # correctly null-safe predicate always resolves to a definite
        # boolean, so every row matches exactly one of ~is_bad / is_bad.
        # Raised as a plain RuntimeError, not a MarketPulseError, because the
        # CLI reports MarketPulseError as a clean one-line failure -- this is
        # a defect in this module and should keep its traceback (cli.py).
        msg = (
            f"split() accounted for {valid.height + rejected.height} of "
            f"{frame.height} input rows; a validation predicate is not null-safe"
        )
        raise RuntimeError(msg)
    return valid, rejected
