"""Authoritative schema and business key definitions for every dataset.

Single source of truth replacing the schema triplication identified in
docs/reviews/fable-review-2026-11-02.md (S1.4): the same column set no longer
lives independently in ``ingestion/validation.py``, ``transform/bronze.py``,
and a markdown table. Both validators import from here; the markdown
contracts in ``docs/data-contracts/`` continue to describe these definitions
in prose.

This module defines schemas and business keys only. It does not implement
Raw/Bronze vintaging, ``as_of()`` resolution, or Silver -- see
docs/adr/0005-bronze-vintages-silver-current-state.md for that future
direction; this module is structured so it does not work against it.
"""

from __future__ import annotations

from marketpulse.contracts import bronze_market_prices, market_prices

__all__ = ["bronze_market_prices", "market_prices"]
