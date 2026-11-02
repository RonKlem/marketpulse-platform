# Data Contract: `bronze_market_prices` (standardized equity/ETF daily bars)

This platform's second formal data contract. Covers
`data/bronze/market_prices/` and its sibling rejection dataset
`data/bronze/market_prices_rejected/` --- both produced by
`marketpulse bronze` via `src/marketpulse/transform/`. See
[ADR-0004](../adr/0004-raw-vs-bronze-responsibilities.md) for why Bronze
exists as a distinct layer from Raw, and
[`architecture.md`](../../architecture.md) §4.3 for how `bronze/` fits the
broader medallion layout. The input to this layer is
[`market_prices`](market_prices.md), the Raw contract.

---

## Scope

| | |
|---|---|
| Location | `data/bronze/market_prices/symbol=<SYMBOL>/ingestion_date=<DATE>/*.parquet` |
| Rejected rows | `data/bronze/market_prices_rejected/symbol=<SYMBOL>/ingestion_date=<DATE>/*.parquet` |
| Producer | `src/marketpulse/transform/` (`bronze.py` standardizes, `validation.py` splits, `service.py` orchestrates and lands via `AnalyticsSession.write`) |
| Cadence | On demand, via `marketpulse bronze`, after `marketpulse ingest` |
| Source | `data/raw/<symbol>.parquet`, one Bronze run per raw file |

## Schema

| Column | Type | Nullable | Description |
|---|---|---|---|
| `symbol` | `Utf8` | No | Ticker, upper-cased. Part of the business key. Passed through from Raw unchanged. |
| `trade_date` | `Date` | No | UTC calendar date of the bar. Part of the business key. Passed through from Raw unchanged. |
| `open` | `Float64` | No | Opening price. Passed through from Raw unchanged. |
| `high` | `Float64` | No | High price. Passed through from Raw unchanged. |
| `low` | `Float64` | No | Low price. Passed through from Raw unchanged. |
| `close` | `Float64` | No | Closing price. Passed through from Raw unchanged. |
| `volume` | `Int64` | No | Shares traded. Passed through from Raw unchanged. |
| `adj_close` | `Float64` | **Yes** | Split/dividend-adjusted close. The only business column this contract allows to be null, inherited from the Raw contract. |
| `source_system` | `Utf8` | No | Constant `"yahoo_finance"`. Passed through from Raw unchanged. |
| `ingestion_timestamp` | `Datetime(UTC)` | No | When the row's Raw fetch ran. Passed through from Raw unchanged. |
| `processing_timestamp` | `Datetime(UTC)` | No | When this row's Bronze run touched it. One value per file per Bronze run, not per row --- it answers "when did Bronze process this," which is identical for every row a single run produces. Kept distinct from `ingestion_timestamp` deliberately: collapsing the two would destroy the ability to measure ingestion-to-Bronze latency. |
| `ingestion_date` | `Date` | No | `ingestion_timestamp` truncated to a calendar date. The Hive partition column. Low-cardinality by construction (one value per day a pipeline runs), avoiding the high-cardinality-partition anti-pattern documented in [`docs/architecture/local-analytics.md`](../architecture/local-analytics.md#partitioning). |
| `record_hash` | `UInt64` | No | `hash(symbol, trade_date, open, high, low, close, volume, adj_close)`. Deliberately excludes every metadata column, so re-running Bronze over unchanged source values reproduces the same hash regardless of when it ran. This is an idempotency / future-change-detection signal, **not a row-identity key** --- `(symbol, trade_date)` remains what identifies a row. Nothing in this layer branches logic on this column yet; see "Future recommendations" below. |

`market_prices_rejected` carries every column above plus:

| Column | Type | Nullable | Description |
|---|---|---|---|
| `rejection_reasons` | `Utf8` | No | Comma-joined list of every rule the row violated, e.g. `"invalid_price_relationship, invalid_volume"`. A single `Utf8` column rather than a `List[Utf8]`, deliberately: simpler to filter in ad-hoc SQL (`WHERE rejection_reasons LIKE '%duplicate%'` via `marketpulse query`) at the minor cost of no array-contains query later. |

## Business key

`(symbol, trade_date)`, inherited unchanged from the Raw contract. Bronze
does not deduplicate across raw files or across runs --- a duplicate within
one standardization is caught by the quality rules below and quarantined;
a duplicate introduced by running Bronze over the same raw content twice is
prevented by the manifest (see "Incremental processing" below), not by a
dataset-wide uniqueness scan.

## Data ownership

`src/marketpulse/transform/bronze.py` owns standardizing one raw file's
schema and metadata. `src/marketpulse/transform/validation.py` owns the
row-level quality gate that splits standardized rows into
`market_prices` and `market_prices_rejected`. Downstream readers must treat
`bronze/market_prices` as **standardized but not yet conformed**: it is
still exactly the rows one source produced, typed and metadata-enriched,
not deduplicated against a second source and not aggregated. Cross-source
conforming, deduplication across ingestion runs, and business metrics
belong to Silver and Gold (ADR-0004), not to this layer.

## Quality expectations

Enforced by `src/marketpulse/transform/bronze.py::standardize` (frame-level)
and `src/marketpulse/transform/validation.py::split` (row-level), run on
every Bronze invocation. The split exists because a schema violation means
*no* row in the file can be trusted, while a row-level violation is
specific to that row --- so a frame-level failure aborts standardizing that
one raw file (the next file in the run is unaffected), while a row-level
failure quarantines only the offending row.

| Check | Level | Catches | Outcome |
|---|---|---|---|
| Required columns present | Frame | A raw file missing a column the Bronze contract expects | `DataQualityError`; the raw file is not standardized, and is retried on the next run |
| Column datatypes | Frame | A raw file with a column of the wrong type | `DataQualityError`; the raw file is not standardized, and is retried on the next run |
| Duplicate business key | Row | More than one row for the same `(symbol, trade_date)` within the file being standardized | Every row sharing the key is rejected, with reason `duplicate_business_key` |
| Missing timestamp | Row | A null `trade_date` or `ingestion_timestamp` | Rejected, with reason `missing_timestamp` |
| Invalid price relationship | Row | `high` less than `open`, `close`, or `low`; or `low` greater than `open` or `close`; **or any of the four price columns is null**, which makes the relationship unverifiable rather than merely false | Rejected, with reason `invalid_price_relationship` |
| Invalid volume | Row | A null or negative `volume` | Rejected, with reason `invalid_volume` |

**Every row-level predicate is null-safe by construction, and this is
load-bearing, not incidental.** Polars' comparison operators follow Kleene
(three-valued) logic: a comparison against a null operand evaluates to
`null`, not `false`. A naive implementation that filtered on
`~is_bad`/`is_bad` without resolving `null` to a definite boolean would
silently **drop the row from both outputs** rather than quarantining it,
violating the invariant this contract exists to guarantee: every row Bronze
reads lands in exactly one of `market_prices` or `market_prices_rejected`.
`split()` raises `RuntimeError` --- not a data-quality error, a defect in
the module itself --- if that invariant is ever violated, rather than
silently returning fewer rows than it was given. Confirmed by
`tests/unit/test_transform_validation.py::TestRowConservation`.

A row may violate more than one rule simultaneously; `rejection_reasons`
reports all of them, not just the first one matched.

## Incremental processing

Bronze is incremental, not a full reprocess on every run. A dedicated
manifest --- a DuckDB table at `<storage root>/_manifest/bronze.duckdb`,
scoped to Bronze alone and not shared with any future Silver or Gold
catalog --- records each raw file's size and modification time at the
point it was last **successfully** standardized. A raw file already
recorded as successful at its current size and mtime is skipped. A file
that previously **failed** is always retried on the next run, regardless of
whether its size or mtime has changed since the failed attempt.

This is a size/mtime precondition, not a content hash --- the same
trade-off `make` and `rsync` make: cheap to check, at the cost of a false
negative (reprocessing a file whose content happens to be byte-identical
despite a changed mtime). The honest limitation this creates: ingestion
currently performs a full-refresh overwrite of each raw file
([`market_prices.md`](market_prices.md#known-limitations)), so in practice
a raw file's mtime changes on every `marketpulse ingest` run even when the
underlying values are unchanged, meaning Bronze will usually reprocess
every raw file on every invocation that follows a fresh ingestion. That is
a correct consequence of what Bronze can know without reading the file's
content, not a defect to work around in this layer.

## Known limitations

**Column *names* are standardized mostly by enforcement, not active
renaming, for the current single source.** Yahoo Finance's raw column
names (`src/marketpulse/ingestion/yahoo.py`) are already the names this
contract expects. The schema check in `standardize()` is what would catch
--- not silently rename --- a future second source whose native names
differ; actual cross-source name conforming is Silver's job (ADR-0004).

**Semantic data-quality rules are explicitly out of scope here.** The
checks above are all *structural*: a schema or transport problem, or a
row-level predicate that needs no domain judgment to evaluate (the same
category as the checks in
[`market_prices.md`](market_prices.md#quality-expectations)). A
*semantically* wrong but structurally valid row --- a correctly-ordered but
materially stale price repeated through a halt, for instance --- is not
caught here and is deferred to `src/marketpulse/quality/`, once that
package has a real second consumer to design its API against (ADR-0004).

**`record_hash` is computed and stored, not yet consumed.** No logic in
this layer branches on it. See "Future recommendations" below.

## Future partitioning recommendations

The current `(symbol, ingestion_date)` partitioning is sized for Bronze's
own write pattern: each Bronze run stamps one `ingestion_date` across
everything it touches, so partitions grow by one new directory per symbol
per day the pipeline runs, not per row. If a future source ingests at
sub-daily cadence, revisit whether `ingestion_date` should instead be
derived from the Raw file's own `ingestion_timestamp` bucketed more
coarsely (e.g. weekly), to avoid the high-cardinality-partition anti-pattern
[`docs/architecture/local-analytics.md`](../architecture/local-analytics.md#partitioning)
warns against.

## Future Delta Lake considerations

Per [ADR-0002](../adr/0002-polars-duckdb-for-local-development.md)'s
promotion boundary: once this dataset moves to Databricks, `bronze.market_prices`
becomes a Delta table under Unity Catalog governance. `record_hash` is
positioned to directly support a `MERGE`-based upsert at that point ---
matching on `(symbol, trade_date)` and using `record_hash` to skip a row
whose value columns are unchanged --- which is the same capability a future
local Silver layer could build without Delta, since the hash is already
present in Bronze today. No column added here needs to change shape to
support that; only the write path does.
