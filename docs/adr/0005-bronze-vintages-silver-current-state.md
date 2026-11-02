# ADR-0005: Bronze stores append-only vintages; Silver resolves current state

- **Status:** Proposed
- **Date:** 2026-11-02
- **Deciders:** Ron Klem
- **Supersedes:** ADR-0004 decisions 4 (`record_hash`) and 5 (the manifest). Its other decisions stand.

## Status

Proposed

## Context

ADR-0001 stakes the platform on point-in-time correctness: revisions preserved,
training sets reconstructible as of a knowledge date. Four ADRs later nothing
implements it and the shipped behaviour contradicts it. Measured at `70b00c9`:

- `write_raw_bars` overwrites `data/raw/<symbol>.parquet` every run, in a zone
  `architecture.md` labels IMMUTABLE. Yahoo restates `adj_close` retroactively
  on every split and dividend, so this destroys real revisions.
- `raw/` holds a parsed frame; the JSON body is discarded. If Yahoo renames a
  field, history cannot be re-parsed — only re-fetched, and Yahoo serves no
  as-of history.
- Three Bronze runs over one 2-row raw file produced **4 rows for 2 business
  keys**, undetected. The contract credits the manifest with preventing this,
  but the manifest keys on size/mtime, which Raw's overwrite changes every run.
- Bronze's apparent same-day idempotency is a filename collision. Verified:
  `write_parquet(partition_by=...)` leaves untouched partitions in place and
  overwrites touched ones only because Polars names every file
  `00000000.parquet`. A differing file count per partition leaves stale files.
- `record_hash` uses `pl.struct(...).hash()`. Polars 1.44.2's docstring: *"does
  not guarantee stable results across different Polars versions"*, against a
  declared `polars>=1.30,<2`. `UInt64` has no Spark equivalent and Spark's
  `hash()` is 32-bit Murmur3, so it cannot serve the cross-engine `MERGE` it
  was built for.

Three questions block every later layer: Bronze's grain, which timestamp orders
knowledge, and where as-of resolution lives. Deciding wrongly is expensive —
the grain of an append-only store cannot be applied retroactively to data
already discarded.

## Decision

**Knowledge time is the only axis that may affect a query result. Raw stores
source bytes as append-only vintages; Bronze stores parsed rows as append-only
vintages; Silver is one materialized as-of call and owns no resolution rule of
its own.**

1. **Raw is append-only, content-addressed source bytes**, landing gzipped at
   `raw/yahoo_chart/symbol=<SYM>/ingestion_date=<D>/<sha256-of-body>.json.gz`
   — never overwritten, never parsed in place; parsing moves to Bronze. `raw/`
   becomes actually raw and actually immutable, and a byte-identical refetch is
   a no-op by construction: the file already exists. `write_raw_bars` and the
   flat `raw/<symbol>.parquet` layout are deleted.

2. **A Bronze dataset is the full set of rows one source asserted, at every
   knowledge time it asserted them.** Grain is
   `(symbol, trade_date, ingestion_timestamp)`; the business key stays
   `(symbol, trade_date)`, with the vintage axis additional, not a replacement.
   Bronze is append-only — rows are never updated or deleted. The duplicate
   accumulation above is therefore not a defect to fix but the correct behaviour
   to *name*: those are vintages.

3. **The three timestamps have non-overlapping roles, and only one may affect
   an answer.**

   | Column | Axis | Affects a query result |
   |---|---|---|
   | `ingestion_timestamp` | **Knowledge time** — when the source asserted this | **Yes.** Sole vintage ordering key. |
   | `ingestion_date` | `ingestion_timestamp::date`; Hive partition | No. Layout and pruning only. |
   | `processing_timestamp` | Platform time — when our code ran | **Never.** |
   | `run_id` | One CLI invocation; lineage and forensics | **Never.** |

   The invariant this buys is the central correctness property and is cheap to
   test: **re-running Bronze over unchanged Raw vintages leaves `as_of(D)`
   identical for every `D`.** Any dependence on platform time breaks it — hence
   `processing_timestamp` is excluded from resolution outright, not merely
   ranked below `ingestion_timestamp` in a tie-break.

4. **`as_of(knowledge_date)` is the primitive; Silver is its cache.** Expressed
   once in DuckDB SQL, so it ports to Spark SQL (ADR-0002's promotion boundary,
   and the first transformation here that exercises it):

   ```sql
   SELECT * EXCLUDE (rn) FROM (
     SELECT *, row_number() OVER (
       PARTITION BY symbol, trade_date
       ORDER BY ingestion_timestamp DESC, record_hash ASC) AS rn
     FROM bronze_market_prices
     WHERE ingestion_date <= $knowledge_date
   ) WHERE rn = 1
   ```

   `silver/market_prices` is this query at the latest knowledge date,
   materialized by full rebuild (30,240 rows today — cost is noise). A test
   asserts `silver == as_of(max(ingestion_date))`, which stops the cache and the
   function from drifting apart.

5. **Tie-break: `ingestion_timestamp DESC`, then `record_hash`, then fail.**
   Equal hashes at one instant are the same row, so either is correct and the
   choice is deterministic. *Differing* hashes at one instant are contradictory
   knowledge — a defect, raised, never silently resolved.

6. **Silver owns exactly three things**: current-state resolution per rule 4,
   trading-calendar gap detection as a flag column, and cross-source conforming
   *once a second source exists*. Silver owns **none** of: returns, moving
   averages, volatility or any derived metric (Gold); joins to FRED (Gold);
   semantic quality rules (`quality/`); renaming for analyst convenience; any
   row-dropping "cleaning". Silver reads Bronze only — never Raw.

7. **`record_hash` survives, redesigned for portability.** `Utf8`, 64-char
   lower-hex SHA-256, computed in SQL over the business key and value columns:

   ```sql
   sha256(concat_ws('|', symbol, CAST(trade_date AS VARCHAR),
     coalesce(CAST(CAST(open AS DECIMAL(18,6)) AS VARCHAR), 'NULL'),
     -- high, low, close, adj_close cast identically
     coalesce(CAST(volume AS VARCHAR), 'NULL')))
   ```

   The `coalesce(..., 'NULL')` sentinel is load-bearing and corrects the obvious
   formulation: `concat_ws` **skips** null arguments, so `(x, NULL, y)` and
   `(x, y, NULL)` both render `'x|y'` and collide — verified on DuckDB 1.5.6.
   The fixed-scale decimal cast makes float rendering deterministic (`1.5` and
   `1.50000` both give `1.500000`) and ports better than `printf`; the
   expression reaches Spark SQL by swapping `sha256(x)` for `sha2(x, 256)`. It
   now has two real consumers — rules 5 and 8 — so it is no longer a column
   shipped ahead of its purpose.

8. **A no-change vintage is suppressed.** If an incoming vintage's
   `record_hash` multiset for a symbol equals the latest stored vintage's,
   Bronze writes nothing. `ingestion_date` therefore means *first known*, not
   *last confirmed* — the standard vintage semantic, stated because this is
   where suppression becomes observable. This is the dedup that matters, at the
   layer that can do it: for ADR-0002's 4,000-symbol universe, unsuppressed
   daily vintages cost **7.5 GB/year** against **~0.15 GB/year** at a plausible
   restatement rate.

9. **The manifest is deleted** — 319 lines plus 178 of tests. It answered "have
   I processed these bytes?" through a size/mtime proxy because Raw was
   overwritten. With Raw content-addressed the filesystem answers exactly: each
   Raw vintage's hash is its identity, Bronze writes one output per Raw vintage
   at a path derived from it, and re-processing overwrites a file with identical
   content. Idempotent with no tracked state and no delete-then-write
   primitive, hashing bytes already read for parsing.

10. **`run_id` is on every row of every layer from here forward**, bound into
    `log_context` at CLI entry so logs and data share one identifier.

## Consequences

### Positive

- Point-in-time correctness becomes demonstrable, not argued: one test — a
  training set built `as_of(D)` contains no value first known after `D` —
  proves ADR-0001's thesis.
- Three documented "deliberate limitations" become fixes: Raw overwrite, the
  no-op manifest, Bronze's unnamed duplicates. Net ~500 lines deleted.
- First transformation to exercise ADR-0002's SQL-portability claim, in the two
  places that matter most: resolution and hashing.
- Enables a question only a vintaged platform can answer — `adj_close`
  restatement frequency per symbol — which also measures how wrong the Raw
  contract's "equity bars don't have the revision problem" claim was.

### Negative

- **Raw grows unboundedly and will rarely dedup.** Yahoo embeds a current
  timestamp in `meta`, so bodies differ daily even when bars do not;
  content-addressing suppresses only exact refetches. ~150 MB/year gzipped at 6
  symbols; a real constraint at 4,000. Threshold in Revisit When.
- **Reading Bronze directly now gives wrong answers by default.** A naive
  `SELECT avg(close) FROM bronze.market_prices` averages across vintages.
  Mitigated by the contract and by Silver existing, not eliminated.
- **Two copies of history** (Raw bytes, Bronze rows): Raw is replayable but not
  queryable, Bronze queryable but not re-parseable.
- Both contracts, both schemas and the CLI change at once. A single-source,
  pre-consumer platform is the cheapest moment this will ever happen.

### Neutral

- `AnalyticsSession.write(partition_by=...)` is retained for Silver's rebuild.
  Bronze bypasses it, writing one explicit path per vintage, because the
  partition values are known scalars and the filename must be the Raw hash.
- Schema constants move to `contracts/`, ending the triplication across two
  validators and a markdown table.

## Alternatives Considered

### Alternative A: Bronze append-only vintages, Silver current state — chosen

Selected on the reversibility argument under D.

### Alternative B: Bronze current-state only, Silver stores history

**Rejected because** it puts the immutability guarantee *downstream* of a
destructive write. Bronze's overwrite discards the prior value before anything
preserves it, so Silver can only infer history by diffing its own previous
output — making recorded history a function of processing order and of whether
a run happened at all. A missed day is a permanently lost revision, inverting
the property ADR-0001 requires.

### Alternative C: Raw stores history, Bronze stores current state

**Rejected as insufficient rather than wrong** — Raw does store history here.
But as-of over Raw re-parses and re-validates gzipped JSON per query and
returns rows that passed no structural gate, since validation lives in Bronze.
The queryable artifact must be columnar: Raw proves what the source said,
Bronze makes it answerable.

### Alternative D: Bitemporal Silver (`knowledge_from`/`knowledge_to`, SCD2)

As-of becomes a range predicate rather than a window function, scanning less.
**Rejected now, on reversibility, with a measured threshold.** Closing out a
`knowledge_to` is an in-place update — the one operation an append-only store
forbids — so D cannot be adopted without surrendering the immutability A
provides. The ranges are wholly derivable from A's Bronze, so A → D is a pure
derivation available any day it is needed, while D → A is not: close-out
updates have already overwritten the evidence. A is strictly more reversible,
and no measurement shows the window function too slow — ADR-0002 measured a
grouped aggregation over 20.1M rows at 60 ms. Adopting SCD2 machinery before a
second source and a latency number exist is the mistake Revisit When guards
against.

## Revisit When

- **`as_of` p95 exceeds 2 s on the reference machine, or Bronze exceeds 20 GB
  on disk.** Either justifies Alternative D or a coarser vintage bucket.
- **Raw exceeds 5 GB gzipped.** Narrow the daily fetch to an incremental window
  plus a periodic full refetch, trading detection latency for storage.
- **A second source is added.** Cross-source conforming activates in Silver,
  and rule 5 needs a per-source precedence rule it does not have.
- **Two distinct `record_hash` values appear at one `ingestion_timestamp`.**
  Rule 5 fails by design; investigate as a defect before weakening the rule.
- **Sub-daily ingestion begins.** `ingestion_date` stops being
  low-cardinality-by-construction; revisit bucketing before partition count does.
- **A consumer needs Silver rebuilt incrementally.** Full rebuild is correct at
  30,240 rows; state the row count and wall time that changed the answer.

## References

- [ADR-0001](0001-why-a-financial-market-platform.md) — the point-in-time
  requirement this ADR is the first to implement
- [ADR-0002](0002-polars-duckdb-for-local-development.md) — the promotion
  boundary making resolution and hashing SQL, and the 20.1M-row measurements
  Alternative D is weighed against
- [ADR-0004](0004-raw-vs-bronze-responsibilities.md) — structural/semantic
  boundary and quarantine retained; decisions 4 and 5 superseded
- [`market_prices.md`](../data-contracts/market_prices.md),
  [`bronze_market_prices.md`](../data-contracts/bronze_market_prices.md) — both
  require revision under this ADR
- [`docs/reviews/fable-review-2026-11-02.md`](../reviews/fable-review-2026-11-02.md)
  — §1.7 and §3, which raised these questions
- [FRED ALFRED](https://alfred.stlouisfed.org/) — vintage series as prior art
- [Polars `Expr.hash`](https://docs.pola.rs/api/python/stable/reference/expressions/api/polars.Expr.hash.html)
  — the instability that retires the original `record_hash`
