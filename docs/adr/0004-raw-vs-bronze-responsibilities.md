# ADR-0004: Raw vs Bronze responsibilities

- **Status:** Accepted
- **Date:** 2026-11-01
- **Deciders:** Ron Klem

## Status

Accepted

## Context

`architecture.md` §4.3 already names the four medallion zones and gives each
a one-line charter: `raw/` is source bytes, unmodified and immutable;
`bronze/` is "parsed and typed, still source-shaped"; `silver/` is
"conformed, deduplicated, validated"; `gold/` is "modelled for consumption."
`MedallionLayer.BRONZE` has existed as a enum value since that document was
written, fully wired through `StorageConfig.layer_path`/`dataset_path`,
`AnalyticsSession.scan`/`write`, and the CLI's `--layer` choice --- but
`src/marketpulse/transform/` has been an empty Phase 2 stub, so the charter
has never been tested against actual code.

The charter is a sentence, not a specification. Writing the first real
Bronze transformation forces four questions the one-liner does not answer:

1. **Where does structural enforcement end and business logic begin?**
   `docs/data-contracts/market_prices.md` already draws part of this line:
   Raw's four validation checks (schema, nulls, duplicates, date range) are
   explicitly "structural," not "semantic," and the data contract already
   says semantic validation is deferred to "the Bronze/Silver
   transformations of Phase 2." Implementing Bronze is what makes that
   deferral concrete: does a row-level rule like "high must not be less than
   low" belong in Bronze (structural, no domain judgment needed) or in the
   not-yet-designed `quality/` package (`src/marketpulse/quality/__init__.py`
   is explicit that it is scoped to *semantic* expectations schema
   validation cannot catch)?
2. **What happens to a row that fails a Bronze-level check?** Raw's answer
   --- reject the whole file, land nothing --- is viable at Raw because Raw
   is one file per symbol and a transport-level failure genuinely taints the
   whole fetch. Bronze reads already-landed, already-structurally-valid
   files; a single bad row within an otherwise good file is a different
   failure shape, and "reject the whole file" would discard good rows
   alongside bad ones for no reason tied to the actual failure.
3. **What new metadata does a platform layer, as opposed to a connector, owe
   downstream consumers?** Raw already carries `source_system` and
   `ingestion_timestamp`, and the Raw contract calls `source_system`
   "Operational metadata, present for Bronze-layer compatibility" ---
   language written before Bronze existed, anticipating that Bronze would be
   the layer to actually use it. What else does a "standardized, typed"
   layer need to promise that Raw does not: a processing timestamp distinct
   from the ingestion timestamp, a content-change signal, both?
4. **Does Bronze reprocess everything on every run, or track what it has
   already done?** Raw's own full-refresh-overwrite limitation
   (`market_prices.md`, "Known limitations") means every `marketpulse
   ingest` rewrites a raw file's mtime even when its values are unchanged.
   Bronze is the first layer with its own distinct processing step, so it is
   the first place this platform needs an answer to "did I already do this
   work," rather than inheriting Raw's answer (there isn't one; Raw
   overwrites).

None of these four questions has a single universally correct answer ---
Databricks' own medallion documentation and dbt's staging/intermediate/marts
convention answer at least two of them differently from each other, as the
Alternatives section below details. This ADR exists because the choice is
hard to reverse (it shapes every dataset Bronze will ever land, and the
`quality/` package's eventual API will be designed around whatever boundary
this ADR draws) and has credible alternatives a competent engineer would
pick instead.

## Decision

**Bronze's job is standardization: schema and datatype enforcement,
platform and lineage metadata, and structural (not semantic) row-level
quality quarantine. Bronze never aggregates, joins across datasets, or
computes a business metric.**

Specifically:

1. **Structural vs. semantic is the dividing line between Bronze and the
   future `quality/` package**, not "simple vs. complex" or "built vs. not
   yet built." A check belongs in Bronze if it needs no domain judgment to
   evaluate --- schema shape, null timestamps, an impossible price ordering,
   a negative volume. A check belongs in `quality/` if it requires knowing
   something about markets that schema alone cannot encode --- a
   split-adjustment that is numerically plausible but wrong, a stale quote
   repeated through a halt. Bronze's four row-level rules
   (`src/marketpulse/transform/validation.py`) are deliberately named and
   scoped identically to Raw's four structural checks
   (`src/marketpulse/ingestion/validation.py`): same category, one layer
   later.
2. **A frame-level (schema) failure aborts standardizing one raw file; a
   row-level failure quarantines one row.** Schema and dtype mismatches
   raise `DataQualityError` and abort that file --- no row in a
   structurally wrong file can be trusted, matching Raw's own
   all-or-nothing response to a validation failure. Everything else
   (duplicate key, missing timestamp, invalid price relationship, invalid
   volume) is evaluated per row: valid rows land in
   `bronze/market_prices`, invalid rows land in
   `bronze/market_prices_rejected` with their specific reasons attached,
   and nothing aborts the batch for a row-level problem. This is the
   **quarantine** pattern, chosen over fail-fast (any violation aborts the
   whole file) or log-and-pass-through (write every row regardless,
   flagged): fail-fast would discard good rows for an unrelated row's
   problem; log-and-pass-through would make every downstream reader
   re-implement the filtering Bronze already has the information to do
   once.
3. **Every row-level predicate must be null-safe by explicit construction,
   not by assumption.** Polars' comparison operators propagate `null`
   (Kleene logic) rather than collapsing to `false`, so a naive predicate
   silently drops a null-containing row from *both* the valid and rejected
   outputs instead of quarantining it. `validation.split()` resolves every
   predicate to a definite boolean before using it to partition the frame,
   and raises if row conservation is ever violated --- treated as a defect
   in the module, not a data problem, so it is a plain `RuntimeError`
   rather than a `MarketPulseError` subtype a caller might catch and
   swallow.
4. **Bronze adds exactly three new columns**: `processing_timestamp` (when
   this run touched the row, distinct from Raw's `ingestion_timestamp` so
   ingestion-to-Bronze latency stays measurable), `ingestion_date` (the Hive
   partition column, derived from `ingestion_timestamp` rather than
   `processing_timestamp` so re-running Bronze on old Raw files does not
   scatter them across today's partition), and `record_hash` (a hash over
   the business key and value columns only, excluding every metadata
   column, so re-running Bronze on unchanged source values reproduces the
   same hash regardless of when it ran). `record_hash` is computed and
   stored now; nothing in this pass consumes it. That is deliberate ---
   see Revisit When.
5. **Bronze is incremental against a manifest scoped to Bronze alone.** A
   dedicated DuckDB table tracks each raw file's size and modification time
   at its last successful standardization; a file matching that
   size/mtime is skipped, a file that previously failed is always retried.
   This manifest is not a shared Silver/Gold catalog --- a future layer
   that needs similar tracking should design it against its own real
   requirements, not inherit a schema guessed here before a second
   consumer exists.
6. **Column *naming* standardization is honestly mostly enforcement, not
   active transformation, for the current single source.** Yahoo's raw
   names are already Bronze's expected names. The schema check is what
   would catch --- not silently paper over --- a future second source
   whose native names differ.

## Consequences

### Positive

- **The `quality/` package's eventual scope is now evidence-based, not
  speculative.** Four concrete structural checks exist in Bronze and four
  already exist in Raw; whatever `quality/` builds next has eight worked
  examples of what it explicitly does *not* need to re-handle, rather than
  a blank page.
- **No row is ever silently lost.** The quarantine split, combined with the
  row-conservation invariant `validation.split()` enforces and tests
  (`tests/unit/test_transform_validation.py::TestRowConservation`), means a
  bad row is always inspectable at `bronze/market_prices_rejected`, never
  simply absent.
- **Re-running Bronze is close to free when nothing changed.** The manifest
  turns `marketpulse bronze` into a no-op for a raw file already
  successfully processed at its current size and mtime.
- **The boundary is enforced by the same test tiering as the rest of the
  platform.** `tests/unit/test_transform_validation.py` exercises every
  rule and the conservation invariant with no engine;
  `tests/integration/test_transform_service.py` exercises the real
  Parquet/DuckDB round trip.

### Negative

- **The manifest's size/mtime check is a precondition, not a content
  hash**, so it trades a false negative (reprocessing unchanged content
  after a cosmetic rewrite) for never reading a file to decide whether to
  read it. Combined with Raw's existing full-refresh-overwrite behavior,
  Bronze will in practice reprocess every raw file on every run that
  follows a fresh `marketpulse ingest` --- a compounding limitation, not a
  new one, but worth stating plainly rather than letting it surface as a
  surprise.
- **`record_hash` is a half-built capability.** It is correct and tested,
  but nothing consumes it yet, which means its value is unproven until a
  Silver-layer change-data-capture path is built against it (see Revisit
  When). Shipping a column before its consumer exists is a deliberate bet
  that Silver's design will benefit from it being already present, not a
  completed feature.
- **The structural/semantic line drawn here will be tested, not just
  stated, the day `quality/` is actually designed.** It is possible a real
  semantic check turns out to need information Bronze's row-level model
  does not expose (e.g. a prior day's closing price for a continuity
  check), which would mean revisiting this boundary rather than confirming
  it.

### Neutral

- Bronze depends on `analytics` (via `AnalyticsSession`) where `ingestion`
  deliberately does not; this is a difference in requirements, not a
  layering violation --- `ingestion/storage.py`'s bypass of
  `AnalyticsSession` is motivated by a flat, unpartitioned target layout
  that does not apply to Bronze's Hive-partitioned output.
- The manifest adds a second DuckDB file to the lakehouse
  (`<storage root>/_manifest/bronze.duckdb`), distinct from
  `analytics.duckdb_database`. Documented in
  `src/marketpulse/transform/manifest.py` as deliberate: conflating
  orchestration state with the lakehouse's own (normally in-memory) query
  engine database would couple two settings that have nothing to do with
  each other.

## Alternatives Considered

### Alternative: Databricks' own medallion convention --- Bronze as a raw, unvalidated landing copy

Databricks' commonly published medallion guidance treats **Bronze** as the
first landing zone for raw data in near-native form (sometimes including the
initial ingestion step itself), with validation and standardization pushed
into Silver. Under that convention, what this ADR calls "Bronze" would
largely be relabeled "Silver," and this platform's `raw/` zone would not
exist as a separate concept at all.

**Rejected because** this platform's `raw/` zone is already load-bearing for
a reason specific to its domain, not a stylistic preference: ADR-0001
establishes that economic series are *revised* after publication, which
makes an immutable, unconformed landing zone "the only record of what a
source actually said on a given date" --- a requirement Databricks' generic
guidance does not carry, because it is not solving for point-in-time
correctness. Collapsing Raw and Bronze into one zone would lose the
immutability guarantee Raw exists to provide the moment any standardization
touches the same data. Keeping them distinct, with Raw immutable and Bronze
the first standardized copy, is consistent with `architecture.md` §4.3's
layout, which predates this ADR and was not revisited lightly.

### Alternative: dbt's staging / intermediate / marts layering

dbt's convention splits transformation into **staging** (one-to-one with a
source table, light renaming and type casting only, no business logic),
**intermediate** (joins and reusable logic), and **marts** (consumption-
ready, business-defined). Staging maps closely to this ADR's Bronze; the
interesting divergence is that dbt's staging models are conventionally
*views*, computed on read, not materialized datasets written to disk.

**Rejected as a literal mapping because** this platform's engine choice
(ADR-0002) is built around Parquet-at-rest as the unit of exchange between
zones --- `AnalyticsSession.scan`/`write` operate on Parquet directories,
and the promotion path to Databricks (ADR-0002's "promotion boundary")
depends on zone names corresponding to physical storage locations on both
sides, local and distributed. A view-based staging layer would have no
direct Delta-table equivalent to promote to. The *principle* dbt's staging
layer encodes --- one certain input, mechanical typing and renaming, no
business logic --- is exactly what this ADR adopts for Bronze; only the
materialization strategy differs, and that difference is inherited from
ADR-0002, not reconsidered here.

### Alternative: No Bronze zone --- Raw feeds Silver directly

Skip Bronze entirely: have Silver read Raw's files directly, performing
schema enforcement, metadata enrichment, and conforming all in one step.

**Rejected because** it would force every future Silver transformation to
re-implement the same structural gate (schema check, null timestamp check,
row-level quarantine) that this ADR establishes once, in Bronze, for every
dataset that will ever pass through it. It would also remove the one place
this platform can prove "this data is at least structurally sound" as an
independently testable, independently inspectable artifact on disk
(`bronze/market_prices_rejected` is directly queryable via `marketpulse
query` without re-deriving it from Raw). The cost --- one more zone to
write to and read from --- is small against that benefit, and
`architecture.md` already committed to the four-zone layout before this ADR
was written.

### Alternative: Fail-fast instead of quarantine for row-level violations

Abort standardizing an entire raw file if *any* row fails a row-level
check, mirroring Raw's own all-or-nothing response to a validation failure.

**Rejected because** Raw's all-or-nothing response is justified by Raw's
failure mode being structural and file-wide (a malformed response, a
transport bug) --- not by a principle that any violation anywhere should
void an entire file. A single row with a negative volume says nothing
about whether the other 5,029 rows in the same file are trustworthy;
discarding all of them destroys information for no reason tied to the
actual failure. Quarantine preserves exactly the same visibility into what
went wrong (the rejected dataset) with none of that cost.

### Alternative: Log-and-pass-through instead of quarantine

Write every row --- valid and invalid --- into `bronze/market_prices`,
with a quality-flag column, and let Silver filter.

**Rejected because** it pushes a decision Bronze already has every piece
of information to make onto every future Silver consumer, who would each
need to remember to filter on the flag. It also means a naive downstream
query (`SELECT avg(close) FROM bronze.market_prices`) silently includes
nonsense rows by default rather than excluding them by default --- the
opposite of what a "standardization" layer should guarantee a consumer.

## Revisit When

- **A second raw source is added.** This ADR's column-naming position
  ("mostly enforcement, not active renaming") holds only because Yahoo's
  native names already match Bronze's expected names. A second source
  with different native names is the point at which `standardize()` needs
  an actual per-source renaming step, not just a schema gate --- revisit
  whether that renaming still belongs in Bronze (per-source, still no
  cross-source conforming) or needs to move to Silver.
- **`record_hash` gets a real consumer.** The column is deliberately
  speculative --- computed and stored, not yet used by anything. If a
  Silver-layer change-data-capture path is built against it (see
  `docs/data-contracts/bronze_market_prices.md`'s "Future Delta Lake
  considerations"), or if a reasonable prototype shows it is *not* useful
  for that purpose, record the outcome here or in a superseding ADR rather
  than letting the column's purpose go undocumented.
- **A real semantic data-quality rule turns out to need information
  Bronze's per-row model does not expose** --- e.g., a continuity check
  against the prior trading day's close, which requires looking across
  rows rather than within one. That would mean either passing more context
  into `quality/` than this ADR assumed, or moving some checks presently
  classified as "structural" to re-examine whether they are actually
  semantic. Either outcome means revisiting the dividing line stated in
  the Decision, not just `quality/`'s implementation.
- **Ingestion stops being a full-refresh overwrite.** If a future change
  makes Raw append-only or content-addressed, the manifest's size/mtime
  precondition becomes far more effective (most re-ingestions would
  correctly skip), and it may be worth revisiting whether a content hash
  is now cheap enough to prefer over size/mtime.
- **A Silver or Gold layer needs file-processing tracking of its own.**
  This ADR deliberately scoped the manifest to Bronze alone rather than
  guessing at a shared schema. The day a second layer needs the same
  capability is the day to design that shared shape, informed by two real
  consumers instead of one imagined one.

## References

- [ADR-0001](0001-why-a-financial-market-platform.md) --- the point-in-time
  correctness requirement that makes Raw's immutability, and therefore the
  Raw/Bronze split, load-bearing rather than stylistic
- [ADR-0002](0002-polars-duckdb-for-local-development.md) --- the
  Polars/DuckDB engine policy this layer follows, and the promotion
  boundary that constrains Bronze to physical Parquet rather than a
  view-based staging layer
- [ADR-0003](0003-why-yahoo-finance-for-initial-ingestion.md) --- the Raw
  connector whose output this layer standardizes
- [`docs/data-contracts/market_prices.md`](../data-contracts/market_prices.md)
  --- the Raw contract this layer reads, including the full-refresh-overwrite
  limitation Bronze's manifest inherits
- [`docs/data-contracts/bronze_market_prices.md`](../data-contracts/bronze_market_prices.md)
  --- the schema and guarantees this ADR's decision produces
- [`architecture.md`](../../architecture.md) §4.3 --- the medallion layout
  this ADR is the first to implement against
- [Databricks: What is the medallion lakehouse architecture?](https://www.databricks.com/glossary/medallion-architecture) --- the industry convention this ADR's first alternative compares against
- [dbt: How we structure our dbt projects](https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview) --- the staging/intermediate/marts convention this ADR's second alternative compares against
