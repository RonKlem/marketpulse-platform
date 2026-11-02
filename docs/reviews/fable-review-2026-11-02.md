# MarketPulse Review — Principal / Staff / Hiring Committee

**Date:** 2026-11-02
**Scope:** Repository as of commit `70b00c9` (Foundation, config, logging, ingestion, Raw contract, Bronze layer, Bronze contract, ADR-0001 through ADR-0004).
**Method:** Read every ADR, both data contracts, all source modules, the test tiers, CI, and the README/architecture docs; ran the suite; probed the Bronze layer with a three-run re-ingestion scenario rather than trusting the documentation. Empirical findings are marked as such; anything not verifiable from code or execution is tagged `[SPECULATION]`.

---

## TL;DR

This is a well-written **foundation** attached to a **thesis that has not yet been implemented**. The code quality, test discipline, and config framework are above Staff bar. But the one thing ADR-0001 says the whole platform exists to prove — point-in-time correctness via an immutable raw zone — is contradicted by the only ingestion path that exists (full-refresh overwrite), and Bronze, the layer just shipped, silently accumulates duplicate business keys across runs while carrying a `record_hash` whose stability guarantee is false under the project's own dependency range. The ratio of explanatory prose to running system (roughly 3,900 lines of docs + 1,470 lines of docstrings for ~2,600 lines of actual logic) is the biggest risk a hiring panel will see.

Verified during review:

- 392 tests pass in 5.44 s. ADR-0002 claims "167 tests, under 3 seconds"; README claims "under a second"; `architecture.md` claims "< 3 s". All three are stale.
- Three Bronze runs over an identical 2-row raw file re-ingested on two calendar days produced **4 Bronze rows for 2 business keys**. Nothing in the pipeline prevents or detects this.
- `marketpulse query --layer bronze --dataset market_prices --json` **panics** (`pyo3_runtime.PanicException: ZoneInfoNotFoundError`) on the development machine, on the exact column Bronze adds. The author knows about this failure mode — `src/marketpulse/transform/manifest.py:11-23` is a 13-line docstring working around it — and chose a workaround over the fix because an architecture test forbids the fix.
- `record_hash` uses `pl.struct(...).hash()`. Polars' own docstring: *"This implementation of `hash` does not guarantee stable results across different Polars versions."* The contract promises reproducibility "regardless of when it ran" with `polars>=1.30,<2` as the declared range.

---

## 1. Area-by-area

### 1.1 Architecture

**Strong.** The promotion-boundary framing in `architecture.md` §3 is the single best idea in the repo: identical zone names on both sides, SQL as the portable dialect, Polars expressions as the acknowledged non-portable cost. The "honest cost" paragraph about engine semantic divergence is exactly what a Staff engineer writes. `core` at the bottom of the graph with AST-enforced layering is correct and rare.

**Weak.** The architecture is written for a platform that will have FRED, streaming, Databricks, Terraform, and ML. None exist. Every `(Planned)` section, every phase-numbered `.gitignore` block (`# Terraform (Phase 5)`, `# MLflow (Phase 7)`), every stub package is architecture for a future the author has not yet earned the right to design, because the present-tense system cannot yet preserve a single revision.

**Missing.** There is no concept of a *run*. `log_context` supports `run_id`; nothing binds one. Bronze cannot say "these rows came from invocation X." Without a run identity you cannot do idempotent replay, lineage, or incident forensics, and every later layer will need it.

**Unnecessarily complex.** Four environments (`local`, `ci`, `dev`, `prod`) with cross-field invariants referencing Terraform-provisioned storage. There is no `dev` or `prod`. The invariant is correct in principle and untestable in practice.

**Simplify.** Collapse to `local` and `ci` until a third exists. Delete `streaming/`, `ml/`, `observability/`, `quality/` stubs — a docstring in an empty `__init__.py` is a roadmap bullet pretending to be code.

**Defer.** Everything below the promotion boundary diagram.

### 1.2 Repository structure

**Strong.** `src/` layout, `platform/` non-importable with a test asserting it, three test tiers with tier-purity tests, `scripts/check.py` as the Windows-honest Makefile replacement.

**Weak.** Repo root contains untracked `git message.txt`, `linkedin_post_adr0002.md`, `linkedin_post_adr0003.md`, and a 600 KB `marketpulse-platform.zip`. They are not committed, but they show the working directory is also a marketing workspace. A panel that clones and runs `git status` sees it. Move them out.

**Weak.** Git history: six commits for 11,000 lines. "Add Phase 1 platform foundation" is a 3,000+ line squash. A hiring panel reads `git log` to see *how* you work; this history shows no incremental process, no reverted idea, no fix-forward. ADR-0002's thread-count reversal — the best story in the repo — is invisible in history.

### 1.3 ADR quality

**Valuable:** ADR-0002. It has a measurement, the measurement overturned the author's prior, the mechanism is explained (morsel-driven scheduling vs. static partitioning), and the revisit thresholds are numeric. This is the one ADR to hand a junior engineer as a model.

**Valuable with reservations:** ADR-0003. The `range=max` → monthly-bars finding is real discovery work and the dual fix (default + guard) is correct engineering. It is also 200 lines for "we used the free endpoint and found a quirk."

**Challenge:** ADR-0001. It is a persuasive essay, not a decision record. The "decision" (financial domain) has no reversal condition that could realistically fire. More importantly, it commits the platform to point-in-time correctness as the load-bearing requirement — and 4 ADRs later, nothing implements it. An ADR that stakes the project on a property the code contradicts is a liability in an interview: *"Your raw layer is documented as IMMUTABLE in capitals and your ingestion overwrites it. Walk me through that."*

**Challenge hard:** ADR-0004. 345 lines. `docs/adr/README.md` says: *"Two pages of specifics beats ten pages of context. An ADR that nobody finishes reading has failed."* ADR-0004 fails its own test. Decisions 1, 2, and 6 are textbook medallion. Decision 4 (`record_hash`) is wrong as stated (unstable hash, see §1.7). Decision 5 (manifest) introduces 320 lines of code for a mechanism the ADR itself admits is a no-op in the actual workflow ("Bronze will in practice reprocess every raw file on every run"). The Alternatives section compares against Databricks and dbt conventions — good — but the alternative that mattered ("make Bronze idempotent by partition overwrite and skip the manifest entirely") is absent.

**Pattern across all four:** the voice is defensive. "Deliberate," "honest," "not a defect," "stated plainly" recur dozens of times. A panel reads that as an author pre-empting criticism rather than inviting it. ADRs should record the decision and the evidence; the reader judges whether it was honest.

### 1.4 Data contract quality

**Strong.** Both contracts have schema, nullability, business key, quality expectations, known limitations, and ownership. The Kleene-logic paragraph in `bronze_market_prices.md` is a genuinely good engineering note.

**Weak.** The contracts are not enforced by anything. `_EXPECTED_RAW_SCHEMA` is hand-duplicated in `ingestion/validation.py` and `transform/bronze.py`. The markdown table is a third copy. Three copies of a schema with no test asserting they agree is a contract in name only. A Staff move: one `pl.Schema` constant in a `contracts/` module, imported by both validators, and a test that renders the markdown table from it (or diffs against it).

**Missing.** No contract states uniqueness *across the dataset*. Bronze's "Business key" section says duplicates across runs are "prevented by the manifest." The probe demonstrated they are not. The contract makes a guarantee the code does not keep.

**Missing.** No versioning. When Bronze's schema changes — and it will, the moment a second source arrives — how do consumers know? A `contract_version` column or a `schema_version` in the dataset path is table stakes for a platform claiming to be designed "as if multiple teams will consume it."

### 1.5 Ingestion design

**Strong.** Fetch/parse separation with the parser as a pure function over a recorded fixture. Granularity guard. Retry with injectable sleep. Error taxonomy (`IngestionError` vs `DataQualityError`) that drives different runbooks. The `HTTPError.close()` ResourceWarning catch is the kind of detail that shows real debugging happened.

**Weak — and this is the central defect of the repo.** `storage.py::write_raw_bars` overwrites `data/raw/<symbol>.parquet` on every run. `architecture.md`: `raw/ Source bytes, unmodified. IMMUTABLE.` ADR-0001: *"the raw zone stops being a convention and becomes load-bearing: it is the only record of what the source actually said."* The contract's "Known limitations" acknowledges the tension and defers it. You cannot defer the thesis. Yahoo *does* restate history — adjusted closes change retroactively on every dividend and split — so the "equity bars don't have FRED's revision problem" rationalization in `market_prices.md` is factually wrong for `adj_close`, the one column the platform most needs to track.

**Missing.** `raw/` is also not raw. It is a parsed, typed, validated Polars frame. The actual source bytes (the JSON response) are discarded. If Yahoo changes a field name, you cannot re-parse history; you can only re-fetch, and Yahoo does not serve as-of history. True raw would be the JSON body, content-addressed, with the parse happening in Bronze. That is what ADR-0004's "Databricks convention" alternative was pointing at, and it was rejected for the wrong reason.

**Simplify.** Sequential fetch over 6 symbols is fine. Do not add concurrency until there are 400.

### 1.6 Raw layer implementation

Covered above. Summary: correct connector, wrong storage semantics, wrong definition of "raw." The validation module is clean; the `_check_date_range` monotonic check is a good catch for a sorted feed.

### 1.7 Bronze layer implementation

**Strong.** `transform/validation.py` is the best module in the repo. Null-safe predicates by construction, reasons as a joined string with a stated query-ergonomics tradeoff, row-conservation invariant raised as `RuntimeError` (correctly distinguished from a data error), and a test class dedicated to the invariant. This is Staff-quality code.

**Weak — defects, in order of severity:**

1. **Duplicate accumulation across runs.** Partitioning by `ingestion_date` means each day's re-ingestion of 20 years of history lands as a *new* full copy. After 250 trading days there are 250 copies of every bar. No dedup, no overwrite, no consumer-facing warning. The contract's claim that "a duplicate introduced by running Bronze over the same raw content twice is prevented by the manifest" is false whenever `ingest` runs between Bronze invocations — which is the documented workflow.

2. **Same-day re-run idempotency is accidental.** The second probe run (same `ingestion_date`, changed mtime) overwrote the prior output only because Polars named both files `00000000.parquet`. `[SPECULATION]` If a future run produces a different file count per partition, stale files survive. There is no partition delete before write, so "idempotent" here means "lucky."

3. **`record_hash` is not what the contract says it is.** Unstable across Polars versions (documented by Polars). `UInt64` has no Spark/Delta equivalent (Spark `LongType` is signed), so the column cannot be promoted as-is. And the stated consumer — Databricks `MERGE` using the hash to skip unchanged rows — requires the *platform side* to compute the same hash over the same columns, which it cannot: Spark's `hash()` is 32-bit Murmur3 and `xxhash64` is not Polars' algorithm. The hash is therefore unusable for the one purpose it was built for. The fix is cheap and promotion-aware: compute it in DuckDB SQL as `sha256(concat_ws('|', symbol, trade_date, ...))`, which ports textually to Spark SQL's `sha2(concat_ws(...), 256)`. That would actually exercise the SQL-portability thesis of ADR-0002 — something no transformation in the repo currently does.

4. **The manifest is 320 lines for a no-op.** Keyed on size/mtime; raw is overwritten every ingest; therefore it skips nothing in the real workflow. The "never read a file to decide whether to read it" argument is a false economy at 6 files × ~1 MB — hashing them costs microseconds against a multi-second HTTP fetch. Either hash content or remove the manifest and make Bronze idempotent per partition. Carrying both the mechanism and a paragraph admitting it does nothing is the worst outcome.

5. **Bronze re-checks the duplicate that cannot occur and ignores the one that does.** Raw's `_check_duplicates` already rejects whole-file duplicates, so `_duplicate_business_key` within one file is dead-by-construction (defense-in-depth is a fine argument, but say so). Cross-run duplicates — the real hazard — are unchecked.

6. **`pl.read_parquet` eager** in `_read_raw` while `transform/__init__.py` says "Transformations are Polars-first and lazy." Harmless at this scale; contradicts the stated design.

**Missing.** Price positivity (`close <= 0` passes). `adj_close > 0` where non-null. These are structural by the project's own definition.

### 1.8 Testing strategy

**Strong.** Real engines, no mocks, `tmp_path`, `filterwarnings=error`, tiering enforced by tests, pushdown asserted on the optimized plan. 392 passing tests at 5 s is excellent.

**Weak.** `tests/integration/test_cli.py` has zero coverage of the `bronze` subcommand through dispatch. The CLI handler is the one path a user actually runs.

**Weak.** No multi-run scenario test. The single most important Bronze property — what happens when it runs twice after re-ingesting — is untested, which is why the duplicate accumulation shipped. `test_a_file_processed_at_the_same_size_and_mtime_is_skipped_on_rerun` tests the manifest's happy path, not the workflow.

**Missing.** The `live` marker is declared in `pyproject.toml` and used nowhere. ADR-0003 says "the live-call contract test is separately marked." It does not exist. That is a documented test that was never written.

**Missing.** The benchmarks in ADR-0002 and `with_host_defaults` are not reproducible — no script, no fixture generator. "Reproduce with `AnalyticsConfig.with_host_defaults`'s documented query" points at a docstring containing a results table and no query. An unreproducible benchmark is a claim.

**Missing.** Property-based tests for `split()`. Hypothesis would find the price-positivity gap in seconds. The `.hypothesis/` entry is already in `.gitignore`.

### 1.9 Developer experience

**Strong.** `marketpulse doctor`, `config show --json`, `scripts/check.py`, pre-commit, Windows in CI. Quickstart works.

**Weak.** README is wrong in three places: `config/local.toml` described as git-ignored (it is the committed layer; `override.toml` is the ignored one — README lines 203 and 244); ADR table lists 2 of 4 ADRs; suite timing. The architecture tests enforce ADR *structure* but not README *truth*. The document a panel reads first is the one with the most drift.

**Weak.** `marketpulse query` against any tz-aware column panics on a stock Windows Python because `tzdata` is absent. The correct fix is `"tzdata; sys_platform == 'win32'"` in dependencies — what Polars itself recommends. `test_runtime_dependencies_stay_minimal` pins runtime deps to exactly three and would fail. This is a rule-enforced-by-test preventing a correct fix, and the response was a workaround plus a docstring telling future maintainers not to fix it either. That is the opposite of what the architecture-test philosophy is for.

### 1.10 Maintainability

36% of source lines are docstrings. Many are excellent; many are arguments. `manifest.py::manifest_path` has a 19-line docstring for a function that joins two path segments. When every function defends its existence, the reader cannot tell which decisions were hard. Reserve the long-form reasoning for the ADR and link to it.

Schema triplication (§1.4) is the concrete maintainability debt.

### 1.11 Open source readiness

LICENSE, SECURITY.md, CONTRIBUTING.md, dependabot, PR template, CI badge: all present. But the project has no `uv.lock` despite `pyproject.toml` referencing it ("exact, reproducible versions live in uv.lock"), no CHANGELOG, no release. More fundamentally: it is not yet *useful* to anyone. An outside contributor cannot run it and get an answer to a question. Open source readiness is irrelevant until there is a reason to open it.

### 1.12 Platform engineering signal

Present: config layering with fail-closed semantics, structured logging designed for a hostile host (Databricks owns the root logger), dependency minimalism with a stated reason, architecture tests. These are real platform instincts.

Absent: anything that has *run* more than once. No schedule, no second consumer, no incident, no capacity statement derived from operation, no backfill, no deprecation. Platform engineering is the discipline of keeping things running for other people. Nothing here has been kept running.

### 1.13 Staff-level engineering signal

The Staff signals that exist are all *pre-shipping* judgment: choosing not to use Spark, measuring before deciding, writing reversal conditions. The Staff signals that are missing are all *post-shipping*: reversing a decision because production disagreed, deleting something, saying no to a roadmap item, migrating a schema with consumers attached. The one post-shipping reversal (thread default) happened before any consumer existed.

---

## 2. Critical questions

**1. Where is it overengineered?**
The manifest (320 lines, no-op in practice). Four environments with Terraform-dependent invariants. Four stub packages with manifesto docstrings. `AnalyticsSession.cursor_session` and `in_current_context` — thread-safety infrastructure for a sequential CLI. ADR-0004's length. `Environment.is_ephemeral`, `extras`, `describe_layers` — config features with no caller.

**2. Where is it underengineered?**
Raw immutability (the thesis). Bronze idempotency and dedup. A run identity. Schema as a single source of truth. The `bronze` CLI path and multi-run scenario in tests. The tzdata fix. A reproducible benchmark.

**3. Which abstractions to remove today?**
`transform/manifest.py` in its entirety (replace with partition overwrite). The four stub packages. `Environment.DEV` and `Environment.PROD`. `PlatformConfig.extras`. `record_hash` as currently computed.

**4. Which abstractions are missing?**
`contracts/` holding `pl.Schema` constants. A `RunContext` (run_id, started_at) threaded through ingest and bronze and bound into `log_context`. A `write_partition(frame, layer, dataset, partition_values)` that deletes-then-writes. An `as_of(dataset, knowledge_date)` reader — which is the entire point of the project and does not exist.

**5. Which ADRs are valuable?**
0002 unreservedly. 0003's granularity finding. 0004's quarantine-vs-fail-fast reasoning and the Kleene note.

**6. Which should be challenged?**
0001 for committing to a requirement the code violates. 0004 for length, for the manifest, for the hash, and for omitting the simplest alternative.

**7. Architecture for architecture's sake?**
The phase-numbered `.gitignore`. Stub packages. `platform/README.md` describing directories that do not exist. `prod` fail-closed logic for storage provisioned by Terraform that does not exist. The `(Planned)` sections of `architecture.md` outnumber the implemented ones.

**8. Real engineering judgment?**
Rejecting `yfinance` to keep the wheel clean. The thread benchmark. The `range=max` discovery and the dual fix. Null-safe quarantine with a conservation invariant. `doctor` reading settings back from the engine because DuckDB clamps. `HTTPError.close()`. Lower-casing file names for a Windows/Linux CI matrix. These are specific, evidence-backed, and non-obvious. There are perhaps eight of them. A Staff portfolio needs them to be the norm, not the highlights.

---

## 3. Silver readiness

**Is Bronze mature enough?** No, for three reasons: (a) it accumulates duplicates with no stated semantics — is Bronze append-only history or current state? The code says "history by accident," the contract says "current state by manifest," and neither is true; (b) the hash Silver is supposed to consume is unstable; (c) Raw does not preserve revisions, so Silver cannot do point-in-time anything.

The good news: the accidental behavior is the *right* behavior. Bronze partitioned by `ingestion_date` with every vintage retained **is** the append-only vintage store ADR-0001 asks for. Make it deliberate. Then Silver's job becomes well-defined.

**Silver should own:**
- Current-state resolution: for each `(symbol, trade_date)`, the row from the latest `ingestion_date`, with a stated tie-break.
- Point-in-time reads: `as_of(knowledge_date)` returning the latest vintage ≤ that date. This is the only feature that makes the project's thesis demonstrable.
- Cross-source conforming when a second source exists (not before).
- Trading-calendar gap detection as a *flag*, not a fill.

**Silver should NOT own:**
- Returns, moving averages, volatility, any derived metric. (Gold.)
- Joins to FRED. (Nothing to join yet; and when there is, that is Gold or a feature layer.)
- Semantic quality rules. (`quality/`, when it has a reason to exist.)
- Renaming for analyst convenience.
- Any "cleaning" that drops rows silently.

**Mistakes most engineers make at Silver:**
Business logic creep (the first "just add daily returns here"). Dedup without a defined tie-break, so output is non-deterministic across engines. Destroying vintages by overwriting. Filling gaps instead of flagging them. Building SCD2 machinery before a second source needs it. Building a generic "transformation framework" instead of one table. Letting Silver read Raw directly "just this once."

**Should ADR-0005 exist first? Yes.** Title: *"Bronze as append-only vintages; Silver as resolved current state with as-of reads."* Decision questions:

1. Is Bronze append-only by `ingestion_date` vintage? (Recommend yes; make the accidental behavior the contract.)
2. Does Raw become vintaged too (`raw/_history/<symbol>/<ingestion_date>.parquet`) or is Bronze the first vintaged layer? (Recommend Raw stores the JSON body content-addressed; Bronze parses. This fixes "raw isn't raw.")
3. Silver materialization: current-state only, or a bitemporal table with `knowledge_from`/`knowledge_to`? (Recommend current-state table plus a *function* for as-of over Bronze, until query cost forces materialization — that is a measurable threshold, which fits the project's ADR style.)
4. Dedup tie-break: latest `ingestion_date`, then latest `processing_timestamp`, then fail? (Fail is correct; ties indicate a bug.)
5. Hash algorithm, if retained: SHA-256 over a canonical `concat_ws` in SQL, portable to Spark. Or drop the hash and compare columns — state which and why.
6. Write semantics: Silver full-rebuild per run (fine at 20M rows, measured) vs incremental. Pick full-rebuild with a measured threshold for switching.
7. Run identity: `run_id` column on every layer from here forward.

---

## 4. Hiring committee

**Would I move this candidate forward?** For Staff Data Engineer: **yes, to a panel, with a flagged concern.** For Staff ML Platform Engineer: **not yet** — there is no ML platform signal beyond a docstring about look-ahead bias.

**Strongest signal.** ADR-0002. The candidate measured, was wrong, said so, explained the mechanism, and encoded the corrected result in a test. That is the rarest behavior in senior engineers.

**Weakest signal.** Nothing has run twice. The candidate has shipped a platform that cannot yet answer a question or preserve a revision, and has written ~4,000 lines explaining why that is deliberate. The explanations are articulate, which makes the gap harder to see and more worrying when seen.

**Biggest risk.** Rationalization. Three times in this repo a defect became a "documented, deliberate limitation": raw overwrite, the no-op manifest, the tzdata workaround. A Staff panel will probe exactly that pattern: *"You wrote IMMUTABLE in capitals and then overwrote it. Why not fix it instead of documenting it?"* The honest answer — "I wanted to ship Bronze first" — is fine. The repo's answer — a paragraph on why equity bars don't have FRED's revision problem — is wrong (adjusted closes restate) and reads as motivated reasoning.

---

## 5. Roadmap

Current roadmap: Silver, Gold, Databricks, Streaming, Terraform, Observability, ML Platform.

**Build next:** Raw vintaging and Bronze dedup semantics (ADR-0005). Silver with `as_of`. One Gold table answering one real question. A FRED/ALFRED connector — the only source that makes revisions *real* rather than argued (FRED requires a free API key; that conflicts with "no signup"; accept it and document the 30-second setup; reproducibility is about *can* a stranger run it, not *zero* steps). A scheduled daily run in GitHub Actions that commits a run summary artifact, so the platform has an operational history.

**Delay:** Databricks until there is a transformation worth promoting *and* a reconciliation test to prove the port — already identified as the central risk; building it is the demonstration. Observability until something runs on a schedule and can be observed.

**Remove from the plan entirely for the next 6 months:** Terraform (provisions nothing anyone will look at; every hiring panel has seen a `main.tf` that was applied once). Streaming simulator (synthetic events reconciled against synthetic aggregates demonstrates a Kinesis invoice). "Phase 8: Staff-Level Engineering Patterns" — Staff patterns are not a phase; they are what the first seven phases look like when done by a Staff engineer.

**Highest portfolio value:** A clone-and-run repo where `marketpulse asof --date 2026-06-01` returns what the platform *knew* on June 1, a scheduled run has been executing for 60 days, and one incident (Yahoo will break; it always does) is written up with root cause and fix. That is a platform. It is also the only version of this project that makes ADR-0001 true.

**Least portfolio value:** Terraform modules, a Kinesis simulator, and `platform/databricks/jobs/` with a Spark job that aggregates 456 MB — which ADR-0002 correctly says demonstrates "unfamiliarity with Spark's cost model."

---

## 6. Revised 90-day plan (5–10 h/week ≈ 60–120 hours)

**Weeks 1–2 — Make the repo tell the truth (8–12 h).**
Fix README drift (config layer names, ADR table, suite timing). Add `tzdata; sys_platform == 'win32'` and amend the dependency-pinning test with a reason. Delete the four stub packages and phase-numbered gitignore blocks. Move LinkedIn drafts and zip out of the tree. Add `bronze` CLI dispatch test and a multi-run accumulation test (which will fail — leave it `xfail` with a link to ADR-0005 until week 5). Commit in small, honest commits.

**Weeks 3–4 — ADR-0005 (6–8 h).**
Write it in under 150 lines. Make the decisions listed in §3. Supersede the `record_hash` decision in ADR-0004 rather than editing it.

**Weeks 5–7 — Implement vintages (20–25 h).**
Raw stores the JSON body under `raw/yahoo_chart/<symbol>/<ingestion_date>.json` (or Parquet of raw bytes for a single format). Bronze parses from Raw, partitions by vintage, overwrites its own partition on re-run, and gets a `run_id`. Delete the manifest. Collapse the two schema constants into `contracts/`. Replace `record_hash` with SQL `sha256` or drop it. Turn the `xfail` green.

**Weeks 8–10 — Silver (20–25 h).**
`silver/market_prices` current-state via DuckDB SQL (so it ports). `as_of(knowledge_date)` as a Polars/DuckDB function with a test that proves a training set built as-of day *N* does not contain a value first known on day *N+1*. That single test is the proof of ADR-0001 and the best interview artifact in the repo.

**Weeks 11–12 — Operate it (10–15 h).**
GitHub Actions cron: daily ingest + bronze + silver on a `data` branch or as a release artifact with a JSON run summary. After two weeks there is a run history. Write the first "what broke" note when Yahoo throttles. One Gold table: adjusted-close restatement frequency per symbol — a question only a vintaged platform can answer, and a direct demonstration that "equity bars don't have the revision problem" was wrong.

**Week 13 — Stretch, only if ahead.**
FRED/ALFRED connector reusing the vintage machinery. If the abstraction fits a second source without modification, that is the first real evidence that it is an abstraction.

Total: ~65–95 hours. Nothing on this list introduces a new technology.

---

## 7. Final verdict

The code is better than the project. Module for module, this is Staff-quality Python: typed, tested, measured where it matters, with real debugging scars (the ResourceWarning, the granularity trap, the Kleene nulls). As a PR reviewer I would approve this engineer's work with minor comments.

But a platform portfolio is judged on what the platform *does*, and this one does not yet do the thing it exists to do. The thesis is point-in-time correctness; the raw layer overwrites; Bronze duplicates; the hash is unstable; the as-of query does not exist. Around that gap sit 4,000 lines of documentation, four empty packages, four environments, and a roadmap through Terraform and MLflow. The pattern a panel will name is **planning as a substitute for operating**. The ADRs are strongest exactly where they report a measurement that surprised the author, and weakest where they justify a shortcut in advance.

What would convince a Staff panel this engineer can build platforms:

1. **A running system with a history.** Sixty days of scheduled runs beats sixty pages of architecture.
2. **One reversal driven by operation, not by reading.** There is one from a benchmark. Get one from a failure.
3. **A deletion.** Remove the manifest and say why in one paragraph. Staff engineers are trusted because they take things out.
4. **Proof of the thesis.** A test that fails if a training set leaks future knowledge. Nothing else in the roadmap is worth doing before that.
5. **Fewer words.** Cut ADR-0004 by two-thirds. Move the arguing out of docstrings. Let the reader conclude "this was deliberate" instead of being told.

The engineer who wrote `validation.py` and ADR-0002 can clearly do all five. The repo should prove it before it adds another technology.
