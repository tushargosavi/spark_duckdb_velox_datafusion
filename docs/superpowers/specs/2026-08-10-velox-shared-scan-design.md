# Shared scan materialization (fifth increment)

**Date:** 2026-08-10
**Status:** Approved design (autonomous mode — standing user directive)
**Goal:** When a single plan reads the same files more than once, decode them
once: materialize the live columns and feed every consumer from memory.

## Genericity constraint (user directive, 2026-08-10)

Optimizations must be **generic**: they trigger on structural properties of
arbitrary plans, never on query identity or TPC-H-shaped patterns. This
optimization's trigger is purely structural — *the same canonical file set
appears in ≥ 2 table scans of one plan* — the classic common-subexpression /
CTE-materialization optimization found in Spark (ReuseExchange), DuckDB and
Presto (CTE materialization). TPC-H Q17 (2× lineitem), Q18 (4×), Q21 (3×) are
motivation and measurement only; a self-join or any fan-out CTE triggers it
identically.

## Evidence

Per-operator stats at SF10: q18's plan scans lineitem four times (33 splits
each), q21 three times (~4.5s decode CPU per pass), q17 twice. Repeated decode
of the same parquet bytes is the dominant remaining cost after the previous
increment's fixes.

## Mechanism (all in velox-server; no protocol or engine-source changes)

Two-pass translation inside `ExecuteSubstrait`:

1. **Detect** — translate normally (pass 1); group the plan's scans by
   canonical file-set key (sorted resolved paths). Candidates: groups of ≥ 2.
2. **Column liveness** — walk the pass-1 node tree collecting every
   `FieldAccessTypedExpr` name; a candidate's live columns = referenced names ∩
   its scan schema (union across the whole plan — a safe over-approximation;
   name collisions across tables only widen the set, never narrow it).
3. **Budget guard** — estimated materialized bytes = file bytes ×
   liveCols/totalCols × 2 (decode expansion). Share only under
   `OFFLOAD_SHARED_SCAN_BUDGET` (default 4 GB). The pass is OPT-IN via
   `OFFLOAD_SHARED_SCAN=1` (see Outcome addendum — measured, it loses here). Serial mode (`VELOX_MAX_DRIVERS=1`) skips it
   (its plans are single-driver; the win is smaller and the code path stays
   byte-identical to the pre-increment serial behavior).
4. **Materialize** — run a mini-plan (TableScanNode over the live-column row
   type, same splits) through the existing parallel Task machinery; flatten
   and hold the resulting RowVectors.
5. **Substitute (pass 2)** — retranslate with a fileset→{rowType, vectors}
   map. A mapped ReadRel becomes: vectors round-robined into N chunked
   `ValuesNode`s (N = min(chunks, drivers)) → one `LocalPartitionNode`
   (`kRepartition`, hash on column 0, N sources — parallel feed, no
   single-driver bottleneck) → a `ProjectNode` padding back to the FULL
   base schema (live columns by name; dead columns as typed null constants,
   never referenced downstream by construction of the liveness union) so
   substrait's positional field indexing is preserved. ReadRel-level
   filter/emit translation applies unchanged on top. No splits registered
   for substituted scans.
6. **Fail open** — any error in the shared-scan pre-pass logs to stderr and
   falls back to the normal single-pass translation.

## Trade-offs (why the guards exist)

Materialization defeats scan-level filter/column pushdown for the shared read
and costs memory; it wins only when the decode is repeated. Hence: trigger
needs ≥ 2 readers, the budget bounds memory, and the kill-switch preserves the
old behavior. A cost model could choose better; a byte-budget heuristic is the
generic, simple, changeable version.

## Verification

- Substitution correctness: verified on the queries that trigger it before
  the CLI teardown instability interrupts a full opt-in sweep (q02's shared
  partsupp read returns identical rows on and off); a dedicated unit test is
  deferred with the experiment.
- Parity gates: existing 6 ctests; SF1 sweep 22/22 in parallel and serial
  modes; live SF1 + SF10 `TpchBenchmarkIT` 22/22 `match=true`.
- Measurement: offline SF10 before/after for q17/q18/q21 and the suite total;
  kept only if the suite total improves.

## Out of scope

- Sharing partial subtrees (scan+filter CSE), cross-request caching, spill.
- Any change to other engines, the harness, or query text.


## Outcome (measured, 2026-08-10 — addendum)

**The optimization loses on this hardware and is disabled by default**
(`OFFLOAD_SHARED_SCAN=1` opts in; the mechanism is generic and kept for
storage where decode/IO is genuinely expensive).

Measured at SF10 (offline harness, identical rows verified):

| Query | baseline | shared (exchange feed) | shared (values feed) |
|---|---|---|---|
| q17 (2× lineitem) | 3.7s | 4.8s | 8.6s |
| q21 (3× lineitem) | 8.5s | 21.8s | 21.7s |

Why the hypothesis failed: the per-scan "repeated decode" cost (~4.8s CPU per
lineitem pass) spreads across 16 drivers AND overlaps downstream operators —
it is nowhere near 4.8s of wall time. Materialization replaces it with a
serial-ish pipeline: full decode pass, ~1GB deep copy under a single consumer
mutex, then per-consumer re-shuffles of 60M in-memory rows. Velox's parallel
columnar parquet decode of 3–4 live columns is simply the cheaper feed on
local NVMe with a warm page cache.

Stability: two crash classes were found; one fixed (consumer lambda
captured stack state by reference — a use-after-free on late driver
callbacks). The second — materialized vectors owned by the request pool but
referenced by async-closing Task plans at CLI process teardown — is
architectural; fixing it is justified only if the optimization wins somewhere.
The flag is therefore marked experimental.

Stable byproducts kept on by default:
- `hive.use-column-names=true` connector config — requested columns map to
  file columns by NAME (required for any subset scan; previously positional).
- `SubstraitToVelox::ScanLiveColumns` — backward live-column analysis over
  translated plans (reusable for future column pruning).
- The `runAndMaterialize` shared-state pattern for consumer callbacks.