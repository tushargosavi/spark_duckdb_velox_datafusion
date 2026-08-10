# Velox TPC-H sweep (second increment)

**Date:** 2026-08-10
**Status:** Approved design (autonomous mode — user directive 2026-08-09: no
approval gates, simple evolvable choices, decisions documented for later review)
**Goal:** Extend the Substrait→Velox translator until as many of the 22 TPC-H
queries as feasible offload with value parity vs Spark; record per-query
coverage and benchmark timings alongside DuckDB (17/22) and DataFusion (19/22).

## Context

The first increment (spec `2026-08-09-velox-substrait-executor-design.md`,
merged `ecf3679`) passes the four basic IT suites plus real q06. A static
inventory of all 22 dumped plans (`bench/tpch/plans/*.substrait.json`) against
the translator's current support shows a tractable gap list:

| Gap | Queries | Mapping |
|---|---|---|
| `like` | Q13, Q16 | Velox `like` (callable special form) |
| `starts_with` | Q14, Q16, Q20 | Velox `starts_with` |
| `ends_with` | Q2 | Velox `ends_with` |
| `contains` | Q9 | lower to `strpos(x, s) > 0` |
| `substring` | Q22 | Velox `substr` (both 1-based) |
| `extract` + enum `YEAR` | Q7, Q8, Q9 | Velox `year(date)` — the construct that blocks DataFusion on these three |
| `singularOrList` (IN-list) | Q12, Q16, Q19, Q22 | lower to OR-chain of `eq` |
| `JOIN_TYPE_LEFT_SEMI` | 7 sites (Q4, Q18, Q20, Q21…) | `kLeftSemiFilter`, output = left columns only |
| `JOIN_TYPE_LEFT_ANTI` | 3 sites (Q16, Q21, Q22…) | `kAnti` (nullAware=false; producer emits NOT-EXISTS shapes) |
| `AGGREGATION_INVOCATION_DISTINCT` | Q16 `count(distinct)` | `AggregationNode::Aggregate::distinct = true` |
| Subquery expressions | Q11, Q15, Q22 *in the stale dumps only* | none needed — the SQL was rewritten (commit `aeda64f`) to avoid Subquery expressions; re-dump the plans |

Everything else the 22 plans use (rel kinds, literal kinds, CASE/ifThen, casts,
left outer join, sort, fetch) is already supported.

## Approach (chosen from three)

**Static-first with an offline harness** — chosen over (b) a live
Spark-per-iteration loop (minutes per cycle vs seconds) and (c) implementing
blind with a single final sweep (no intermediate verification):

1. **Re-dump the 22 plans** with `DumpPlans` from the current `bench/tpch/*.sql`
   (fixes the stale q11/q15/q22 dumps that still contain Subquery expressions).
2. **Offline C++ sweep harness** — a small driver (`tpch_sweep`) that feeds
   every dumped plan through `ExecuteSubstrait` and prints per-query
   OK/rows/time or the first error line. Iterate translator fixes against it;
   dumped plans double as regression fixtures.
3. **Close the gaps** in the table above, in dependency order (scalar functions
   → IN-lists → semi/anti joins → distinct aggregates).
4. **Final live sweep** — `TpchBenchmarkIT` with `TPCH_DIR=../bench/data/sf1`
   and `-Doffload.engines=velox`: asserts value parity vs Spark per query and
   prints `BENCH` timing lines; queries that fail are recorded as gaps
   (the suite cancels rather than fails, by design).
5. **Coverage doc** — add a "Velox — N of 22" section to
   `docs/superpowers/coverage.md` in the same format as DuckDB/DataFusion, with
   a gaps table naming the blocking construct per failed query.

## Design decisions

- **Scalar additions live in the existing translator maps** — new entries in
  `kMap` where a 1:1 Velox name exists (`like`, `starts_with`, `ends_with`);
  small lowering branches in `TranslateExpr` where not (`contains` →
  `gt(strpos(x,s), 0)`; `substring` → `substr`; `extract` reads its enum
  argument, supports `YEAR` → `year`, errors on other components).
- **`singularOrList`** lowers to `or(eq(v, o1), eq(v, o2), …)` built as a
  left-fold of binary `or`s — smallest correct form; Velox flattens AND/OR
  internally.
- **Semi/anti joins**: condition still translates against the combined
  left++right row type (substrait indices span both sides), but the
  `HashJoinNode` output type is **left columns only**, matching both the
  substrait spec's emit semantics for semi/anti and Velox's requirement.
  Anti = `kAnti` with `nullAware=false` (Spark emits LEFT_ANTI for the
  NOT-EXISTS rewrites in TPC-H; null-aware NOT-IN shapes are out of scope and
  fail loudly).
- **Distinct aggregates**: map `AGGREGATION_INVOCATION_DISTINCT` to
  `Aggregate.distinct = true`; any other non-ALL invocation errors.
- **Execution stays serial** (single-threaded `Task::next()`): benchmark
  timings for Velox are therefore **not core-for-core comparable** with DuckDB/
  DataFusion (which use all cores) — recorded as a caveat in coverage.md.
  Parallel drivers are a future increment; the wire contract doesn't change.
- **Stale dumps are regenerated, not patched** — `DumpPlans` re-runs against
  current SQL; the refreshed JSONs are committed so the offline harness and
  unit fixtures reflect what Spark actually emits today.

## Success criteria

- Offline: `tpch_sweep` executes ≥ 19 of 22 dumped plans without error
  (target: beat or match DataFusion; Q7–Q9 win via `year()`).
- Live: the same queries pass `TpchBenchmarkIT` value parity vs Spark on
  `:33335`; failures are named per-construct in coverage.md.
- No regression: existing C++ suite (6 tests) and the four IT suites stay green
  on all three engines.

## Out of scope

- Null-aware anti joins (NOT IN with nullable columns), GROUPING SETS, measure
  filters, window functions, set operations — none appear in the current plans.
- Parallel Velox execution / timing optimization.
- Any change to the Spark translator, Flight client, or other engines.
