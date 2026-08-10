# Closing the Velox SF10 performance gap (fourth increment)

**Date:** 2026-08-10
**Status:** Approved design (autonomous mode — standing user directive)
**Goal:** Reduce Velox's SF10 suite total (62.2s vs DuckDB 27.4s / DataFusion
34.5s) with profile-guided fixes, keeping 22/22 value parity everywhere.

## Principle: measure first

The three levers named in the benchmark report (session reuse, zero-copy
export, distinct-agg parallelism) are *hypotheses*, not diagnoses — and two of
them are suspect on arithmetic alone: TPC-H result sets are tiny (deep-copy of
≤28K rows cannot cost seconds) and Velox init is already process-wide. So this
increment starts with per-operator evidence and fixes what the evidence names.

## Instrumentation (first deliverable)

- `execute_substrait.cpp`: when `OFFLOAD_STATS=1`, after task completion print
  `exec::printPlanWithStats(*root, task->taskStats())` to stderr — per-operator
  wall times, rows, batches for every pipeline.
- `tpch_sweep.cpp`: honor `TPCH_PLANS_DIR` env override so SF10 plan dumps
  (generated into scratch, not committed — they embed sf10 paths) can be swept
  offline without Spark.

## Hypotheses to test (evidence-ranked candidates)

| # | Hypothesis | Prediction in stats | Candidate fix |
|---|---|---|---|
| H1 | 128MB ranged splits under-parallelize mid-size tables (customer 132MB → 2 splits, orders 646MB → 6; only lineitem gets 20) | TableScan wall time ≫ downstream; few drivers busy | split target = `min(128MB, fileSize / (2·drivers))` with a 16MB floor |
| H2 | Q21's two `count(DISTINCT)` CTE aggregations gather to one driver each | Aggregation operator dominates Q21 on a single driver | distinct-aware parallel plan: partial-distinct via hash repartition on grouping keys, or Velox's companion distinct handling |
| H3 | High-cardinality group-bys (Q13 `c_custkey`, 1.5M groups) pay double hash build in partial+final | partial agg ≈ final agg ≈ large | tune `kPartialAggregation` abandon configs via QueryConfig, or skip partial when keys ≈ rows |
| H4 | Per-request setup (QueryCtx/Task) | gap between exec sum and wall | warm reuse (only if evidence shows it) |
| H5 | Arrow export copy | copy time visible at collect | zero-copy lifetime holder (only if evidence shows it) |

## Process

1. Land instrumentation; dump SF10 plans to scratch (`DumpPlans` with
   `-Doffload.dir=../bench/data/sf10`).
2. Profile Q5/Q9/Q13/Q21 offline (`OFFLOAD_STATS=1 tpch_sweep`); attribute the
   top wall-time operators per query.
3. Apply the fix the evidence ranks first; re-run the offline query; keep or
   revert by measurement. Repeat while meaningful wins remain (systematic-
   debugging discipline: one change at a time).
4. Gate every kept change on parity: C++ suite 6/6, SF1 sweep 22/22 identical
   row counts, then live SF1 velox 22/22 `match=true`.
5. Final: fresh live SF10 velox run; update coverage.md + the published
   benchmark artifact with the new column; record before/after per query.

## Success criteria

- Hard: SF10 suite total materially below 62.2s (≥25% reduction) with 22/22
  parity at SF1 and SF10.
- Stretch: at or below DataFusion's 34.5s.
- Every kept change is justified by a named operator measurement, recorded in
  the coverage notes.

## Out of scope

- Engine-source changes to Velox itself (config/plan/server-side only).
- SF100/spill; TopN fusion unless the profile names sort+limit as a top cost.
- Changes to other engines or the harness.
