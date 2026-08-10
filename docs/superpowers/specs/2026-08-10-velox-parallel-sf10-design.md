# Velox parallel execution + SF10 benchmarks (third increment)

**Date:** 2026-08-10
**Status:** Approved design (autonomous mode — user directive 2026-08-09)
**Goal:** Make velox-server execute multi-threaded so engine timings are
core-for-core comparable, then benchmark all three engines on TPC-H SF10.

## Context

The sweep increment reached 22/22 with **serial** execution (`Task::next()`,
single driver). DuckDB/DataFusion/Spark use all cores, so timings were caveated.
SF10 data exists at `bench/data/sf10` (3.7 GB, single-file parquets per table).

## Parallel execution design

Two coordinated changes, both gated so `VELOX_MAX_DRIVERS=1` reproduces today's
serial behavior exactly:

**1. Runtime (`execute_substrait.cpp`).** When `maxDrivers > 1`
(env `VELOX_MAX_DRIVERS`, default `std::thread::hardware_concurrency()`):
- one process-wide `folly::CPUThreadPoolExecutor` drives the task
  (`QueryCtx::create(executor)`);
- `Task::create(..., ExecutionMode::kParallel, consumer)` +
  `task->start(maxDrivers)` replaces the `next()` loop;
- the `exec::Consumer` callback collects output batches: flatten → Arrow
  export → deep copy, under a mutex (the output pipeline may run multiple
  drivers); completion waits on `taskCompletionFuture()`, then task errors are
  surfaced as before. Row order is not deterministic — acceptable, the harness
  compares unordered.

**2. Plan shapes (`substrait_to_velox.cpp`).** A multi-driver pipeline computes
a `kSingle` aggregation independently per driver — wrong results. The
translator (new ctor flag `parallel`, default on) emits exchange-aware shapes:

| Node | Parallel shape |
|---|---|
| Aggregate, no distinct measures | `kPartial` agg (calls typed via `exec::resolveIntermediateType`) → `LocalPartitionNode` (`kRepartition` + `HashPartitionFunctionSpec` on the key channels; `gather` when no keys) → `kFinal` agg (args = field refs into partial output, `rawInputTypes` = original) → existing post-cast project |
| Aggregate with any distinct measure | `LocalPartitionNode::gather` → existing `kSingle` agg (correct; single-driver agg, parallel upstream) |
| Sort / Limit | `LocalPartitionNode::gather` before the node (single-driver sort/limit, parallel upstream) |
| Scan, Filter, Project | untouched — Velox parallelizes leaf pipelines over splits |
| Hash/nested-loop joins | untouched — multi-driver probe over a shared build is native Velox behavior |

Everything else (Flight protocol, translator interfaces, other engines) is
unchanged.

## SF10 benchmarks

Three detached `TpchBenchmarkIT` runs — `TPCH_DIR=../bench/data/sf10` with
`-Doffload.engines=velox|duckdb|datafusion` — each printing per-query `BENCH`
lines (spark ms, exec ms, value match). Results land in
`docs/superpowers/coverage.md` as an SF10 section: per-engine exec-time table
over the queries each engine can offload, offload counts at SF10, and any
SF10-specific failures (memory, overflow) recorded as gaps.

## Verification / success criteria

- Existing C++ suite (6 tests incl. q06 revenue, q04/q12 counts) and
  `tpch_sweep` 22/22 pass **with parallel execution as the default**.
- The four basic IT suites pass on all three engines (no regression).
- Live SF1 benchmark still 22/22 `match=true` (value parity is
  execution-mode-independent).
- SF10: benchmark tables for all three engines recorded; Velox timings now
  produced with all cores.

## Out of scope

- Distributed execution, spill-to-disk tuning, TopN fusion (sort+limit),
  async IO executors for the Hive connector.
- Re-dumping plans (SF paths come from the live benchmark's `TPCH_DIR`).
