# Velox Parallel Execution + SF10 Benchmarks Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Multi-threaded velox-server execution (env-gated, serial fallback) and TPC-H SF10 benchmark tables for all three engines.

**Architecture:** Per spec `docs/superpowers/specs/2026-08-10-velox-parallel-sf10-design.md`: parallel `exec::Task` + `Consumer` collection in `execute_substrait.cpp`; exchange-aware plan shapes (partial→local-exchange→final aggregation, gathers before sort/limit/distinct-agg) in `substrait_to_velox.cpp` behind a `parallel` flag. Existing tests + SF1 sweep are the parity gate before SF10 runs.

**Tech Stack:** existing velox-server build; folly CPUThreadPoolExecutor (already linked via Velox); Maven/scalatest benchmark harness.

## Global Constraints

- `VELOX_MAX_DRIVERS=1` must reproduce today's serial path byte-for-byte (same code path, not just same results).
- Default drivers = `std::thread::hardware_concurrency()` (16 on this box).
- Partial aggregation calls are typed with `exec::resolveIntermediateType(name, rawInputTypes)`; final with `exec::resolveResultType` (fallback substrait type) — the node's declared output type is derived from `Aggregate.call->type()` (verified in `PlanNode.cpp getAggregationOutputType`).
- Verified ctors: `LocalPartitionNode(id, Type, scaleWriter=false, PartitionFunctionSpecPtr, sources)`, `LocalPartitionNode::gather(id, sources)`, `exec::HashPartitionFunctionSpec(RowTypePtr, std::vector<column_index_t>)` (`velox/exec/HashPartitionFunction.h`), `exec::Consumer = fn(RowVectorPtr, bool drained, ContinueFuture*) -> BlockingReason` (`velox/exec/Driver.h:781`), `Task::start(maxDrivers)`, `Task::taskCompletionFuture()`.
- Long commands: detached `nohup … & disown` + log + Monitor (background tasks get reaped here).
- Commits end with `Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>`.

---

### Task 1: Parallel plan shapes in the translator

**Files:**
- Modify: `velox-server/src/substrait_to_velox.hpp` (ctor flag + helper)
- Modify: `velox-server/src/substrait_to_velox.cpp` (`TranslateAggregate`, kSort, kFetch)

**Interfaces:**
- Produces: `SubstraitToVelox(bool parallel = true)`; when false, output shapes are identical to the current code.

- [ ] **Step 1: Header changes**

```cpp
  explicit SubstraitToVelox(bool parallel = true) : parallel_(parallel) {}
  ...
 private:
  bool parallel_ = true;
  facebook::velox::core::PlanNodePtr Gather(
      const facebook::velox::core::PlanNodePtr& input);  // no-op when !parallel_
```

(Replace the current `SubstraitToVelox() = default;`.)

- [ ] **Step 2: `Gather` helper in the .cpp**

```cpp
#include "velox/exec/HashPartitionFunction.h"

core::PlanNodePtr SubstraitToVelox::Gather(const core::PlanNodePtr& input) {
  if (!parallel_) return input;
  return core::LocalPartitionNode::gather(
      NextPlanNodeId(), std::vector<core::PlanNodePtr>{input});
}
```

(If `gather(id, sources)`'s exact params differ, use the full ctor with
`Type::kGather`, `scaleWriter=false`, and a
`std::make_shared<core::GatherPartitionFunctionSpec>()` — check
`velox/core/PlanNode.h` around line 2650 for what `gather` passes.)

- [ ] **Step 3: Sort/Fetch gathers.** In `TranslateRel`, wrap the inputs:
kSort: `auto input = Gather(TranslateRel(s.input()));`
kFetch: `auto input = Gather(TranslateRel(f.input()));`

- [ ] **Step 4: Aggregate shapes.** In `TranslateAggregate`, after `pre` (the
pre-projection) is built: compute `bool anyDistinct` over measures. Replace the
single `AggregationNode` construction with:

```cpp
  bool anyDistinct = false;
  for (auto& m : measures) anyDistinct |= m.distinct;

  core::PlanNodePtr node;
  if (!parallel_ || anyDistinct) {
    // Single-step aggregation; gather first so one driver sees all rows.
    auto source = anyDistinct ? Gather(pre) : core::PlanNodePtr(pre);
    // keys were built against pre's output type; names are stable across the
    // gather (LocalPartition preserves the row type).
    node = std::make_shared<core::AggregationNode>(
        NextPlanNodeId(), core::AggregationNode::Step::kSingle, keys,
        std::vector<core::FieldAccessTypedExprPtr>{}, aggNames, aggs,
        /*ignoreNullKeys=*/false, /*noGroupsSpanBatches=*/false, source);
  } else {
    // Partial per driver -> local exchange on the keys -> final.
    std::vector<std::string> partialNames = aggNames;  // same fresh names
    std::vector<core::AggregationNode::Aggregate> partialAggs;
    for (auto& m : measures) {
      core::AggregationNode::Aggregate a;
      TypePtr interType;
      try {
        interType = exec::resolveIntermediateType(m.veloxName, m.rawInputTypes);
      } catch (const std::exception& e) {
        throw std::runtime_error(
            "no intermediate type for aggregate " + m.veloxName + ": " + e.what());
      }
      std::vector<core::TypedExprPtr> args;
      for (int c : m.argCols) {
        args.push_back(std::make_shared<core::FieldAccessTypedExpr>(
            preType->childAt(c), preType->nameOf(c)));
      }
      a.call = std::make_shared<core::CallTypedExpr>(
          interType, std::move(args), m.veloxName);
      a.rawInputTypes = m.rawInputTypes;
      partialAggs.push_back(std::move(a));
    }
    auto partial = std::make_shared<core::AggregationNode>(
        NextPlanNodeId(), core::AggregationNode::Step::kPartial, keys,
        std::vector<core::FieldAccessTypedExprPtr>{}, partialNames, partialAggs,
        /*ignoreNullKeys=*/false, /*noGroupsSpanBatches=*/false, pre);

    core::PlanNodePtr exchange;
    if (keys.empty()) {
      exchange = core::LocalPartitionNode::gather(
          NextPlanNodeId(), std::vector<core::PlanNodePtr>{partial});
    } else {
      std::vector<column_index_t> keyChannels;
      for (uint32_t i = 0; i < keys.size(); ++i) keyChannels.push_back(i);
      exchange = std::make_shared<core::LocalPartitionNode>(
          NextPlanNodeId(), core::LocalPartitionNode::Type::kRepartition,
          /*scaleWriter=*/false,
          std::make_shared<exec::HashPartitionFunctionSpec>(
              partial->outputType(), keyChannels),
          std::vector<core::PlanNodePtr>{partial});
    }
    auto exType = exchange->outputType();

    std::vector<core::FieldAccessTypedExprPtr> finalKeys;
    for (uint32_t i = 0; i < keys.size(); ++i) {
      finalKeys.push_back(std::make_shared<core::FieldAccessTypedExpr>(
          exType->childAt(i), exType->nameOf(i)));
    }
    std::vector<std::string> finalNames;
    std::vector<core::AggregationNode::Aggregate> finalAggs;
    for (size_t i = 0; i < measures.size(); ++i) {
      auto& m = measures[i];
      int col = static_cast<int>(keys.size() + i);
      TypePtr resultType;
      try {
        resultType = exec::resolveResultType(m.veloxName, m.rawInputTypes);
      } catch (const std::exception&) {
        resultType = m.substraitOutType;
      }
      core::AggregationNode::Aggregate a;
      a.call = std::make_shared<core::CallTypedExpr>(
          resultType,
          std::vector<core::TypedExprPtr>{
              std::make_shared<core::FieldAccessTypedExpr>(
                  exType->childAt(col), exType->nameOf(col))},
          m.veloxName);
      a.rawInputTypes = m.rawInputTypes;
      finalAggs.push_back(std::move(a));
      finalNames.push_back(FreshName());
    }
    node = std::make_shared<core::AggregationNode>(
        NextPlanNodeId(), core::AggregationNode::Step::kFinal, finalKeys,
        std::vector<core::FieldAccessTypedExprPtr>{}, finalNames, finalAggs,
        /*ignoreNullKeys=*/false, /*noGroupsSpanBatches=*/false, exchange);
  }
```

The existing post-cast project and `ApplyEmit` stay as-is (they read
`node->outputType()`).

- [ ] **Step 5: Build; run C++ suite serially-shaped first.** The tests still
use the default ctor → parallel shapes now. Run:
`cd velox-server && cmake --build build -j 12 && ctest --test-dir build --output-on-failure`
Expected: 6/6 — but note execution is still serial (`Task::next()`), and a
serial task CAN run plans containing LocalPartition/partial/final (single
driver per pipeline). This validates shape correctness before touching the
runtime.

- [ ] **Step 6: Offline sweep**

Run: `./build/tpch_sweep`
Expected: 22/22 OK with same row counts as the sweep baseline.

- [ ] **Step 7: Commit**

```bash
git add velox-server/src/substrait_to_velox.hpp velox-server/src/substrait_to_velox.cpp
git commit -m "feat(velox-server): exchange-aware parallel plan shapes (partial/final agg, gathers)"
```

---

### Task 2: Parallel Task execution

**Files:**
- Modify: `velox-server/src/execute_substrait.cpp`

**Interfaces:**
- Consumes: Task 1's shapes (translator default `parallel=true` when drivers>1, `false` when ==1).
- Produces: same `ExecuteSubstrait(std::string_view)` signature; `VELOX_MAX_DRIVERS` env control.

- [ ] **Step 1: Driver count + executor plumbing**

```cpp
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <thread>

namespace {
uint32_t maxDrivers() {
  static uint32_t n = [] {
    if (const char* e = std::getenv("VELOX_MAX_DRIVERS")) {
      int v = std::atoi(e);
      if (v >= 1) return static_cast<uint32_t>(v);
    }
    auto hw = std::thread::hardware_concurrency();
    return hw > 0 ? hw : 1;
  }();
  return n;
}

folly::CPUThreadPoolExecutor* driverExecutor() {
  static auto* e = new folly::CPUThreadPoolExecutor(
      maxDrivers(), std::make_shared<folly::NamedThreadFactory>("velox-driver"));
  return e;
}
}  // namespace
```

- [ ] **Step 2: Split `ExecuteSubstrait` into serial and parallel paths.**
Translator: `SubstraitToVelox translator(maxDrivers() > 1);`. Keep the current
serial body under `if (maxDrivers() == 1)`. Parallel body:

```cpp
    auto pool = memory::memoryManager()->addLeafPool();
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
    std::shared_ptr<arrow::Schema> schema;
    std::mutex mu;
    std::exception_ptr consumerError;

    exec::Consumer consumer = [&](RowVectorPtr data, bool /*drained*/,
                                  ContinueFuture* /*future*/) {
      if (!data) return exec::BlockingReason::kNotBlocked;
      try {
        VectorPtr flat = std::static_pointer_cast<BaseVector>(data);
        BaseVector::flattenVector(flat);
        ArrowArray arr;
        ArrowSchema sch;
        std::lock_guard<std::mutex> g(mu);
        exportToArrow(flat, arr, pool.get());
        exportToArrow(flat, sch);
        auto batch = arrow::ImportRecordBatch(&arr, &sch).ValueOrDie();
        batch = batch->CopyTo(arrow::default_cpu_memory_manager()).ValueOrDie();
        if (!schema) schema = batch->schema();
        batches.push_back(std::move(batch));
      } catch (...) {
        std::lock_guard<std::mutex> g(mu);
        if (!consumerError) consumerError = std::current_exception();
      }
      return exec::BlockingReason::kNotBlocked;
    };

    auto task = exec::Task::create(
        "offload-" + std::to_string(taskSeq++),
        core::PlanFragment{translated.root}, 0,
        core::QueryCtx::create(driverExecutor()),
        exec::Task::ExecutionMode::kParallel, consumer);
    for (auto& scan : translated.scans) {
      for (auto& split : scan.splits) {
        task->addSplit(scan.scanNodeId, exec::Split(std::move(split)));
      }
      task->noMoreSplits(scan.scanNodeId);
    }
    task->start(maxDrivers());
    task->taskCompletionFuture().wait();
    if (task->error()) {
      std::rethrow_exception(task->error());
    }
    if (consumerError) {
      std::rethrow_exception(consumerError);
    }
```

then the existing empty-schema/`FromRecordBatches` tail. (API drift candidates:
`ValueOrDie` on `ImportRecordBatch` — keep the `ARROW_ASSIGN_OR_RAISE` style
outside lambdas is awkward, `ValueOrDie` is acceptable inside since errors abort
via the catch; `Task::error()` returns `std::exception_ptr` — check `Task.h`;
`taskCompletionFuture().wait()` may need a `std::move`.)

- [ ] **Step 3: Rebuild, full C++ suite + sweep under default (parallel)**

Run: `cmake --build build -j 12 && ctest --test-dir build --output-on-failure && ./build/tpch_sweep`
Expected: 6/6; 22/22 with identical row counts, faster wall times on the big
queries (q01, q09, q21).

- [ ] **Step 4: Serial fallback check**

Run: `VELOX_MAX_DRIVERS=1 ./build/tpch_sweep`
Expected: 22/22, timings similar to the pre-change baseline.

- [ ] **Step 5: Commit**

```bash
git add velox-server/src/execute_substrait.cpp
git commit -m "feat(velox-server): parallel Task execution (VELOX_MAX_DRIVERS, default all cores)"
```

---

### Task 3: Live parity re-check at SF1

**Files:** none (verification)

- [ ] **Step 1: Four basic suites, all three engines** (detached):
`mvn test` → expect `Tests: succeeded 5, failed 0`.

- [ ] **Step 2: SF1 benchmark vs Velox** (detached):
`TPCH_DIR=../bench/data/sf1 mvn test -Doffload.engines=velox -Dsuites=offload.bench.TpchBenchmarkIT`
Expected: `succeeded 22`, all `match=true`. Record the new (parallel) exec times.

---

### Task 4: SF10 benchmarks — three engines

**Files:** none (data collection)

- [ ] **Step 1: Velox** (detached, expect the longest single run):
`TPCH_DIR=../bench/data/sf10 mvn test -Doffload.engines=velox -Dsuites=offload.bench.TpchBenchmarkIT > sf10_velox.log`

- [ ] **Step 2: DuckDB** (detached):
`TPCH_DIR=../bench/data/sf10 mvn test -Doffload.engines=duckdb -Dsuites=offload.bench.TpchBenchmarkIT > sf10_duckdb.log`

- [ ] **Step 3: DataFusion** (detached; build `datafusion-server` first if `target/release` is stale):
`TPCH_DIR=../bench/data/sf10 mvn test -Doffload.engines=datafusion -Dsuites=offload.bench.TpchBenchmarkIT > sf10_datafusion.log`

Each run: grep the `BENCH` lines. Queries that fail at SF10 but passed SF1
(memory, overflow) are recorded as SF10-specific gaps, not chased beyond one
honest look at the error.

---

### Task 5: Results doc + wrap-up

**Files:**
- Modify: `docs/superpowers/coverage.md` (SF10 section + updated Velox timing note)
- Modify: `README.md` (mention SF10 results pointer)

- [ ] **Step 1: Write the SF10 section**: offload counts per engine at SF10, a
side-by-side exec-time table (query × engine, `—` where not offloaded), spark
native times for reference, and the note that Velox now runs `VELOX_MAX_DRIVERS`
(default all cores) so timings are core-for-core comparable.

- [ ] **Step 2: Update the old serial-timing caveat** in the Velox 22/22
section to say execution is now parallel by default (serial via
`VELOX_MAX_DRIVERS=1`), with SF1 parallel numbers.

- [ ] **Step 3: Commit, merge to master**

```bash
git add docs/superpowers/coverage.md README.md
git commit -m "docs: SF10 benchmarks across three engines; velox parallel timings"
git checkout master && git merge --no-ff velox-backend -m "Merge velox-backend: parallel velox execution + SF10 benchmarks"
```

## Deferred

- Spill configuration for larger-than-memory SF factors; TopN (sort+limit) fusion; async Hive IO executor; distributed execution.
