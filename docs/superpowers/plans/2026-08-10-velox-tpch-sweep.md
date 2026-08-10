# Velox TPC-H Sweep Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Extend the Substrait→Velox translator until as many of the 22 TPC-H queries as feasible offload with value parity vs Spark; record coverage and timings.

**Architecture:** Static-first per the spec (`docs/superpowers/specs/2026-08-10-velox-tpch-sweep-design.md`): refresh the dumped plans, iterate translator fixes against an offline C++ sweep harness (seconds per cycle), then one live `TpchBenchmarkIT` run for value parity. All translator changes live in `velox-server/src/substrait_to_velox.cpp`.

**Tech Stack:** existing velox-server build (`velox-server/build`, configure flags in `bin/velox-server.sh`), Maven/scalatest for the live sweep.

## Global Constraints

- Fail loudly on unsupported constructs, naming the construct (project convention).
- Scalar call output types resolve via `resolveFunctionOrCallableSpecialForm`; substrait-declared type is only a fallback (established in increment 1).
- Anti join = `kAnti` with `nullAware=false`; `extract` supports `YEAR` only; other components error.
- Serial execution stays; Velox timings are caveated, not "fixed".
- Long-running commands (Spark/maven) run detached (`nohup … & disown` + log + Monitor) — plain background tasks get reaped on this machine.
- Build command: `cd velox-server && cmake --build build -j 12` (already configured; PATH needs `$HOME/.local/bin`).
- Commits end with `Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>`.

---

### Task 1: Refresh the dumped plans

**Files:**
- Modify: `bench/tpch/plans/q*.substrait.json` (regenerated output)

**Interfaces:**
- Produces: 22 fresh dumps matching current `bench/tpch/*.sql`; q11/q15/q22 no longer contain `subquery` expressions.

- [ ] **Step 1: Run DumpPlans** (Spark, ~1–2 min; detached)

```bash
cd spark-translator
nohup bash -c 'mvn -q compile exec:java -Dexec.mainClass=offload.DumpPlans \
  -Doffload.dir=../bench/data/sf1 -Doffload.queries=../bench/tpch \
  -Doffload.out=../bench/tpch/plans > /tmp/dumpplans.log 2>&1; echo EXIT=$? >> /tmp/dumpplans.log' &
```

Wait for `EXIT=` in the log. Expected: 22 lines `qNN OK … bytes`.

- [ ] **Step 2: Verify subquery removal**

Run: `grep -l '"subquery"' bench/tpch/plans/*.substrait.json || echo "no subquery"`
Expected: `no subquery`. (If any remain, the SQL rewrite doesn't cover them — record those queries as out-of-scope gaps and continue.)

- [ ] **Step 3: Regression-check the existing C++ suite against fresh dumps**

Run: `ctest --test-dir velox-server/build --output-on-failure`
Expected: 6/6 pass (test_decode asserts q06 extension counts — if the fresh q06 dump changed those counts, update the two asserts in `velox-server/test/test_decode.cpp` to the new values and note it in the commit).

- [ ] **Step 4: Commit**

```bash
git add bench/tpch/plans/ velox-server/test/test_decode.cpp
git commit -m "bench: refresh dumped substrait plans from current TPC-H SQL"
```

---

### Task 2: Offline sweep harness `tpch_sweep`

**Files:**
- Create: `velox-server/test/tpch_sweep.cpp`
- Modify: `velox-server/CMakeLists.txt`

**Interfaces:**
- Consumes: `offload::ExecuteSubstrait(std::string_view)`, `offload::InitVelox()`.
- Produces: binary `velox-server/build/tpch_sweep` printing one line per query: `SWEEP qNN OK    rows=R  ms=T` or `SWEEP qNN FAIL  <first error line>`; exit code = number of failures (context, not a ctest).

- [ ] **Step 1: Write `test/tpch_sweep.cpp`**

```cpp
// Offline TPC-H sweep: run every dumped plan through ExecuteSubstrait.
// Reporting tool, not a ctest — exit code is the failure count.
#include <google/protobuf/util/json_util.h>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <sstream>
#include <string>

#include "execute_substrait.hpp"
#include "substrait/plan.pb.h"
#include "velox_init.hpp"

int main() {
  offload::InitVelox();
  int failures = 0;
  for (int i = 1; i <= 22; ++i) {
    char name[8];
    std::snprintf(name, sizeof(name), "q%02d", i);
    std::string path = std::string(REPO_ROOT) + "/bench/tpch/plans/" + name +
        ".substrait.json";
    std::ifstream in(path);
    if (!in.good()) {
      std::printf("SWEEP %s SKIP  no dump at %s\n", name, path.c_str());
      continue;
    }
    std::stringstream ss;
    ss << in.rdbuf();
    substrait::Plan plan;
    auto st = google::protobuf::util::JsonStringToMessage(ss.str(), &plan);
    if (!st.ok()) {
      std::printf("SWEEP %s FAIL  json: %s\n", name, st.ToString().c_str());
      ++failures;
      continue;
    }
    std::string bytes;
    if (!plan.SerializeToString(&bytes)) {
      std::printf("SWEEP %s FAIL  serialize\n", name);
      ++failures;
      continue;
    }
    auto t0 = std::chrono::steady_clock::now();
    auto result = offload::ExecuteSubstrait(bytes);
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - t0).count();
    if (result.ok()) {
      std::printf("SWEEP %s OK    rows=%lld  ms=%lld\n", name,
                  (long long)(*result)->num_rows(), (long long)ms);
    } else {
      std::string msg = result.status().message();
      auto nl = msg.find('\n');
      if (nl != std::string::npos) msg = msg.substr(0, nl);
      std::printf("SWEEP %s FAIL  %s\n", name, msg.c_str());
      ++failures;
    }
  }
  return failures;
}
```

- [ ] **Step 2: CMake target** (after the test targets; not a ctest)

```cmake
add_executable(tpch_sweep test/tpch_sweep.cpp)
target_compile_definitions(tpch_sweep PRIVATE REPO_ROOT="${CMAKE_SOURCE_DIR}/..")
target_link_libraries(tpch_sweep PRIVATE execute_substrait)
```

- [ ] **Step 3: Build and run the baseline sweep**

Run: `cd velox-server && cmake --build build -j 12 --target tpch_sweep && ./build/tpch_sweep`
Expected: q01, q03, q05, q06, q10, q17, q18 OK-ish; failures naming `like`/`starts_with`/`extract`/`singularOrList`/`join type` etc. Record the baseline lines — they seed the coverage table.

- [ ] **Step 4: Commit**

```bash
git add velox-server/test/tpch_sweep.cpp velox-server/CMakeLists.txt
git commit -m "test(velox-server): offline TPC-H sweep harness over dumped plans"
```

---

### Task 3: Scalar functions — like/starts_with/ends_with, contains, substring, extract(YEAR)

**Files:**
- Modify: `velox-server/src/substrait_to_velox.cpp` (`LoadFunctions` kMap; `TranslateExpr` kScalarFunction case)

**Interfaces:**
- Consumes: existing `kMap` / `VeloxFunctionName` / sentinel pattern (`__is_not_null`).
- Produces: substrait `like`, `starts_with`, `ends_with`, `substring`, `contains`, `extract` translate; sentinels `__contains`, `__extract` handled before generic call building.

- [ ] **Step 1: Extend kMap**

```cpp
      {"sum", "sum"},        {"count", "count"},    {"avg", "avg"},
      {"min", "min"},        {"max", "max"},
      {"like", "like"},      {"starts_with", "starts_with"},
      {"ends_with", "ends_with"},
      {"substring", "substr"},
      {"contains", "__contains"},   // lowered to gt(strpos(x, s), 0)
      {"extract", "__extract"},     // enum component; YEAR -> year(x)
```

- [ ] **Step 2: Handle the sentinels in `TranslateExpr` kScalarFunction**, after the `__is_not_null` block. The `extract` call's first argument is an enum, so hoist argument translation: replace the existing args loop with one that records enum arguments instead of throwing:

```cpp
      std::vector<core::TypedExprPtr> args;
      std::vector<std::string> enumArgs;
      for (const auto& a : sf.arguments()) {
        if (a.has_enum_()) {
          enumArgs.push_back(a.enum_());
          continue;
        }
        if (!a.has_value()) {
          throw std::runtime_error("non-value function argument unsupported");
        }
        args.push_back(TranslateExpr(a.value(), input));
      }
```

(The proto field `enum` generates accessors `has_enum_()` / `enum_()`; verify in the generated `algebra.pb.h` — some protoc versions emit `enum_case` variants.)

Then after the `__is_not_null` block:

```cpp
      if (name == "__contains") {
        auto strpos = std::make_shared<core::CallTypedExpr>(
            BIGINT(), std::vector<core::TypedExprPtr>{args.at(0), args.at(1)},
            "strpos");
        return std::make_shared<core::CallTypedExpr>(
            BOOLEAN(),
            std::vector<core::TypedExprPtr>{
                strpos,
                std::make_shared<core::ConstantTypedExpr>(
                    BIGINT(), variant(static_cast<int64_t>(0)))},
            "gt");
      }
      if (name == "__extract") {
        if (enumArgs.size() != 1 || args.size() != 1) {
          throw std::runtime_error("extract: expected one enum + one value arg");
        }
        if (enumArgs[0] != "YEAR") {
          throw std::runtime_error(
              "extract component not supported: " + enumArgs[0]);
        }
        auto yearType =
            resolveFunctionOrCallableSpecialForm("year", {args.at(0)->type()});
        if (!yearType) {
          throw std::runtime_error("velox has no year() for this input type");
        }
        return std::make_shared<core::CallTypedExpr>(
            yearType, std::vector<core::TypedExprPtr>{args.at(0)}, "year");
      }
```

- [ ] **Step 3: Rebuild + sweep**

Run: `cmake --build build -j 12 --target tpch_sweep && ./build/tpch_sweep`
Expected: q02, q07, q08, q09, q13, q14, q20 flip to OK (or fail on their *next* missing construct — that's Task 4/5 territory).

- [ ] **Step 4: Commit**

```bash
git add velox-server/src/substrait_to_velox.cpp
git commit -m "feat(velox-server): like/starts_with/ends_with/substr, contains and extract(YEAR) lowering"
```

---

### Task 4: `singularOrList` (IN-list) lowering

**Files:**
- Modify: `velox-server/src/substrait_to_velox.cpp` (`TranslateExpr` switch)

**Interfaces:**
- Produces: `Expression::kSingularOrList` translates to a left-fold of `or(eq(v, opt), …)`.

- [ ] **Step 1: Add the case** (next to kIfThen):

```cpp
    case substrait::Expression::kSingularOrList: {
      const auto& sol = e.singular_or_list();
      auto value = TranslateExpr(sol.value(), input);
      if (sol.options_size() == 0) {
        throw std::runtime_error("IN-list with no options");
      }
      core::TypedExprPtr result = nullptr;
      for (const auto& opt : sol.options()) {
        auto eq = std::make_shared<core::CallTypedExpr>(
            BOOLEAN(),
            std::vector<core::TypedExprPtr>{value, TranslateExpr(opt, input)},
            "eq");
        result = result ? std::make_shared<core::CallTypedExpr>(
                              BOOLEAN(),
                              std::vector<core::TypedExprPtr>{result, eq}, "or")
                        : core::TypedExprPtr(eq);
      }
      return result;
    }
```

- [ ] **Step 2: Rebuild + sweep**

Run: `cmake --build build -j 12 --target tpch_sweep && ./build/tpch_sweep`
Expected: q12, q19 flip (q16, q22 still blocked on anti join / distinct).

- [ ] **Step 3: Commit**

```bash
git add velox-server/src/substrait_to_velox.cpp
git commit -m "feat(velox-server): IN-list (singularOrList) lowers to or-of-eq chain"
```

---

### Task 5: Semi and anti joins

**Files:**
- Modify: `velox-server/src/substrait_to_velox.cpp` (`TranslateJoin`)

**Interfaces:**
- Produces: `JOIN_TYPE_LEFT_SEMI` → `kLeftSemiFilter`, `JOIN_TYPE_LEFT_ANTI` → `kAnti` (nullAware=false); for both, node output = left columns only while the condition still translates against left++right.

- [ ] **Step 1: Extend the join-type switch and output type.** In `TranslateJoin`, replace the `joinType` switch and the `HashJoinNode` construction with:

```cpp
  core::JoinType joinType;
  bool leftOnlyOutput = false;
  switch (j.type()) {
    case substrait::JoinRel::JOIN_TYPE_INNER:
      joinType = core::JoinType::kInner;
      break;
    case substrait::JoinRel::JOIN_TYPE_LEFT:
      joinType = core::JoinType::kLeft;
      break;
    case substrait::JoinRel::JOIN_TYPE_RIGHT:
      joinType = core::JoinType::kRight;
      break;
    case substrait::JoinRel::JOIN_TYPE_OUTER:
      joinType = core::JoinType::kFull;
      break;
    case substrait::JoinRel::JOIN_TYPE_LEFT_SEMI:
      joinType = core::JoinType::kLeftSemiFilter;
      leftOnlyOutput = true;
      break;
    case substrait::JoinRel::JOIN_TYPE_LEFT_ANTI:
      joinType = core::JoinType::kAnti;  // nullAware=false: NOT-EXISTS shape
      leftOnlyOutput = true;
      break;
    default:
      throw std::runtime_error(
          "unsupported join type: " + std::to_string(j.type()));
  }
  auto outputType = leftOnlyOutput ? lType : combined;
  auto node = std::make_shared<core::HashJoinNode>(
      NextPlanNodeId(), joinType, /*nullAware=*/false, leftKeys, rightKeys,
      filter, left, right, outputType);
  return ApplyEmit(j.common(), node);
```

(Check the exact enum spellings in the generated `algebra.pb.h`: the proto names are `JOIN_TYPE_LEFT_SEMI` / `JOIN_TYPE_LEFT_ANTI` in substrait v0.87. If Velox's `kAnti` was renamed — some versions use `kNullAwareAnti`/`kAnti` split — check `velox/core/PlanNode.h` `enum class JoinType`.)

- [ ] **Step 2: Rebuild + sweep**

Run: `cmake --build build -j 12 --target tpch_sweep && ./build/tpch_sweep`
Expected: q04, q18, q20, q21, q22 flip (q16 still needs distinct).

- [ ] **Step 3: Commit**

```bash
git add velox-server/src/substrait_to_velox.cpp
git commit -m "feat(velox-server): left-semi and left-anti joins (left-only output)"
```

---

### Task 6: Distinct aggregate invocation

**Files:**
- Modify: `velox-server/src/substrait_to_velox.cpp` (`TranslateAggregate` measures loop)

**Interfaces:**
- Produces: `AGGREGATION_INVOCATION_DISTINCT` sets `Aggregate.distinct = true`; other non-ALL invocations error.

- [ ] **Step 1: Record the invocation.** In the `MeasureInfo` struct add `bool distinct = false;`, and in the measures loop after `info.substraitOutType = ...`:

```cpp
    switch (fn.invocation()) {
      case substrait::AggregateFunction::AGGREGATION_INVOCATION_DISTINCT:
        info.distinct = true;
        break;
      case substrait::AggregateFunction::AGGREGATION_INVOCATION_ALL:
      case substrait::AggregateFunction::AGGREGATION_INVOCATION_UNSPECIFIED:
        break;
      default:
        throw std::runtime_error(
            "unsupported aggregate invocation: " +
            std::to_string(fn.invocation()));
    }
```

and where the `core::AggregationNode::Aggregate a;` is built:

```cpp
    a.distinct = m.distinct;
```

- [ ] **Step 2: Rebuild + sweep**

Run: `cmake --build build -j 12 --target tpch_sweep && ./build/tpch_sweep`
Expected: q16 flips.

- [ ] **Step 3: Commit**

```bash
git add velox-server/src/substrait_to_velox.cpp
git commit -m "feat(velox-server): distinct aggregate invocation"
```

---

### Task 7: Empirical residue — iterate the sweep to its fixed point

**Files:**
- Modify: `velox-server/src/substrait_to_velox.cpp` (as failures dictate)

**Interfaces:**
- Consumes: `./build/tpch_sweep` output.
- Produces: the final OK/FAIL line set; every remaining FAIL names an out-of-scope construct (per spec: null-aware anti, GROUPING SETS, measure filters, window, set ops) or a documented engine limitation.

- [ ] **Step 1: Loop until fixed point.** For each remaining `SWEEP qNN FAIL <error>`: read the error; if it names a construct within the spec's decision framework (a missing 1:1 function name, a type-resolution mismatch, an emit/arity issue), fix it in the translator following the established patterns (kMap entry, sentinel lowering, registry resolution) and re-run `cmake --build build -j 12 --target tpch_sweep && ./build/tpch_sweep`. If it names an out-of-scope construct, record the query + construct for the coverage table and move on. Do not chase Velox-internal errors beyond one honest attempt each — record instead.

- [ ] **Step 2: Add stable regression assertions.** Append to `velox-server/test/test_agg_join.cpp` `main()` (before the final print), guarded on file existence, two stable row-count checks from the sweep's OK set (SF1 answer sizes that are invariant): q04 → 5 rows, q12 → 2 rows:

```cpp
  // TPC-H construct regressions (semi join; IN-list) — stable SF1 row counts.
  auto q04 = run(std::string(REPO_ROOT) + "/bench/tpch/plans/q04.substrait.json");
  assert(q04->num_rows() == 5);
  auto q12 = run(std::string(REPO_ROOT) + "/bench/tpch/plans/q12.substrait.json");
  assert(q12->num_rows() == 2);
```

- [ ] **Step 3: Full C++ suite**

Run: `ctest --test-dir build --output-on-failure`
Expected: 6/6 pass.

- [ ] **Step 4: Commit**

```bash
git add velox-server/src/substrait_to_velox.cpp velox-server/test/test_agg_join.cpp
git commit -m "feat(velox-server): TPC-H sweep fixed point + q04/q12 regressions"
```

---

### Task 8: Live sweep — value parity + timings via TpchBenchmarkIT

**Files:**
- none (verification)

**Interfaces:**
- Consumes: `velox-server/build/velox_server`, `TpchBenchmarkIT` (`TPCH_DIR` env, `-Dsuites`), fresh translator.
- Produces: per-query `BENCH` lines for the coverage doc.

- [ ] **Step 1: Run the benchmark suite against Velox** (detached; Spark + 22 queries ≈ 10–25 min):

```bash
cd spark-translator
nohup bash -c 'TPCH_DIR=../bench/data/sf1 mvn test -Doffload.engines=velox \
  -Dsuites=offload.bench.TpchBenchmarkIT > /tmp/velox_bench.log 2>&1; \
  echo EXIT=$? >> /tmp/velox_bench.log' &
```

Monitor for `EXIT=`; then `grep BENCH /tmp/velox_bench.log`.
Expected: `offloaded=yes … match=true` for every query the offline sweep passed; `offloaded=NO reason=…` or `match=false` elsewhere. **A query that executes offline but mismatches values live is a correctness bug — fix it (Task 7 rules) before writing coverage.**

- [ ] **Step 2: No-regression run** (the four basic suites, all three engines, detached):

```bash
nohup bash -c 'mvn test > /tmp/it_all2.log 2>&1; echo EXIT=$? >> /tmp/it_all2.log' &
```

Expected: `Tests: succeeded 5, failed 0` (TpchBenchmarkIT aborts without TPCH_DIR — pre-existing).

- [ ] **Step 3: No commit** (verification only; results feed Task 9).

---

### Task 9: Coverage doc + wrap-up

**Files:**
- Modify: `docs/superpowers/coverage.md`
- Modify: `README.md` (one line: TPC-H count in the engines table area)

**Interfaces:**
- Consumes: Task 8's BENCH lines.

- [ ] **Step 1: Write the "### Velox — N of 22" section** in coverage.md, same format as DuckDB/DataFusion: offloaded list, gaps table (`Query | error | construct`), plus the serial-execution timing caveat from the spec and a BENCH timing table (spark ms vs velox exec ms per query).

- [ ] **Step 2: Update the Velox first-increment paragraph** ("TPC-H sweep: not yet attempted" → the result), and README's coverage mention.

- [ ] **Step 3: Commit, merge to master**

```bash
git add docs/superpowers/coverage.md README.md
git commit -m "docs: Velox TPC-H coverage — N of 22 offloaded"
git checkout master && git merge --no-ff velox-backend -m "Merge velox-backend: TPC-H sweep for Velox (N of 22)"
```

---

## Deferred (out of scope, per spec)

- Null-aware anti joins, GROUPING SETS, measure filters, windows, set ops.
- Parallel Velox execution; benchmark-timing optimization.
- Any change to `SubstraitTranslator`, `FlightSender`, duckdb-server, datafusion-server.
