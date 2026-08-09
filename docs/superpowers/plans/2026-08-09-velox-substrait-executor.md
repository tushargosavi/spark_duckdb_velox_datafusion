# Velox Substrait Executor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A C++ `velox-server` on Flight port 33335 that executes Spark-produced Substrait plans with Velox, passing the four basic IT suites alongside the DuckDB and DataFusion backends.

**Architecture:** Arrow Flight `DoGet` receives Substrait `Plan` protobuf bytes; a custom scoped translator maps the plan to a Velox `core::PlanNode` tree (typed expressions, Hive-connector parquet splits); `exec::Task` serial mode executes it; results export over Velox's Arrow C-ABI bridge into the same `OwningReader`/`RecordBatchStream` pattern duckdb-server uses. Spec: `docs/superpowers/specs/2026-08-09-velox-substrait-executor-design.md`.

**Tech Stack:** C++20, CMake ≥3.28, Velox (pinned checkout, `VELOX_MONO_LIBRARY=ON`, built via `add_subdirectory`), system Arrow 25 + ArrowFlight, system protobuf 3.21 (`/usr/bin/protoc`), vendored Substrait protos (spec v0.87).

## Global Constraints

- Port **33335**; env override `VELOX_FLIGHT_PORT`. Never change duckdb-server (:33333) or datafusion-server (:33334).
- Substrait producer is io.substrait `spark35` v0.93 emitting **spec 0.87** with **URN-based extensions** (`extensionUrns` + `extensionFunction{functionAnchor,name,extensionUrnReference}`). Function names look like `gte:date_date` — strip everything from the first `:`.
- One protobuf everywhere: system libprotobuf 3.21 (what `libarrow_flight.so` already links). Velox must build with system protobuf, not a bundled one.
- Fail loudly: unknown function / unsupported rel → error naming the construct; it becomes a Flight error to the client.
- Tests are plain C++ executables with `assert`-style checks registered via `add_test` (repo pattern from `duckdb-server/test/test_execute_substrait.cpp`). No gtest.
- Commit after every green step. Commit messages end with `Co-Authored-By: Claude Fable 5 <noreply@anthropic.com>`.
- **Velox API drift note:** Velox HEAD moves; the code below targets 2026-era Velox. If a signature differs (e.g. `MemoryManager::Options` vs `MemoryManagerOptions`, `QueryCtx::create()` args, `exec::resolveAggregateFunction` name), open the header under `third_party/velox/velox/...`, adapt the call mechanically, and keep the design unchanged. Do NOT downgrade to test-utils APIs (`PlanBuilder`, `AssertQueryBuilder`).
- Machine facts: Ubuntu 24.04, gcc 13.3, cmake 4.3.1 (pass `-DCMAKE_POLICY_VERSION_MINIMUM=3.5` to tolerate old subproject policy floors), ninja available, 16 cores / 30 GB RAM (use `-j12` to stay within memory), system protoc 3.21.12, Arrow dev headers 25.0.0.

---

### Task 1: Pin Velox and preflight dependencies

**Files:**
- Create: `bin/build-velox.sh`
- Create: `third_party/velox.commit`
- Modify: `.gitignore` (add `third_party/velox/`)

**Interfaces:**
- Produces: `third_party/velox/` — a Velox checkout at the commit recorded in `third_party/velox.commit`. Later tasks `add_subdirectory` it.

- [ ] **Step 1: Record the pin and gitignore**

Fetch the current main commit and write the pin file:

```bash
cd /home/tushar/devel/spark_duckdb
COMMIT=$(git ls-remote https://github.com/facebookincubator/velox.git refs/heads/main | cut -f1)
echo "$COMMIT" > third_party/velox.commit
grep -qx 'third_party/velox/' .gitignore || echo 'third_party/velox/' >> .gitignore
```

- [ ] **Step 2: Write `bin/build-velox.sh`**

```bash
#!/usr/bin/env bash
# Clone Velox at the commit pinned in third_party/velox.commit (idempotent).
# The actual compile happens inside velox-server's CMake via add_subdirectory.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PIN="$(cat "$ROOT/third_party/velox.commit")"
DEST="$ROOT/third_party/velox"

if [ ! -d "$DEST/.git" ]; then
  git clone https://github.com/facebookincubator/velox.git "$DEST"
fi
cd "$DEST"
git fetch origin "$PIN" 2>/dev/null || git fetch origin
git checkout --detach "$PIN"
git submodule update --init --recursive
echo "velox pinned at $(git rev-parse HEAD)"
```

`chmod +x bin/build-velox.sh`

- [ ] **Step 3: Preflight system dependencies**

Velox needs (Ubuntu 24.04): `libboost-all-dev libdouble-conversion-dev libgoogle-glog-dev libgflags-dev libevent-dev libre2-dev libsodium-dev libsnappy-dev liblz4-dev libzstd-dev libssl-dev bison flex libfmt-dev libicu-dev`. Check what's missing:

```bash
for p in libboost-all-dev libdouble-conversion-dev libgoogle-glog-dev libgflags-dev libevent-dev libre2-dev libsodium-dev libsnappy-dev liblz4-dev libzstd-dev libssl-dev bison flex libfmt-dev libicu-dev; do
  dpkg -s "$p" >/dev/null 2>&1 || echo "MISSING: $p"
done
```

Install missing ones with `sudo -n apt-get install -y <missing...>`. If `sudo -n` fails (password required), DO NOT block: missing C++ libraries fall back to Velox's bundled builds (`VELOX_DEPENDENCY_SOURCE=AUTO`, already the default, builds boost/glog/gflags/etc. from source). Only `bison`/`flex` have no bundled fallback — if those are missing and sudo is unavailable, record the blocker in the final report and stop this task.

- [ ] **Step 4: Run the clone**

Run: `bin/build-velox.sh`
Expected: `velox pinned at <sha>` matching `third_party/velox.commit`.

- [ ] **Step 5: Commit**

```bash
git add bin/build-velox.sh third_party/velox.commit .gitignore
git commit -m "build: pin Velox checkout + clone script for velox-server"
```

---

### Task 2: velox-server CMake skeleton + Velox/Arrow coexistence smoke test

The riskiest integration point: Velox static libs and system ArrowFlight in **one binary** (shared protobuf symbols). Prove it before writing any server code. First build compiles all of Velox: ~30–60 min.

**Files:**
- Create: `velox-server/CMakeLists.txt`
- Create: `velox-server/src/velox_init.hpp`, `velox-server/src/velox_init.cpp`
- Create: `velox-server/test/test_smoke.cpp`

**Interfaces:**
- Produces: `offload::InitVelox()` — idempotent one-time init (memory manager, local FS, parquet reader factory, Presto scalar+aggregate functions, Hive connector registered under id `"offload-hive"`).
- Produces: constant `offload::kHiveConnectorId = "offload-hive"` in `velox_init.hpp`.
- Produces: CMake target layout later tasks extend: `velox` (mono lib), `Arrow::arrow_shared`, `ArrowFlight::arrow_flight_shared`.

- [ ] **Step 1: Write `velox-server/CMakeLists.txt`**

```cmake
cmake_minimum_required(VERSION 3.28)
project(velox_server CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POLICY_VERSION_MINIMUM 3.5)

find_package(Arrow REQUIRED)
find_package(ArrowFlight REQUIRED)
find_package(Protobuf REQUIRED)

# ---- Velox (pinned checkout, monolithic lib) ----
set(VELOX_ROOT "${CMAKE_SOURCE_DIR}/../third_party/velox" CACHE PATH "Velox checkout")
if(NOT EXISTS "${VELOX_ROOT}/CMakeLists.txt")
  message(FATAL_ERROR "Velox not found at ${VELOX_ROOT}; run bin/build-velox.sh first")
endif()
set(VELOX_MONO_LIBRARY ON CACHE BOOL "" FORCE)
set(VELOX_BUILD_TESTING OFF CACHE BOOL "" FORCE)
set(VELOX_ENABLE_PARQUET ON CACHE BOOL "" FORCE)
set(VELOX_ENABLE_EXAMPLES OFF CACHE BOOL "" FORCE)
set(VELOX_ENABLE_BENCHMARKS OFF CACHE BOOL "" FORCE)
set(VELOX_BUILD_MINIMAL OFF CACHE BOOL "" FORCE)
add_subdirectory(${VELOX_ROOT} velox EXCLUDE_FROM_ALL)

add_library(velox_init STATIC src/velox_init.cpp)
target_include_directories(velox_init PUBLIC src ${VELOX_ROOT})
target_link_libraries(velox_init PUBLIC velox)

enable_testing()
add_executable(test_smoke test/test_smoke.cpp)
target_link_libraries(test_smoke PRIVATE velox_init ArrowFlight::arrow_flight_shared Arrow::arrow_shared)
add_test(NAME smoke COMMAND test_smoke)
```

Note: if the mono target is named differently at the pinned commit (check `third_party/velox/CMakeLists.txt` for `VELOX_MONO_LIBRARY`), adjust the `target_link_libraries` name. If mono is unavailable, fall back to the component list: `velox_exec velox_core velox_parse_expression velox_connector_hive velox_dwio_parquet_reader velox_functions_prestosql velox_aggregates velox_vector_arrow_bridge velox_common_memory velox_type`.

- [ ] **Step 2: Write `src/velox_init.hpp`**

```cpp
#pragma once

namespace offload {
inline constexpr const char* kHiveConnectorId = "offload-hive";
// One-time process init: memory manager, local filesystem, parquet reader,
// Presto scalar + aggregate functions, Hive connector. Safe to call twice.
void InitVelox();
}  // namespace offload
```

- [ ] **Step 3: Write `src/velox_init.cpp`**

```cpp
#include "velox_init.hpp"

#include "velox/common/memory/Memory.h"
#include "velox/common/file/FileSystems.h"
#include "velox/connectors/Connector.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/dwio/parquet/RegisterParquetReader.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h"

namespace offload {

void InitVelox() {
  static bool done = [] {
    facebook::velox::memory::MemoryManager::initialize(
        facebook::velox::memory::MemoryManager::Options{});
    facebook::velox::filesystems::registerLocalFileSystem();
    facebook::velox::parquet::registerParquetReaderFactory();
    facebook::velox::functions::prestosql::registerAllScalarFunctions();
    facebook::velox::aggregate::prestosql::registerAllAggregateFunctions();

    facebook::velox::connector::registerConnectorFactory(
        std::make_shared<facebook::velox::connector::hive::HiveConnectorFactory>());
    auto hive =
        facebook::velox::connector::getConnectorFactory("hive")->newConnector(
            kHiveConnectorId,
            std::make_shared<facebook::velox::config::ConfigBase>(
                std::unordered_map<std::string, std::string>{}));
    facebook::velox::connector::registerConnector(hive);
    return true;
  }();
  (void)done;
}

}  // namespace offload
```

(API drift candidates: `MemoryManager::Options` may be `MemoryManagerOptions`; `registerConnectorFactory` may be implicit; `newConnector` may take an extra executor arg — check `velox/connectors/Connector.h` and `velox/connectors/hive/HiveConnector.h`.)

- [ ] **Step 4: Write `test/test_smoke.cpp`** — Velox serial execution + Arrow Flight types in one binary

```cpp
// Proves: Velox init + serial Task execution + Arrow/Flight linkage coexist.
#include <arrow/api.h>
#include <arrow/flight/server.h>
#include <cassert>
#include <iostream>

#include "velox_init.hpp"
#include "velox/core/PlanNode.h"
#include "velox/exec/Task.h"
#include "velox/vector/FlatVector.h"

using namespace facebook::velox;

int main() {
  offload::InitVelox();
  auto pool = memory::memoryManager()->addLeafPool("smoke");

  // values([1,2,3]) -> Task serial -> expect 3 rows back.
  auto flat = BaseVector::create<FlatVector<int64_t>>(BIGINT(), 3, pool.get());
  for (int i = 0; i < 3; ++i) flat->set(i, i + 1);
  auto row = std::make_shared<RowVector>(
      pool.get(), ROW({"v"}, {BIGINT()}), nullptr, 3,
      std::vector<VectorPtr>{flat});
  auto values = std::make_shared<core::ValuesNode>(
      "0", std::vector<RowVectorPtr>{row});

  auto task = exec::Task::create(
      "smoke-task", core::PlanFragment{values}, 0,
      core::QueryCtx::create(), exec::Task::ExecutionMode::kSerial);
  int64_t rows = 0;
  while (auto batch = task->next()) rows += batch->size();
  assert(rows == 3);

  // Arrow + Flight symbols usable in the same binary.
  auto schema = arrow::schema({arrow::field("x", arrow::int64())});
  assert(schema->num_fields() == 1);
  auto loc = arrow::flight::Location::ForGrpcTcp("127.0.0.1", 0);
  assert(loc.ok());

  std::cout << "smoke OK" << std::endl;
  return 0;
}
```

- [ ] **Step 5: Configure and build (the long step)**

```bash
cd /home/tushar/devel/spark_duckdb/velox-server
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_POLICY_VERSION_MINIMUM=3.5
cmake --build build -j 12 --target test_smoke
```

Expected: long Velox compile (~30–60 min first time), then `test_smoke` links. If protobuf mismatch errors appear (Velox picked a bundled protobuf), reconfigure with `-DVELOX_DEPENDENCY_SOURCE=SYSTEM` for protobuf only (`-Dprotobuf_SOURCE=SYSTEM` — check `third_party/velox/CMake/resolve_dependency_modules/` for the exact cache-var name) and rebuild.

- [ ] **Step 6: Run the smoke test**

Run: `cd build && ctest -R smoke --output-on-failure`
Expected: `smoke OK`, test passes. Also verify one-protobuf linkage: `ldd build/test_smoke | grep protobuf` must show only `libprotobuf.so.32` (or none, if Velox linked it statically AND the binary still passes — the test exercising both libraries is the real check).

- [ ] **Step 7: Commit**

```bash
git add velox-server/CMakeLists.txt velox-server/src velox-server/test
git commit -m "feat(velox-server): CMake skeleton + Velox/ArrowFlight coexistence smoke test"
```

---

### Task 3: Vendor Substrait protos + decode round-trip test

**Files:**
- Create: `velox-server/proto/substrait/**/*.proto` (vendored from substrait v0.87.0)
- Modify: `velox-server/CMakeLists.txt`
- Create: `velox-server/test/test_decode.cpp`

**Interfaces:**
- Produces: CMake target `substrait_proto` (static lib of generated code); headers under `<build>/proto_gen/substrait/...` included as `#include "substrait/plan.pb.h"`.

- [ ] **Step 1: Vendor the protos**

```bash
cd /home/tushar/devel/spark_duckdb/velox-server
mkdir -p proto
curl -sL https://github.com/substrait-io/substrait/archive/refs/tags/v0.87.0.tar.gz \
  | tar -xz --strip-components=2 -C proto substrait-0.87.0/proto/substrait
ls proto/substrait   # expect: plan.proto algebra.proto type.proto extensions/ ...
```

If the v0.87.0 tag layout differs, any tag ≥ the plan's spec version works (protobuf is backward compatible); prefer the lowest tag whose `extensions/extensions.proto` contains `extension_urn_reference` (must match our plans' URN-based extension encoding — verify with grep).

- [ ] **Step 2: Add codegen + target to `CMakeLists.txt`** (before `velox_init`)

```cmake
# ---- Substrait protos (system protoc, same protobuf Arrow Flight links) ----
file(GLOB_RECURSE SUBSTRAIT_PROTOS ${CMAKE_SOURCE_DIR}/proto/substrait/*.proto)
add_library(substrait_proto STATIC ${SUBSTRAIT_PROTOS})
protobuf_generate(
  TARGET substrait_proto
  LANGUAGE cpp
  IMPORT_DIRS ${CMAKE_SOURCE_DIR}/proto
  PROTOC_OUT_DIR ${CMAKE_BINARY_DIR}/proto_gen)
target_include_directories(substrait_proto PUBLIC ${CMAKE_BINARY_DIR}/proto_gen)
target_link_libraries(substrait_proto PUBLIC protobuf::libprotobuf)
```

- [ ] **Step 3: Write `test/test_decode.cpp`**

```cpp
// Decode a real dumped plan (JSON) -> binary -> Plan message round-trip.
#include <google/protobuf/util/json_util.h>
#include <cassert>
#include <fstream>
#include <iostream>
#include <sstream>

#include "substrait/plan.pb.h"

int main() {
  std::ifstream in(std::string(REPO_ROOT) + "/bench/tpch/plans/q06.substrait.json");
  assert(in.good());
  std::stringstream ss;
  ss << in.rdbuf();

  substrait::Plan plan;
  auto st = google::protobuf::util::JsonStringToMessage(ss.str(), &plan);
  if (!st.ok()) {
    std::cerr << "json parse failed: " << st.ToString() << std::endl;
    return 1;
  }
  assert(plan.relations_size() == 1);
  assert(plan.relations(0).has_root());
  assert(plan.extensions_size() == 9);          // q06 declares 9 functions
  assert(plan.extension_urns_size() == 4);      // URN-based extensions present

  // Binary round-trip (the wire format the Flight ticket carries).
  std::string bytes;
  assert(plan.SerializeToString(&bytes));
  substrait::Plan plan2;
  assert(plan2.ParseFromString(bytes));
  assert(plan2.relations_size() == 1);

  std::cout << "decode OK" << std::endl;
  return 0;
}
```

- [ ] **Step 4: Register the test in `CMakeLists.txt`**

```cmake
add_executable(test_decode test/test_decode.cpp)
target_compile_definitions(test_decode PRIVATE REPO_ROOT="${CMAKE_SOURCE_DIR}/..")
target_link_libraries(test_decode PRIVATE substrait_proto)
add_test(NAME decode COMMAND test_decode)
```

- [ ] **Step 5: Build + run**

Run: `cmake --build build -j 12 --target test_decode && (cd build && ctest -R decode --output-on-failure)`
Expected: `decode OK`. If `extension_urns` is an unknown field, the vendored proto tag predates URNs — re-vendor per Step 1's grep rule.

- [ ] **Step 6: Commit**

```bash
git add velox-server/proto velox-server/CMakeLists.txt velox-server/test/test_decode.cpp
git commit -m "feat(velox-server): vendor substrait v0.87 protos + decode round-trip test"
```

---

### Task 4: Translator core — types, literals, expressions

**Files:**
- Create: `velox-server/src/substrait_to_velox.hpp`
- Create: `velox-server/src/substrait_to_velox.cpp`
- Create: `velox-server/test/test_expr.cpp`
- Modify: `velox-server/CMakeLists.txt`

**Interfaces:**
- Produces (in `namespace offload`, all throwing `std::runtime_error` on unsupported input):

```cpp
class SubstraitToVelox {
 public:
  SubstraitToVelox();
  // Task 5 adds: TranslateResult Translate(const substrait::Plan& plan);
  // Exposed for tests:
  facebook::velox::TypePtr TranslateType(const substrait::Type& t);
  facebook::velox::core::TypedExprPtr TranslateExpr(
      const substrait::Expression& e,
      const facebook::velox::RowTypePtr& input);
  void LoadFunctions(const substrait::Plan& plan);  // anchor -> velox name
 private:
  std::unordered_map<uint32_t, std::string> fnByAnchor_;
  int nameCounter_ = 0;
  std::string FreshName();                          // "c0", "c1", ...
  std::string VeloxFunctionName(uint32_t anchor);
};
```

- [ ] **Step 1: Write the header** exactly as the interface above, plus includes:

```cpp
#pragma once
#include <string>
#include <unordered_map>

#include "substrait/plan.pb.h"
#include "velox/core/Expressions.h"
#include "velox/type/Type.h"
```

- [ ] **Step 2: Write `test/test_expr.cpp` (failing first)**

```cpp
#include <google/protobuf/util/json_util.h>
#include <cassert>
#include <iostream>

#include "substrait_to_velox.hpp"

using namespace facebook::velox;

static substrait::Expression exprFromJson(const std::string& j) {
  substrait::Expression e;
  auto st = google::protobuf::util::JsonStringToMessage(j, &e);
  assert(st.ok());
  return e;
}

int main() {
  offload::SubstraitToVelox tr;

  // Types
  substrait::Type t;
  t.mutable_i32();
  assert(tr.TranslateType(t)->kindName() == std::string("INTEGER"));
  t.Clear(); t.mutable_string();
  assert(tr.TranslateType(t)->kindName() == std::string("VARCHAR"));
  t.Clear(); t.mutable_date();
  assert(tr.TranslateType(t)->toString() == std::string("DATE"));
  t.Clear(); auto* d = t.mutable_decimal(); d->set_precision(12); d->set_scale(2);
  assert(tr.TranslateType(t)->toString() == std::string("DECIMAL(12, 2)"));

  auto input = ROW({"id", "name"}, {INTEGER(), VARCHAR()});

  // Field reference: field 1 -> "name"
  auto fieldRef = exprFromJson(
      R"({"selection":{"directReference":{"structField":{"field":1}},"rootReference":{}}})");
  auto fe = tr.TranslateExpr(fieldRef, input);
  auto* fa = dynamic_cast<const core::FieldAccessTypedExpr*>(fe.get());
  assert(fa && fa->name() == "name");

  // Field 0 (proto3 default: structField {})
  auto fieldRef0 = exprFromJson(
      R"({"selection":{"directReference":{"structField":{}},"rootReference":{}}})");
  auto fe0 = tr.TranslateExpr(fieldRef0, input);
  assert(dynamic_cast<const core::FieldAccessTypedExpr*>(fe0.get())->name() == "id");

  // Literal i32
  auto lit = exprFromJson(R"({"literal":{"i32":42}})");
  auto le = tr.TranslateExpr(lit, input);
  assert(dynamic_cast<const core::ConstantTypedExpr*>(le.get()) != nullptr);
  assert(le->type()->kindName() == std::string("INTEGER"));

  // Scalar function gt(id, 12) via a plan's extension table
  substrait::Plan p;
  {
    auto* ef = p.add_extensions()->mutable_extension_function();
    ef->set_function_anchor(7);
    ef->set_name("gt:any_any");
  }
  tr.LoadFunctions(p);
  auto call = exprFromJson(R"({
    "scalarFunction":{"functionReference":7,
      "outputType":{"bool":{"nullability":"NULLABILITY_NULLABLE"}},
      "arguments":[
        {"value":{"selection":{"directReference":{"structField":{}},"rootReference":{}}}},
        {"value":{"literal":{"i32":12}}}]}})");
  auto ce = tr.TranslateExpr(call, input);
  auto* c = dynamic_cast<const core::CallTypedExpr*>(ce.get());
  assert(c && c->name() == "gt" && c->inputs().size() == 2);

  // is_not_null lowers to not(is_null(x))
  substrait::Plan p2;
  {
    auto* ef = p2.add_extensions()->mutable_extension_function();
    ef->set_function_anchor(2);
    ef->set_name("is_not_null:any");
  }
  tr.LoadFunctions(p2);
  auto inn = exprFromJson(R"({
    "scalarFunction":{"functionReference":2,
      "outputType":{"bool":{"nullability":"NULLABILITY_REQUIRED"}},
      "arguments":[{"value":{"selection":{"directReference":{"structField":{}},"rootReference":{}}}}]}})");
  auto ie = tr.TranslateExpr(inn, input);
  auto* nc = dynamic_cast<const core::CallTypedExpr*>(ie.get());
  assert(nc && nc->name() == "not");

  // Cast i32 -> i64
  auto cast = exprFromJson(R"({
    "cast":{"type":{"i64":{"nullability":"NULLABILITY_NULLABLE"}},
            "input":{"selection":{"directReference":{"structField":{}},"rootReference":{}}}}})");
  auto cse = tr.TranslateExpr(cast, input);
  assert(dynamic_cast<const core::CastTypedExpr*>(cse.get()) != nullptr);

  // Unknown function anchor -> loud error
  bool threw = false;
  auto bad = exprFromJson(R"({
    "scalarFunction":{"functionReference":99,
      "outputType":{"bool":{}},"arguments":[]}})");
  try { tr.TranslateExpr(bad, input); } catch (const std::exception&) { threw = true; }
  assert(threw);

  std::cout << "expr OK" << std::endl;
  return 0;
}
```

Register in CMake:

```cmake
add_library(substrait_to_velox STATIC src/substrait_to_velox.cpp)
target_include_directories(substrait_to_velox PUBLIC src ${VELOX_ROOT})
target_link_libraries(substrait_to_velox PUBLIC substrait_proto velox)

add_executable(test_expr test/test_expr.cpp)
target_link_libraries(test_expr PRIVATE substrait_to_velox)
add_test(NAME expr COMMAND test_expr)
```

- [ ] **Step 3: Run to verify it fails**

Run: `cmake --build build -j 12 --target test_expr`
Expected: FAIL — `substrait_to_velox.cpp` doesn't exist yet.

- [ ] **Step 4: Implement `src/substrait_to_velox.cpp`**

```cpp
#include "substrait_to_velox.hpp"

#include <stdexcept>

#include "velox/type/DecimalUtil.h"

namespace offload {

using namespace facebook::velox;

SubstraitToVelox::SubstraitToVelox() {}

std::string SubstraitToVelox::FreshName() {
  return "c" + std::to_string(nameCounter_++);
}

void SubstraitToVelox::LoadFunctions(const substrait::Plan& plan) {
  fnByAnchor_.clear();
  // substrait "gte:date_date" -> "gte"; then map to Velox/Presto name.
  static const std::unordered_map<std::string, std::string> kMap = {
      {"add", "plus"},       {"subtract", "minus"}, {"multiply", "multiply"},
      {"divide", "divide"},  {"modulus", "mod"},    {"equal", "eq"},
      {"not_equal", "neq"},  {"gt", "gt"},          {"gte", "gte"},
      {"lt", "lt"},          {"lte", "lte"},        {"and", "and"},
      {"or", "or"},          {"not", "not"},        {"is_null", "is_null"},
      {"is_not_null", "__is_not_null"},  // lowered to not(is_null(x))
      {"sum", "sum"},        {"count", "count"},    {"avg", "avg"},
      {"min", "min"},        {"max", "max"},
  };
  for (const auto& ext : plan.extensions()) {
    if (!ext.has_extension_function()) continue;
    const auto& ef = ext.extension_function();
    std::string name = ef.name().substr(0, ef.name().find(':'));
    auto it = kMap.find(name);
    fnByAnchor_[ef.function_anchor()] =
        (it != kMap.end()) ? it->second : ("__unknown__" + name);
  }
}

std::string SubstraitToVelox::VeloxFunctionName(uint32_t anchor) {
  auto it = fnByAnchor_.find(anchor);
  if (it == fnByAnchor_.end()) {
    throw std::runtime_error(
        "substrait function anchor not declared in plan: " + std::to_string(anchor));
  }
  if (it->second.rfind("__unknown__", 0) == 0) {
    throw std::runtime_error(
        "unsupported substrait function: " + it->second.substr(11));
  }
  return it->second;
}

TypePtr SubstraitToVelox::TranslateType(const substrait::Type& t) {
  switch (t.kind_case()) {
    case substrait::Type::kBool: return BOOLEAN();
    case substrait::Type::kI8: return TINYINT();
    case substrait::Type::kI16: return SMALLINT();
    case substrait::Type::kI32: return INTEGER();
    case substrait::Type::kI64: return BIGINT();
    case substrait::Type::kFp32: return REAL();
    case substrait::Type::kFp64: return DOUBLE();
    case substrait::Type::kString: return VARCHAR();
    case substrait::Type::kVarchar: return VARCHAR();
    case substrait::Type::kFixedChar: return VARCHAR();
    case substrait::Type::kBinary: return VARBINARY();
    case substrait::Type::kDate: return DATE();
    case substrait::Type::kTimestamp: return TIMESTAMP();
    case substrait::Type::kDecimal:
      return DECIMAL(t.decimal().precision(), t.decimal().scale());
    default:
      throw std::runtime_error(
          "unsupported substrait type kind: " + std::to_string(t.kind_case()));
  }
}

namespace {
core::TypedExprPtr makeLiteral(
    const substrait::Expression::Literal& lit,
    const std::function<TypePtr(const substrait::Type&)>& typeFn) {
  switch (lit.literal_type_case()) {
    case substrait::Expression::Literal::kBoolean:
      return std::make_shared<core::ConstantTypedExpr>(BOOLEAN(), variant(lit.boolean()));
    case substrait::Expression::Literal::kI8:
      return std::make_shared<core::ConstantTypedExpr>(TINYINT(), variant((int8_t)lit.i8()));
    case substrait::Expression::Literal::kI16:
      return std::make_shared<core::ConstantTypedExpr>(SMALLINT(), variant((int16_t)lit.i16()));
    case substrait::Expression::Literal::kI32:
      return std::make_shared<core::ConstantTypedExpr>(INTEGER(), variant(lit.i32()));
    case substrait::Expression::Literal::kI64:
      return std::make_shared<core::ConstantTypedExpr>(BIGINT(), variant(lit.i64()));
    case substrait::Expression::Literal::kFp32:
      return std::make_shared<core::ConstantTypedExpr>(REAL(), variant(lit.fp32()));
    case substrait::Expression::Literal::kFp64:
      return std::make_shared<core::ConstantTypedExpr>(DOUBLE(), variant(lit.fp64()));
    case substrait::Expression::Literal::kString:
      return std::make_shared<core::ConstantTypedExpr>(VARCHAR(), variant(lit.string()));
    case substrait::Expression::Literal::kFixedChar:
      return std::make_shared<core::ConstantTypedExpr>(VARCHAR(), variant(lit.fixed_char()));
    case substrait::Expression::Literal::kDate:
      return std::make_shared<core::ConstantTypedExpr>(DATE(), variant(lit.date()));
    case substrait::Expression::Literal::kDecimal: {
      const auto& d = lit.decimal();
      // 16-byte little-endian two's-complement unscaled value.
      const auto& v = d.value();
      __int128 val = 0;
      for (int i = 15; i >= 0; --i) {
        val = (val << 8) | (unsigned char)(i < (int)v.size() ? v[i] : 0);
      }
      auto type = DECIMAL(d.precision(), d.scale());
      if (d.precision() <= 18) {
        return std::make_shared<core::ConstantTypedExpr>(type, variant((int64_t)val));
      }
      return std::make_shared<core::ConstantTypedExpr>(type, variant((int128_t)val));
    }
    case substrait::Expression::Literal::kNull: {
      auto type = typeFn(lit.null());
      return std::make_shared<core::ConstantTypedExpr>(
          type, variant::null(type->kind()));
    }
    default:
      throw std::runtime_error(
          "unsupported substrait literal kind: " +
          std::to_string(lit.literal_type_case()));
  }
}
}  // namespace

core::TypedExprPtr SubstraitToVelox::TranslateExpr(
    const substrait::Expression& e, const RowTypePtr& input) {
  switch (e.rex_type_case()) {
    case substrait::Expression::kSelection: {
      const auto& sel = e.selection();
      if (!sel.has_direct_reference() || !sel.direct_reference().has_struct_field()) {
        throw std::runtime_error("unsupported field reference shape");
      }
      int idx = sel.direct_reference().struct_field().field();
      if (idx < 0 || idx >= (int)input->size()) {
        throw std::runtime_error("field index out of range: " + std::to_string(idx));
      }
      return std::make_shared<core::FieldAccessTypedExpr>(
          input->childAt(idx), input->nameOf(idx));
    }
    case substrait::Expression::kLiteral:
      return makeLiteral(e.literal(), [this](const substrait::Type& t) {
        return TranslateType(t);
      });
    case substrait::Expression::kScalarFunction: {
      const auto& sf = e.scalar_function();
      auto name = VeloxFunctionName(sf.function_reference());
      std::vector<core::TypedExprPtr> args;
      for (const auto& a : sf.arguments()) {
        if (!a.has_value()) {
          throw std::runtime_error("non-value function argument unsupported");
        }
        args.push_back(TranslateExpr(a.value(), input));
      }
      auto outType = TranslateType(sf.output_type());
      if (name == "__is_not_null") {
        auto isNull = std::make_shared<core::CallTypedExpr>(
            BOOLEAN(), std::vector<core::TypedExprPtr>{args.at(0)}, "is_null");
        return std::make_shared<core::CallTypedExpr>(
            BOOLEAN(), std::vector<core::TypedExprPtr>{isNull}, "not");
      }
      return std::make_shared<core::CallTypedExpr>(outType, std::move(args), name);
    }
    case substrait::Expression::kCast:
      return std::make_shared<core::CastTypedExpr>(
          TranslateType(e.cast().type()),
          TranslateExpr(e.cast().input(), input),
          false /*nullOnFailure*/);
    case substrait::Expression::kIfThen: {
      const auto& it = e.if_then();
      // Lower to nested if(cond, then, else).
      core::TypedExprPtr elseExpr = it.has_else_()
          ? TranslateExpr(it.else_(), input)
          : nullptr;
      for (int i = it.ifs_size() - 1; i >= 0; --i) {
        auto cond = TranslateExpr(it.ifs(i).if_(), input);
        auto then = TranslateExpr(it.ifs(i).then(), input);
        if (!elseExpr) {
          elseExpr = std::make_shared<core::ConstantTypedExpr>(
              then->type(), variant::null(then->type()->kind()));
        }
        elseExpr = std::make_shared<core::CallTypedExpr>(
            then->type(),
            std::vector<core::TypedExprPtr>{cond, then, elseExpr}, "if");
      }
      return elseExpr;
    }
    default:
      throw std::runtime_error(
          "unsupported substrait expression kind: " +
          std::to_string(e.rex_type_case()));
  }
}

}  // namespace offload
```

(API drift candidates: `variant` may be `Variant`; `int128_t` alias lives in `velox/common/base/`; DATE construction is `DATE()` from `velox/type/Type.h`. The proto field for `else` in `IfThen` is `else_()` in C++; verify in the generated header.)

- [ ] **Step 5: Run test to verify it passes**

Run: `cmake --build build -j 12 --target test_expr && (cd build && ctest -R expr --output-on-failure)`
Expected: `expr OK`. If the `is_null` function name assert fails at execution time later, check registered names: `grep -rn "is_null" third_party/velox/velox/functions/prestosql/registration/` and adjust `kMap`.

- [ ] **Step 6: Commit**

```bash
git add velox-server/src/substrait_to_velox.hpp velox-server/src/substrait_to_velox.cpp \
        velox-server/test/test_expr.cpp velox-server/CMakeLists.txt
git commit -m "feat(velox-server): substrait->velox types, literals, expressions"
```

---

### Task 5: Translator relations — scan, filter, project, emit, root names

**Files:**
- Modify: `velox-server/src/substrait_to_velox.hpp`, `velox-server/src/substrait_to_velox.cpp`
- Create: `velox-server/test/fixtures/region_scan.substrait.json`
- Create: `velox-server/test/test_plan_translate.cpp`
- Modify: `velox-server/CMakeLists.txt`

**Interfaces:**
- Produces (added to `SubstraitToVelox`):

```cpp
struct ScanSplits {
  facebook::velox::core::PlanNodeId scanNodeId;
  std::vector<std::shared_ptr<facebook::velox::connector::ConnectorSplit>> splits;
};
struct TranslateResult {
  facebook::velox::core::PlanNodePtr root;
  std::vector<ScanSplits> scans;
};
TranslateResult Translate(const substrait::Plan& plan);  // on SubstraitToVelox
```

- Consumes: Task 4's `TranslateExpr`/`TranslateType`/`LoadFunctions`.

- [ ] **Step 1: Write the fixture** `test/fixtures/region_scan.substrait.json` — scan region.parquet, filter `r_regionkey >= 2`, project `r_name` (mirrors the producer's shapes: URN extensions, emit mapping, root names):

```json
{
  "extensionUrns": [{"extensionUrnAnchor": 1, "urn": "extension:io.substrait:functions_comparison"}],
  "extensions": [{"extensionFunction": {"functionAnchor": 1, "name": "gte:any_any", "extensionUrnReference": 1}}],
  "relations": [{
    "root": {
      "names": ["region_name"],
      "input": {
        "project": {
          "common": {"emit": {"outputMapping": [3]}},
          "expressions": [{"selection": {"directReference": {"structField": {"field": 1}}, "rootReference": {}}}],
          "input": {
            "filter": {
              "condition": {
                "scalarFunction": {
                  "functionReference": 1,
                  "outputType": {"bool": {"nullability": "NULLABILITY_NULLABLE"}},
                  "arguments": [
                    {"value": {"selection": {"directReference": {"structField": {}}, "rootReference": {}}}},
                    {"value": {"literal": {"i32": 2}}}
                  ]
                }
              },
              "input": {
                "read": {
                  "baseSchema": {
                    "names": ["r_regionkey", "r_name", "r_comment"],
                    "struct": {
                      "types": [
                        {"i64": {"nullability": "NULLABILITY_NULLABLE"}},
                        {"string": {"nullability": "NULLABILITY_NULLABLE"}},
                        {"string": {"nullability": "NULLABILITY_NULLABLE"}}
                      ]
                    }
                  },
                  "localFiles": {"items": [{"uriFile": "file://@REPO@/bench/data/sf1/region.parquet", "parquet": {}}]}
                }
              }
            }
          }
        }
      }
    }
  }]
}
```

Note the project emit: input arity 3, one expression → full output `[r_regionkey, r_name, r_comment, expr0]`, mapping `[3]` selects the expression.

- [ ] **Step 2: Write `test/test_plan_translate.cpp` (failing first)**

```cpp
#include <google/protobuf/util/json_util.h>
#include <cassert>
#include <fstream>
#include <iostream>
#include <sstream>

#include "substrait_to_velox.hpp"
#include "velox_init.hpp"
#include "velox/core/PlanNode.h"

using namespace facebook::velox;

static std::string slurpWithRepoRoot(const std::string& path) {
  std::ifstream in(path);
  assert(in.good());
  std::stringstream ss;
  ss << in.rdbuf();
  std::string s = ss.str();
  const std::string ph = "@REPO@";
  for (size_t p; (p = s.find(ph)) != std::string::npos;) {
    s.replace(p, ph.size(), REPO_ROOT);
  }
  return s;
}

int main() {
  offload::InitVelox();
  substrait::Plan plan;
  auto st = google::protobuf::util::JsonStringToMessage(
      slurpWithRepoRoot(std::string(FIXTURE_DIR) + "/region_scan.substrait.json"), &plan);
  assert(st.ok());

  offload::SubstraitToVelox tr;
  auto result = tr.Translate(plan);

  // Root output: single column named per RelRoot.names.
  auto out = result.root->outputType();
  assert(out->size() == 1);
  assert(out->nameOf(0) == "region_name");
  assert(out->childAt(0)->kindName() == std::string("VARCHAR"));

  // Exactly one scan with one split for the single uriFile.
  assert(result.scans.size() == 1);
  assert(result.scans[0].splits.size() == 1);

  // Node chain: project(rename) <- project(emit) <- filter <- tablescan
  auto* proj = dynamic_cast<const core::ProjectNode*>(result.root.get());
  assert(proj != nullptr);

  std::cout << "plan_translate OK" << std::endl;
  return 0;
}
```

CMake additions:

```cmake
add_executable(test_plan_translate test/test_plan_translate.cpp)
target_compile_definitions(test_plan_translate PRIVATE
  REPO_ROOT="${CMAKE_SOURCE_DIR}/.."
  FIXTURE_DIR="${CMAKE_SOURCE_DIR}/test/fixtures")
target_link_libraries(test_plan_translate PRIVATE substrait_to_velox velox_init)
add_test(NAME plan_translate COMMAND test_plan_translate)
```

Also link `velox_init` into `substrait_to_velox`'s consumers (translator itself only needs `kHiveConnectorId`: include `velox_init.hpp` and add `target_link_libraries(substrait_to_velox PUBLIC velox_init)`).

- [ ] **Step 3: Run to verify it fails** (`Translate` not implemented)

- [ ] **Step 4: Implement relation translation in `substrait_to_velox.cpp`**

Add to the header the `ScanSplits`/`TranslateResult` structs (as in Interfaces), plus private members/methods:

```cpp
  std::vector<ScanSplits> scans_;
  int planNodeCounter_ = 0;
  std::string NextPlanNodeId();  // "0", "1", ...
  facebook::velox::core::PlanNodePtr TranslateRel(const substrait::Rel& r);
  facebook::velox::core::PlanNodePtr TranslateRead(const substrait::ReadRel& r);
  facebook::velox::core::PlanNodePtr ApplyEmit(
      const substrait::RelCommon& common,
      const facebook::velox::core::PlanNodePtr& full);
```

Implementation:

```cpp
#include <filesystem>

#include "velox/connectors/hive/HiveConnector.h"
#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/connectors/hive/TableHandle.h"
#include "velox/dwio/common/Options.h"

// ... inside namespace offload

std::string SubstraitToVelox::NextPlanNodeId() {
  return std::to_string(planNodeCounter_++);
}

namespace {
std::string stripFileScheme(const std::string& uri) {
  const std::string p = "file://";
  return uri.rfind(p, 0) == 0 ? uri.substr(p.size()) : uri;
}
}  // namespace

core::PlanNodePtr SubstraitToVelox::TranslateRead(const substrait::ReadRel& r) {
  // Schema.
  const auto& schema = r.base_schema();
  std::vector<std::string> names(schema.names().begin(), schema.names().end());
  std::vector<TypePtr> types;
  for (const auto& t : schema.struct_().types()) {
    types.push_back(TranslateType(t));
  }
  if (names.size() != types.size()) {
    throw std::runtime_error("ReadRel schema names/types size mismatch");
  }
  auto rowType = ROW(std::move(names), std::move(types));

  // Files: uriFile / uriPath / uriFolder; dedupe paths; folders -> *.parquet.
  if (!r.has_local_files()) {
    throw std::runtime_error("only LocalFiles reads are supported");
  }
  std::vector<std::string> paths;
  for (const auto& item : r.local_files().items()) {
    std::string uri = !item.uri_file().empty()   ? item.uri_file()
                    : !item.uri_path().empty()   ? item.uri_path()
                    : !item.uri_folder().empty() ? item.uri_folder()
                                                 : "";
    if (uri.empty()) {
      throw std::runtime_error("LocalFiles item without uri_file/uri_path/uri_folder");
    }
    std::string path = stripFileScheme(uri);
    if (std::filesystem::is_directory(path)) {
      for (const auto& e : std::filesystem::directory_iterator(path)) {
        if (e.path().extension() == ".parquet") paths.push_back(e.path().string());
      }
    } else {
      paths.push_back(path);
    }
  }
  std::sort(paths.begin(), paths.end());
  paths.erase(std::unique(paths.begin(), paths.end()), paths.end());
  if (paths.empty()) {
    throw std::runtime_error("ReadRel resolved to zero parquet files");
  }

  using namespace facebook::velox::connector::hive;
  auto tableHandle = std::make_shared<HiveTableHandle>(
      kHiveConnectorId, "substrait_scan_" + NextPlanNodeId(),
      /*filterPushdownEnabled=*/false, common::SubfieldFilters{},
      /*remainingFilter=*/nullptr, rowType);
  connector::ColumnHandleMap assignments;
  for (uint32_t i = 0; i < rowType->size(); ++i) {
    assignments[rowType->nameOf(i)] = std::make_shared<HiveColumnHandle>(
        rowType->nameOf(i), HiveColumnHandle::ColumnType::kRegular,
        rowType->childAt(i), rowType->childAt(i));
  }
  auto scanId = NextPlanNodeId();
  auto scan = std::make_shared<core::TableScanNode>(
      scanId, rowType, tableHandle, assignments);

  ScanSplits ss;
  ss.scanNodeId = scanId;
  for (const auto& p : paths) {
    ss.splits.push_back(std::make_shared<HiveConnectorSplit>(
        kHiveConnectorId, p, dwio::common::FileFormat::PARQUET));
  }
  scans_.push_back(std::move(ss));

  core::PlanNodePtr node = scan;
  // Semantic ReadRel filter (rare from Spark, but must apply if present).
  if (r.has_filter()) {
    node = std::make_shared<core::FilterNode>(
        NextPlanNodeId(), TranslateExpr(r.filter(), node->outputType()), node);
  }
  return ApplyEmit(r.common(), node);
}

core::PlanNodePtr SubstraitToVelox::ApplyEmit(
    const substrait::RelCommon& common, const core::PlanNodePtr& full) {
  if (!common.has_emit()) return full;  // "direct": all columns.
  auto inType = full->outputType();
  std::vector<std::string> names;
  std::vector<core::TypedExprPtr> exprs;
  for (int idx : common.emit().output_mapping()) {
    if (idx < 0 || idx >= (int)inType->size()) {
      throw std::runtime_error("emit index out of range: " + std::to_string(idx));
    }
    exprs.push_back(std::make_shared<core::FieldAccessTypedExpr>(
        inType->childAt(idx), inType->nameOf(idx)));
    names.push_back(FreshName());
  }
  return std::make_shared<core::ProjectNode>(
      NextPlanNodeId(), std::move(names), std::move(exprs), full);
}

core::PlanNodePtr SubstraitToVelox::TranslateRel(const substrait::Rel& r) {
  switch (r.rel_type_case()) {
    case substrait::Rel::kRead:
      return TranslateRead(r.read());
    case substrait::Rel::kFilter: {
      auto input = TranslateRel(r.filter().input());
      auto node = std::make_shared<core::FilterNode>(
          NextPlanNodeId(),
          TranslateExpr(r.filter().condition(), input->outputType()), input);
      return ApplyEmit(r.filter().common(), node);
    }
    case substrait::Rel::kProject: {
      auto input = TranslateRel(r.project().input());
      auto inType = input->outputType();
      // Substrait project output = input columns ++ expressions.
      std::vector<std::string> names;
      std::vector<core::TypedExprPtr> exprs;
      for (uint32_t i = 0; i < inType->size(); ++i) {
        exprs.push_back(std::make_shared<core::FieldAccessTypedExpr>(
            inType->childAt(i), inType->nameOf(i)));
        names.push_back(inType->nameOf(i));
      }
      for (const auto& e : r.project().expressions()) {
        exprs.push_back(TranslateExpr(e, inType));
        names.push_back(FreshName());
      }
      auto node = std::make_shared<core::ProjectNode>(
          NextPlanNodeId(), std::move(names), std::move(exprs), input);
      return ApplyEmit(r.project().common(), node);
    }
    default:
      throw std::runtime_error(
          "unsupported substrait relation kind: " +
          std::to_string(r.rel_type_case()));
  }
}

TranslateResult SubstraitToVelox::Translate(const substrait::Plan& plan) {
  if (plan.relations_size() != 1 || !plan.relations(0).has_root()) {
    throw std::runtime_error("expected exactly one root relation");
  }
  LoadFunctions(plan);
  scans_.clear();
  const auto& root = plan.relations(0).root();
  auto node = TranslateRel(root.input());

  // Rename outputs to RelRoot.names.
  if (root.names_size() > 0) {
    auto inType = node->outputType();
    if ((int)inType->size() != root.names_size()) {
      throw std::runtime_error("RelRoot names arity mismatch");
    }
    std::vector<std::string> names(root.names().begin(), root.names().end());
    std::vector<core::TypedExprPtr> exprs;
    for (uint32_t i = 0; i < inType->size(); ++i) {
      exprs.push_back(std::make_shared<core::FieldAccessTypedExpr>(
          inType->childAt(i), inType->nameOf(i)));
    }
    node = std::make_shared<core::ProjectNode>(
        NextPlanNodeId(), std::move(names), std::move(exprs), node);
  }
  return TranslateResult{node, scans_};
}
```

(API drift candidates: `HiveTableHandle` ctor and `common::SubfieldFilters` vs `SubfieldFilters`; `connector::ColumnHandleMap` may be `std::unordered_map<std::string, std::shared_ptr<connector::ColumnHandle>>`; `HiveColumnHandle` ctor arity — check `velox/connectors/hive/TableHandle.h`. RelRoot names for nested struct outputs flatten — our plans have flat outputs; the arity check catches violations.)

- [ ] **Step 5: Run test to verify it passes**

Run: `cmake --build build -j 12 --target test_plan_translate && (cd build && ctest -R plan_translate --output-on-failure)`
Expected: `plan_translate OK`

- [ ] **Step 6: Commit**

```bash
git add velox-server/src velox-server/test velox-server/CMakeLists.txt
git commit -m "feat(velox-server): translate read/filter/project rels with emit + root names"
```

---

### Task 6: Execute a translated plan and export Arrow

**Files:**
- Create: `velox-server/src/execute_substrait.hpp`, `velox-server/src/execute_substrait.cpp`
- Create: `velox-server/test/test_execute.cpp`
- Modify: `velox-server/CMakeLists.txt`

**Interfaces:**
- Produces:

```cpp
// execute_substrait.hpp
#pragma once
#include <arrow/api.h>
#include <arrow/result.h>
#include <string_view>

namespace offload {
// Decode Substrait Plan bytes, translate, execute serially, return results.
// Any translation/execution failure -> arrow::Status::Invalid with the message.
arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    std::string_view plan_bytes);
}  // namespace offload
```

- Consumes: Task 5's `SubstraitToVelox::Translate` + `TranslateResult`.

- [ ] **Step 1: Write `test/test_execute.cpp` (failing first)**

```cpp
#include <google/protobuf/util/json_util.h>
#include <cassert>
#include <fstream>
#include <iostream>
#include <sstream>

#include "execute_substrait.hpp"
#include "velox_init.hpp"
#include "substrait/plan.pb.h"

static std::string slurpWithRepoRoot(const std::string& path) {
  std::ifstream in(path);
  assert(in.good());
  std::stringstream ss;
  ss << in.rdbuf();
  std::string s = ss.str();
  const std::string ph = "@REPO@";
  for (size_t p; (p = s.find(ph)) != std::string::npos;) {
    s.replace(p, ph.size(), REPO_ROOT);
  }
  return s;
}

int main() {
  offload::InitVelox();
  substrait::Plan plan;
  auto st = google::protobuf::util::JsonStringToMessage(
      slurpWithRepoRoot(std::string(FIXTURE_DIR) + "/region_scan.substrait.json"), &plan);
  assert(st.ok());
  std::string bytes;
  assert(plan.SerializeToString(&bytes));

  auto result = offload::ExecuteSubstrait(bytes);
  if (!result.ok()) {
    std::cerr << result.status().ToString() << std::endl;
    return 1;
  }
  auto table = *result;
  // region.parquet: keys 0..4; filter r_regionkey >= 2 -> 3 rows (AFRICA has key 0? no:
  // keys 2,3,4 -> ASIA, EUROPE, MIDDLE EAST). One VARCHAR column named region_name.
  assert(table->num_columns() == 1);
  assert(table->schema()->field(0)->name() == "region_name");
  assert(table->num_rows() == 3);

  // Garbage bytes -> Invalid, not a crash.
  auto bad = offload::ExecuteSubstrait("not a plan");
  assert(!bad.ok());

  std::cout << "execute OK" << std::endl;
  return 0;
}
```

CMake:

```cmake
add_library(execute_substrait STATIC src/execute_substrait.cpp)
target_include_directories(execute_substrait PUBLIC src)
target_link_libraries(execute_substrait PUBLIC substrait_to_velox velox_init Arrow::arrow_shared)

add_executable(test_execute test/test_execute.cpp)
target_compile_definitions(test_execute PRIVATE
  REPO_ROOT="${CMAKE_SOURCE_DIR}/.."
  FIXTURE_DIR="${CMAKE_SOURCE_DIR}/test/fixtures")
target_link_libraries(test_execute PRIVATE execute_substrait)
add_test(NAME execute COMMAND test_execute)
```

- [ ] **Step 2: Run to verify it fails** (no `execute_substrait.cpp`)

- [ ] **Step 3: Implement `src/execute_substrait.cpp`**

```cpp
#include "execute_substrait.hpp"

#include <arrow/c/bridge.h>

#include "substrait_to_velox.hpp"
#include "velox_init.hpp"
#include "velox/core/QueryCtx.h"
#include "velox/exec/Task.h"
#include "velox/vector/arrow/Bridge.h"

namespace offload {

using namespace facebook::velox;

arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    std::string_view plan_bytes) {
  try {
    substrait::Plan plan;
    if (!plan.ParseFromArray(plan_bytes.data(), (int)plan_bytes.size())) {
      return arrow::Status::Invalid("could not parse Substrait Plan protobuf");
    }

    SubstraitToVelox translator;
    auto translated = translator.Translate(plan);

    static std::atomic<int64_t> taskSeq{0};
    auto task = exec::Task::create(
        "offload-" + std::to_string(taskSeq++),
        core::PlanFragment{translated.root}, 0, core::QueryCtx::create(),
        exec::Task::ExecutionMode::kSerial);
    for (auto& scan : translated.scans) {
      for (auto& split : scan.splits) {
        task->addSplit(scan.scanNodeId, exec::Split(std::move(split)));
      }
      task->noMoreSplits(scan.scanNodeId);
    }

    auto pool = memory::memoryManager()->addLeafPool();
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
    std::shared_ptr<arrow::Schema> schema;
    while (auto rowVector = task->next()) {
      // Velox lazy vectors must be loaded before export.
      rowVector->loadedVector();
      ArrowArray arr;
      ArrowSchema sch;
      exportToArrow(std::static_pointer_cast<BaseVector>(rowVector), arr,
                    pool.get());
      exportToArrow(std::static_pointer_cast<BaseVector>(rowVector), sch);
      ARROW_ASSIGN_OR_RAISE(auto batch, arrow::ImportRecordBatch(&arr, &sch));
      if (!schema) schema = batch->schema();
      batches.push_back(std::move(batch));
    }

    if (!schema) {
      // Zero batches: derive the schema from the plan's output type.
      auto rowType = translated.root->outputType();
      ArrowSchema sch;
      auto empty = BaseVector::create(rowType, 0, pool.get());
      exportToArrow(empty, sch);
      ARROW_ASSIGN_OR_RAISE(auto imported, arrow::ImportSchema(&sch));
      return arrow::Table::MakeEmpty(imported);
    }
    return arrow::Table::FromRecordBatches(schema, batches);
  } catch (const std::exception& e) {
    return arrow::Status::Invalid("velox offload failed: ", e.what());
  }
}

}  // namespace offload
```

(API drift candidates: `exportToArrow(VectorPtr, ArrowSchema&)` may take an `ArrowOptions`/pool; `Task::next()` may need a future param — use the no-arg overload; `arrow::Table::MakeEmpty` exists in Arrow ≥12. Check `velox/vector/arrow/Bridge.h` for exact export signatures.)

- [ ] **Step 4: Run test to verify it passes**

Run: `cmake --build build -j 12 --target test_execute && (cd build && ctest -R execute --output-on-failure)`
Expected: `execute OK` — 3 region rows, garbage bytes rejected cleanly.

- [ ] **Step 5: Commit**

```bash
git add velox-server/src/execute_substrait.hpp velox-server/src/execute_substrait.cpp \
        velox-server/test/test_execute.cpp velox-server/CMakeLists.txt
git commit -m "feat(velox-server): serial Task execution + Arrow C-ABI export"
```

---

### Task 7: Aggregate, join, sort, fetch — proven on real TPC-H q06

**Files:**
- Modify: `velox-server/src/substrait_to_velox.hpp`, `velox-server/src/substrait_to_velox.cpp`
- Create: `velox-server/test/fixtures/nation_region_join.substrait.json`
- Create: `velox-server/test/test_agg_join.cpp`
- Modify: `velox-server/CMakeLists.txt`

**Interfaces:**
- Consumes: Tasks 4–6. Extends `TranslateRel`'s switch with `kAggregate`, `kJoin`, `kSort`, `kFetch`.

- [ ] **Step 1: Write the join fixture** `test/fixtures/nation_region_join.substrait.json` — nation ⋈ region on regionkey, project nation name + region name. Combined row = nation(0–3: n_nationkey i64, n_name string, n_regionkey i64, n_comment string) ++ region(4–6: r_regionkey i64, r_name string, r_comment string); join condition `equal(field 2, field 4)`; project emits fields 1 and 5:

```json
{
  "extensionUrns": [{"extensionUrnAnchor": 1, "urn": "extension:io.substrait:functions_comparison"}],
  "extensions": [{"extensionFunction": {"functionAnchor": 1, "name": "equal:any_any", "extensionUrnReference": 1}}],
  "relations": [{
    "root": {
      "names": ["nation_name", "region_name"],
      "input": {
        "project": {
          "common": {"emit": {"outputMapping": [7, 8]}},
          "expressions": [
            {"selection": {"directReference": {"structField": {"field": 1}}, "rootReference": {}}},
            {"selection": {"directReference": {"structField": {"field": 5}}, "rootReference": {}}}
          ],
          "input": {
            "join": {
              "type": "JOIN_TYPE_INNER",
              "expression": {
                "scalarFunction": {
                  "functionReference": 1,
                  "outputType": {"bool": {"nullability": "NULLABILITY_NULLABLE"}},
                  "arguments": [
                    {"value": {"selection": {"directReference": {"structField": {"field": 2}}, "rootReference": {}}}},
                    {"value": {"selection": {"directReference": {"structField": {"field": 4}}, "rootReference": {}}}}
                  ]
                }
              },
              "left": {
                "read": {
                  "baseSchema": {
                    "names": ["n_nationkey", "n_name", "n_regionkey", "n_comment"],
                    "struct": {"types": [
                      {"i64": {"nullability": "NULLABILITY_NULLABLE"}},
                      {"string": {"nullability": "NULLABILITY_NULLABLE"}},
                      {"i64": {"nullability": "NULLABILITY_NULLABLE"}},
                      {"string": {"nullability": "NULLABILITY_NULLABLE"}}]}
                  },
                  "localFiles": {"items": [{"uriFile": "file://@REPO@/bench/data/sf1/nation.parquet", "parquet": {}}]}
                }
              },
              "right": {
                "read": {
                  "baseSchema": {
                    "names": ["r_regionkey", "r_name", "r_comment"],
                    "struct": {"types": [
                      {"i64": {"nullability": "NULLABILITY_NULLABLE"}},
                      {"string": {"nullability": "NULLABILITY_NULLABLE"}},
                      {"string": {"nullability": "NULLABILITY_NULLABLE"}}]}
                  },
                  "localFiles": {"items": [{"uriFile": "file://@REPO@/bench/data/sf1/region.parquet", "parquet": {}}]}
                }
              }
            }
          }
        }
      }
    }
  }]
}
```

Note the join emit: combined arity 7, two expressions → indices 7 and 8.

- [ ] **Step 2: Write `test/test_agg_join.cpp` (failing first)**

```cpp
#include <google/protobuf/util/json_util.h>
#include <arrow/api.h>
#include <cassert>
#include <cmath>
#include <fstream>
#include <iostream>
#include <sstream>

#include "execute_substrait.hpp"
#include "velox_init.hpp"
#include "substrait/plan.pb.h"

static std::string slurpWithRepoRoot(const std::string& path) {
  std::ifstream in(path);
  assert(in.good());
  std::stringstream ss;
  ss << in.rdbuf();
  std::string s = ss.str();
  const std::string ph = "@REPO@";
  for (size_t p; (p = s.find(ph)) != std::string::npos;) {
    s.replace(p, ph.size(), REPO_ROOT);
  }
  return s;
}

static std::shared_ptr<arrow::Table> run(const std::string& jsonPath) {
  substrait::Plan plan;
  auto st = google::protobuf::util::JsonStringToMessage(
      slurpWithRepoRoot(jsonPath), &plan);
  assert(st.ok());
  std::string bytes;
  assert(plan.SerializeToString(&bytes));
  auto result = offload::ExecuteSubstrait(bytes);
  if (!result.ok()) {
    std::cerr << result.status().ToString() << std::endl;
    std::abort();
  }
  return *result;
}

int main() {
  offload::InitVelox();

  // Join: 25 nations, each matches exactly one region -> 25 rows, 2 cols.
  auto joined = run(std::string(FIXTURE_DIR) + "/nation_region_join.substrait.json");
  assert(joined->num_columns() == 2);
  assert(joined->schema()->field(0)->name() == "nation_name");
  assert(joined->num_rows() == 25);

  // Real TPC-H q06 (agg over filtered lineitem, decimal arithmetic, dates).
  // SF1 reference answer: revenue = 123141078.2283.
  auto q06 = run(std::string(REPO_ROOT) + "/bench/tpch/plans/q06.substrait.json");
  assert(q06->num_columns() == 1);
  assert(q06->num_rows() == 1);
  auto scalar = *q06->column(0)->chunk(0)->GetScalar(0);
  double revenue = 0;
  if (scalar->type->id() == arrow::Type::DECIMAL128) {
    auto dec = std::static_pointer_cast<arrow::Decimal128Scalar>(scalar);
    revenue = dec->value.ToDouble(
        std::static_pointer_cast<arrow::Decimal128Type>(dec->type)->scale());
  } else {
    revenue = std::static_pointer_cast<arrow::DoubleScalar>(scalar)->value;
  }
  assert(std::fabs(revenue - 123141078.2283) < 1.0);

  std::cout << "agg_join OK" << std::endl;
  return 0;
}
```

CMake:

```cmake
add_executable(test_agg_join test/test_agg_join.cpp)
target_compile_definitions(test_agg_join PRIVATE
  REPO_ROOT="${CMAKE_SOURCE_DIR}/.."
  FIXTURE_DIR="${CMAKE_SOURCE_DIR}/test/fixtures")
target_link_libraries(test_agg_join PRIVATE execute_substrait)
add_test(NAME agg_join COMMAND test_agg_join)
```

- [ ] **Step 3: Run to verify it fails** ("unsupported substrait relation kind" for join/aggregate)

- [ ] **Step 4: Implement aggregate, join, sort, fetch in `TranslateRel`**

Add cases to the switch:

```cpp
    case substrait::Rel::kAggregate: {
      const auto& agg = r.aggregate();
      auto input = TranslateRel(agg.input());
      auto inType = input->outputType();
      if (agg.groupings_size() > 1) {
        throw std::runtime_error("GROUPING SETS not supported");
      }

      // Collect grouping expressions. Newer producers put them at rel level
      // with index references inside groupings[0]; older ones inline them.
      std::vector<core::TypedExprPtr> keyExprs;
      if (agg.groupings_size() == 1) {
        const auto& g = agg.groupings(0);
        if (g.expression_references_size() > 0) {
          for (int ref : g.expression_references()) {
            keyExprs.push_back(
                TranslateExpr(agg.grouping_expressions(ref), inType));
          }
        } else {
          for (const auto& e : g.grouping_expressions()) {
            keyExprs.push_back(TranslateExpr(e, inType));
          }
        }
      }

      // Pre-project: [key0..keyK, arg0..argM] as fresh columns so keys and
      // aggregate args are plain field refs.
      std::vector<std::string> preNames;
      std::vector<core::TypedExprPtr> preExprs;
      for (auto& k : keyExprs) {
        preExprs.push_back(k);
        preNames.push_back(FreshName());
      }
      struct MeasureInfo {
        std::string veloxName;
        std::vector<int> argCols;           // indices into pre-project output
        std::vector<TypePtr> rawInputTypes;
        TypePtr substraitOutType;
      };
      std::vector<MeasureInfo> measures;
      for (const auto& m : agg.measures()) {
        const auto& fn = m.measure();
        MeasureInfo info;
        info.veloxName = VeloxFunctionName(fn.function_reference());
        info.substraitOutType = TranslateType(fn.output_type());
        for (const auto& a : fn.arguments()) {
          auto e = TranslateExpr(a.value(), inType);
          info.rawInputTypes.push_back(e->type());
          info.argCols.push_back((int)preExprs.size());
          preExprs.push_back(e);
          preNames.push_back(FreshName());
        }
        measures.push_back(std::move(info));
      }
      auto pre = std::make_shared<core::ProjectNode>(
          NextPlanNodeId(), std::move(preNames), std::move(preExprs), input);
      auto preType = pre->outputType();

      std::vector<core::FieldAccessTypedExprPtr> keys;
      for (size_t i = 0; i < keyExprs.size(); ++i) {
        keys.push_back(std::make_shared<core::FieldAccessTypedExpr>(
            preType->childAt(i), preType->nameOf(i)));
      }
      std::vector<std::string> aggNames;
      std::vector<core::AggregationNode::Aggregate> aggs;
      for (auto& m : measures) {
        std::vector<core::TypedExprPtr> args;
        for (int c : m.argCols) {
          args.push_back(std::make_shared<core::FieldAccessTypedExpr>(
              preType->childAt(c), preType->nameOf(c)));
        }
        // Resolve Velox's actual result type for the aggregate signature.
        auto resolved =
            exec::resolveAggregateFunction(m.veloxName, m.rawInputTypes);
        auto resultType = resolved.first ? resolved.first : m.substraitOutType;
        core::AggregationNode::Aggregate a;
        a.call = std::make_shared<core::CallTypedExpr>(
            resultType, std::move(args), m.veloxName);
        a.rawInputTypes = m.rawInputTypes;
        aggs.push_back(std::move(a));
        aggNames.push_back(FreshName());
      }
      core::PlanNodePtr node = std::make_shared<core::AggregationNode>(
          NextPlanNodeId(), core::AggregationNode::Step::kSingle, keys,
          std::vector<core::FieldAccessTypedExprPtr>{}, aggNames, aggs,
          /*ignoreNullKeys=*/false, pre);

      // Cast aggregate outputs to the substrait-declared types where they
      // differ (e.g. decimal avg/sum widening), so the wire schema matches
      // what Spark produces.
      auto outType = node->outputType();
      bool needsCast = false;
      std::vector<std::string> postNames;
      std::vector<core::TypedExprPtr> postExprs;
      for (uint32_t i = 0; i < outType->size(); ++i) {
        auto fa = std::make_shared<core::FieldAccessTypedExpr>(
            outType->childAt(i), outType->nameOf(i));
        core::TypedExprPtr e = fa;
        if (i >= keys.size()) {
          auto& want = measures[i - keys.size()].substraitOutType;
          if (!want->equivalent(*outType->childAt(i))) {
            e = std::make_shared<core::CastTypedExpr>(want, fa, false);
            needsCast = true;
          }
        }
        postExprs.push_back(e);
        postNames.push_back(FreshName());
      }
      if (needsCast) {
        node = std::make_shared<core::ProjectNode>(
            NextPlanNodeId(), std::move(postNames), std::move(postExprs), node);
      }
      return ApplyEmit(agg.common(), node);
    }

    case substrait::Rel::kJoin: {
      const auto& j = r.join();
      auto left = TranslateRel(j.left());
      auto right = TranslateRel(j.right());

      // Velox requires globally unique column names across both sides.
      auto renameIfColliding = [&](core::PlanNodePtr side,
                                   const RowTypePtr& other) {
        auto t = side->outputType();
        bool collision = false;
        for (uint32_t i = 0; i < t->size(); ++i) {
          if (other->containsChild(t->nameOf(i))) { collision = true; break; }
        }
        if (!collision) return side;
        std::vector<std::string> names;
        std::vector<core::TypedExprPtr> exprs;
        for (uint32_t i = 0; i < t->size(); ++i) {
          exprs.push_back(std::make_shared<core::FieldAccessTypedExpr>(
              t->childAt(i), t->nameOf(i)));
          names.push_back(FreshName());
        }
        return std::static_pointer_cast<const core::PlanNode>(
            std::make_shared<core::ProjectNode>(
                NextPlanNodeId(), std::move(names), std::move(exprs), side));
      };
      right = renameIfColliding(right, left->outputType());

      auto lType = left->outputType();
      auto rType = right->outputType();
      // Combined type for translating the join expression (substrait indices
      // span left fields then right fields).
      std::vector<std::string> allNames;
      std::vector<TypePtr> allTypes;
      for (uint32_t i = 0; i < lType->size(); ++i) {
        allNames.push_back(lType->nameOf(i)); allTypes.push_back(lType->childAt(i));
      }
      for (uint32_t i = 0; i < rType->size(); ++i) {
        allNames.push_back(rType->nameOf(i)); allTypes.push_back(rType->childAt(i));
      }
      auto combined = ROW(std::move(allNames), std::move(allTypes));

      // Split the condition into equi-key pairs and a residual filter.
      std::vector<core::FieldAccessTypedExprPtr> leftKeys, rightKeys;
      std::vector<core::TypedExprPtr> residual;
      std::function<void(const substrait::Expression&)> splitConjuncts =
          [&](const substrait::Expression& e) {
            if (e.has_scalar_function()) {
              const auto& sf = e.scalar_function();
              auto name = VeloxFunctionName(sf.function_reference());
              if (name == "and") {
                for (const auto& a : sf.arguments()) splitConjuncts(a.value());
                return;
              }
              if (name == "eq" && sf.arguments_size() == 2 &&
                  sf.arguments(0).value().has_selection() &&
                  sf.arguments(1).value().has_selection()) {
                int f0 = sf.arguments(0).value().selection()
                             .direct_reference().struct_field().field();
                int f1 = sf.arguments(1).value().selection()
                             .direct_reference().struct_field().field();
                int nLeft = (int)lType->size();
                if ((f0 < nLeft) != (f1 < nLeft)) {  // one side each
                  int lf = f0 < nLeft ? f0 : f1;
                  int rf = (f0 < nLeft ? f1 : f0) - nLeft;
                  leftKeys.push_back(std::make_shared<core::FieldAccessTypedExpr>(
                      lType->childAt(lf), lType->nameOf(lf)));
                  rightKeys.push_back(std::make_shared<core::FieldAccessTypedExpr>(
                      rType->childAt(rf), rType->nameOf(rf)));
                  return;
                }
              }
            }
            residual.push_back(TranslateExpr(e, combined));
          };
      if (j.has_expression()) splitConjuncts(j.expression());
      if (j.has_post_join_filter()) {
        residual.push_back(TranslateExpr(j.post_join_filter(), combined));
      }
      if (leftKeys.empty()) {
        throw std::runtime_error("join without equi-keys not supported yet");
      }
      core::TypedExprPtr filter = nullptr;
      for (auto& rexpr : residual) {
        filter = filter ? std::make_shared<core::CallTypedExpr>(
                              BOOLEAN(),
                              std::vector<core::TypedExprPtr>{filter, rexpr},
                              "and")
                        : rexpr;
      }

      core::JoinType joinType;
      switch (j.type()) {
        case substrait::JoinRel::JOIN_TYPE_INNER: joinType = core::JoinType::kInner; break;
        case substrait::JoinRel::JOIN_TYPE_LEFT: joinType = core::JoinType::kLeft; break;
        case substrait::JoinRel::JOIN_TYPE_RIGHT: joinType = core::JoinType::kRight; break;
        case substrait::JoinRel::JOIN_TYPE_OUTER: joinType = core::JoinType::kFull; break;
        default:
          throw std::runtime_error(
              "unsupported join type: " + std::to_string(j.type()));
      }
      auto node = std::make_shared<core::HashJoinNode>(
          NextPlanNodeId(), joinType, /*nullAware=*/false, leftKeys, rightKeys,
          filter, left, right, combined);
      return ApplyEmit(j.common(), node);
    }

    case substrait::Rel::kSort: {
      const auto& s = r.sort();
      auto input = TranslateRel(s.input());
      auto inType = input->outputType();
      std::vector<core::FieldAccessTypedExprPtr> keys;
      std::vector<core::SortOrder> orders;
      for (const auto& sf : s.sorts()) {
        auto e = TranslateExpr(sf.expr(), inType);
        auto fa = std::dynamic_pointer_cast<const core::FieldAccessTypedExpr>(e);
        if (!fa) throw std::runtime_error("sort key must be a field reference");
        keys.push_back(std::const_pointer_cast<core::FieldAccessTypedExpr>(fa));
        switch (sf.direction()) {
          case substrait::SortField::SORT_DIRECTION_ASC_NULLS_FIRST:
            orders.push_back(core::SortOrder(true, true)); break;
          case substrait::SortField::SORT_DIRECTION_ASC_NULLS_LAST:
            orders.push_back(core::SortOrder(true, false)); break;
          case substrait::SortField::SORT_DIRECTION_DESC_NULLS_FIRST:
            orders.push_back(core::SortOrder(false, true)); break;
          case substrait::SortField::SORT_DIRECTION_DESC_NULLS_LAST:
            orders.push_back(core::SortOrder(false, false)); break;
          default:
            throw std::runtime_error("unsupported sort direction");
        }
      }
      auto node = std::make_shared<core::OrderByNode>(
          NextPlanNodeId(), keys, orders, /*isPartial=*/false, input);
      return ApplyEmit(s.common(), node);
    }

    case substrait::Rel::kFetch: {
      const auto& f = r.fetch();
      auto input = TranslateRel(f.input());
      int64_t count = f.count() < 0
          ? std::numeric_limits<int64_t>::max() : f.count();
      auto node = std::make_shared<core::LimitNode>(
          NextPlanNodeId(), f.offset(), count, /*isPartial=*/false, input);
      return ApplyEmit(f.common(), node);
    }
```

(API drift candidates: `exec::resolveAggregateFunction` lives in `velox/exec/Aggregate.h` and returns `{finalType, intermediateType}` — if absent, call the registry via `exec::getAggregateFunctionEntry`; `AggregationNode` ctor arity varies across versions (some need `globalGroupingSets`/`groupId` args — use the simplest public ctor); `FetchRel.count` may be `count_expr` oneof in newer protos — our producer emits plain `count`. `HashJoinNode` output for kFull requires all columns nullable-compatible; parity tests will catch issues.)

- [ ] **Step 5: Run test to verify it passes**

Run: `cmake --build build -j 12 --target test_agg_join && (cd build && ctest -R agg_join --output-on-failure)`
Expected: `agg_join OK` — 25 join rows and q06 revenue ≈ 123141078.2283 (the real TPC-H SF1 answer, computed by Velox from a real Spark-produced plan).

- [ ] **Step 6: Run the whole C++ suite**

Run: `cd build && ctest --output-on-failure`
Expected: smoke, decode, expr, plan_translate, execute, agg_join all pass.

- [ ] **Step 7: Commit**

```bash
git add velox-server/src velox-server/test velox-server/CMakeLists.txt
git commit -m "feat(velox-server): aggregate/join/sort/fetch translation; q06 passes on SF1"
```

---

### Task 8: Flight server — plan_service + main

**Files:**
- Create: `velox-server/src/plan_service.hpp`, `velox-server/src/plan_service.cpp`
- Create: `velox-server/src/main.cpp`
- Modify: `velox-server/CMakeLists.txt`

**Interfaces:**
- Consumes: `offload::ExecuteSubstrait(std::string_view)` from Task 6, `offload::InitVelox()`.
- Produces: binary `velox-server/build/velox_server` listening on `0.0.0.0:33335` (env `VELOX_FLIGHT_PORT` overrides). This exact path is what Task 9 wires into the Scala harness.

- [ ] **Step 1: Write `src/plan_service.hpp`**

```cpp
#pragma once
#include <arrow/flight/server.h>

namespace offload {

// Flight server. DoGet runs the Substrait plan carried in the ticket through
// Velox and streams the resulting Arrow batches back.
class PlanService : public arrow::flight::FlightServerBase {
 public:
  arrow::Status DoGet(const arrow::flight::ServerCallContext& context,
                      const arrow::flight::Ticket& request,
                      std::unique_ptr<arrow::flight::FlightDataStream>* stream) override;
};

}  // namespace offload
```

- [ ] **Step 2: Write `src/plan_service.cpp`** (OwningReader pattern from duckdb-server)

```cpp
#include "plan_service.hpp"

#include <arrow/api.h>

#include <utility>

#include "execute_substrait.hpp"

namespace offload {

namespace flight = arrow::flight;

namespace {
struct OwningReader : arrow::RecordBatchReader {
  std::shared_ptr<arrow::Table> table;
  arrow::TableBatchReader inner;
  explicit OwningReader(std::shared_ptr<arrow::Table> t)
      : table(std::move(t)), inner(*table) {}
  std::shared_ptr<arrow::Schema> schema() const override { return inner.schema(); }
  arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
    return inner.ReadNext(out);
  }
};
}  // namespace

arrow::Status PlanService::DoGet(
    const flight::ServerCallContext&, const flight::Ticket& request,
    std::unique_ptr<flight::FlightDataStream>* stream) {
  ARROW_ASSIGN_OR_RAISE(auto table, ExecuteSubstrait(request.ticket));
  auto owning = std::make_shared<OwningReader>(table);
  *stream = std::make_unique<flight::RecordBatchStream>(owning);
  return arrow::Status::OK();
}

}  // namespace offload
```

- [ ] **Step 3: Write `src/main.cpp`**

```cpp
#include <arrow/flight/server.h>

#include <cstdlib>
#include <iostream>
#include <memory>

#include "plan_service.hpp"
#include "velox_init.hpp"

int main() {
  offload::InitVelox();

  int port = 33335;
  if (const char* p = std::getenv("VELOX_FLIGHT_PORT")) {
    port = std::atoi(p);
  }
  auto loc = arrow::flight::Location::ForGrpcTcp("0.0.0.0", port);
  if (!loc.ok()) {
    std::cerr << loc.status().ToString() << std::endl;
    return 1;
  }
  arrow::flight::FlightServerOptions options(loc.ValueOrDie());

  auto server = std::make_unique<offload::PlanService>();
  if (auto st = server->Init(options); !st.ok()) {
    std::cerr << "Init failed: " << st.ToString() << std::endl;
    return 1;
  }
  std::cout << "velox_server listening on grpc://0.0.0.0:" << port << std::endl;
  if (auto st = server->Serve(); !st.ok()) {
    std::cerr << "Serve failed: " << st.ToString() << std::endl;
    return 1;
  }
  return 0;
}
```

- [ ] **Step 4: CMake target**

```cmake
add_executable(velox_server src/main.cpp src/plan_service.cpp)
target_link_libraries(velox_server PRIVATE
  execute_substrait ArrowFlight::arrow_flight_shared Arrow::arrow_shared)
```

- [ ] **Step 5: Build, launch, verify it listens, kill**

```bash
cmake --build build -j 12 --target velox_server
./build/velox_server & SRV=$!
sleep 3
ss -ltn | grep 33335   # expect a LISTEN row
kill $SRV
```

Expected: startup line `velox_server listening on grpc://0.0.0.0:33335` and the port listed.

- [ ] **Step 6: Commit**

```bash
git add velox-server/src/plan_service.hpp velox-server/src/plan_service.cpp \
        velox-server/src/main.cpp velox-server/CMakeLists.txt
git commit -m "feat(velox-server): Arrow Flight DoGet server on :33335"
```

---

### Task 9: Harness wiring + the four IT suites

**Files:**
- Modify: `spark-translator/src/test/scala/offload/OffloadEngine.scala`
- Create: `bin/velox-server.sh`

**Interfaces:**
- Consumes: `velox-server/build/velox_server` from Task 8.
- Produces: engine name `"velox"` selectable via `-Doffload.engines=velox`; default engine list includes it.

- [ ] **Step 1: Add the engine to `OffloadEngine.scala`**

```scala
  val Velox: OffloadEngine =
    OffloadEngine("velox", "../velox-server/build/velox_server", 33335)
```

and in `selected()`:

```scala
    val all = Map("duckdb" -> DuckDb, "datafusion" -> DataFusion, "velox" -> Velox)
    ...
    if (names.isEmpty) List(DuckDb, DataFusion, Velox)
```

(Keep the scaladoc comment's engine list example in sync: `-Doffload.engines=duckdb,datafusion,velox`.)

- [ ] **Step 2: Write `bin/velox-server.sh`**

```bash
#!/usr/bin/env bash
# Build (if needed) and run the Velox Substrait Flight server on :33335.
# Override the port with VELOX_FLIGHT_PORT.
set -euo pipefail
cd "$(dirname "$0")/../velox-server"
if [ ! -d ../third_party/velox ]; then ../bin/build-velox.sh; fi
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_POLICY_VERSION_MINIMUM=3.5 >/dev/null
cmake --build build -j 12 --target velox_server
exec ./build/velox_server
```

`chmod +x bin/velox-server.sh`

- [ ] **Step 3: Run the four IT suites against Velox only**

Run: `cd spark-translator && mvn -q test -Doffload.engines=velox`
Expected: `ScanRoundTripIT`, `FilterProjectIT`, `AggregateIT`, `JoinIT` pass. These cover: parquet **directory** scans (Spark part-files — exercises the folder-split path), `>` filter with project, sum/count group-by, and an inner join whose two sides share column name `id` (exercises the join rename path). Debug failures with the server's stderr (inherited into the test output) — translation errors name the offending construct.

- [ ] **Step 4: Run ALL engines to prove no regression**

Run: `cd spark-translator && mvn -q test`
Expected: all suites pass against duckdb, datafusion, AND velox (default list now has all three).

- [ ] **Step 5: Commit**

```bash
git add spark-translator/src/test/scala/offload/OffloadEngine.scala bin/velox-server.sh
git commit -m "feat: wire velox engine into round-trip harness; all four ITs pass on three engines"
```

---

### Task 10: Docs + final verification

**Files:**
- Modify: `README.md` (add velox-server to the architecture/coverage sections)
- Modify: `QUICKSTART.md` (build + run instructions, port table row `velox 33335`)
- Modify: `docs/superpowers/coverage.md` (engine coverage table: velox column for the four IT suites; TPC-H marked "not yet attempted")

**Interfaces:**
- Consumes: everything prior; documentation only.

- [ ] **Step 1: Update the three docs.** Follow each file's existing structure (read them first). Content requirements: the three-engine port table (33333/33334/33335), `bin/build-velox.sh` + `bin/velox-server.sh` usage, the first-build time warning (~30–60 min), `-Doffload.engines=velox` selection, and a "custom translator" note pointing at the spec `docs/superpowers/specs/2026-08-09-velox-substrait-executor-design.md` for why Velox needs one (in-tree consumer deleted upstream).

- [ ] **Step 2: Final verification sweep**

```bash
cd velox-server/build && ctest --output-on-failure && cd ../..
cd spark-translator && mvn -q test && cd ..
```

Expected: all C++ tests and all Scala suites (three engines) pass.

- [ ] **Step 3: Commit**

```bash
git add README.md QUICKSTART.md docs/superpowers/coverage.md
git commit -m "docs: velox backend build/run + coverage"
```

---

## Deferred (explicitly out of scope, matching the spec)

- TPC-H IT coverage and benchmark timing against Velox (`TpchBenchmarkIT`) — follow-up plan once the four ITs pass. The q06 unit test in Task 7 is the seed.
- Semi/anti joins, GROUPING SETS, subquery shapes, timestamps-in-filters.
- Any change to `SubstraitTranslator`, `FlightSender`, duckdb-server, or datafusion-server.
