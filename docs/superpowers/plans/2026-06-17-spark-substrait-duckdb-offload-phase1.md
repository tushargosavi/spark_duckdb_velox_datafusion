# Spark→Substrait→DuckDB Offload — Phase 1 Implementation Plan (Milestones 1–2)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Stand up the walking skeleton (C++ Arrow Flight server ↔ Scala Flight client) and prove a scan-only round-trip: a Spark `SELECT * FROM parquet` becomes a Substrait plan, executes in DuckDB against the Parquet file, and returns Arrow results whose row count matches Spark.

**Architecture:** Scala translator lifts a Spark optimized logical plan to a Substrait protobuf via `substrait-spark`, sends the bytes in an Arrow Flight `Ticket`. A C++ `FlightServerBase` receives the bytes in `DoGet`, runs them through DuckDB's `from_substrait` table function via the DuckDB **C API**, and streams the result back as Arrow record batches. DuckDB reads the Parquet file directly (the plan's `ReadRel` carries `local_files`, which DuckDB maps to `parquet_scan`).

**Tech Stack:** C++17, CMake, Arrow C++ 19.0.0 (with Flight), DuckDB 1.4 LTS (C API) + `substrait` community extension. Scala 2.12.20, Spark 3.5.4, `io.substrait:spark35_2.12:0.93.0` + `io.substrait:core:0.93.0`, `org.apache.arrow:flight-core:19.0.0`, Maven.

**Scope note:** This plan covers Milestones 1–2 only. Milestones 3–5 (more operators, TPC-H, benchmark report) are planned in a follow-up after the Phase 1 round-trip works and we've seen real coverage behavior — their detailed shape depends on what Phase 1 reveals.

**Pinned versions (single source of truth — see Task 1's `VERSIONS.md`):**
| Component | Version |
|---|---|
| DuckDB | 1.4 LTS (e.g. 1.4.x) |
| `substrait` DuckDB extension | community build matching the DuckDB pin |
| Arrow C++ | 19.0.0 (built/installed with `-DARROW_FLIGHT=ON`) |
| Arrow Java (`flight-core`, `arrow-memory-netty`) | 19.0.0 |
| Scala | 2.12.20 |
| Spark | 3.5.4 |
| `io.substrait:spark35_2.12` | 0.93.0 |
| `io.substrait:core` | 0.93.0 |

---

## File Structure

```
spark_duckdb/
├── VERSIONS.md                         # Task 1 — pinned versions, single source of truth
├── README.md                           # Task 1 — build/run instructions
├── .gitignore                          # Task 1
├── duckdb-server/                      # C++ Flight server
│   ├── CMakeLists.txt                  # Task 2 (skeleton), Task 4/5 (DuckDB)
│   ├── src/
│   │   ├── main.cpp                    # Task 2 — boots FlightServerBase
│   │   ├── plan_service.hpp            # Task 2 — FlightServerBase subclass decl
│   │   ├── plan_service.cpp            # Task 2 (fixed batch) → Task 5 (real DoGet)
│   │   ├── execute_substrait.hpp       # Task 4 — ExecuteSubstrait() decl
│   │   └── execute_substrait.cpp       # Task 4 — DuckDB C API → arrow::Table
│   └── test/
│       └── test_execute_substrait.cpp  # Task 4 — self-contained C++ unit test
├── spark-translator/                   # Scala/JVM side
│   ├── pom.xml                         # Task 3 (Flight) → Task 6 (substrait-spark)
│   └── src/
│       ├── main/scala/offload/
│       │   ├── FlightSender.scala      # Task 3 — Flight client wrapper
│       │   └── SubstraitTranslator.scala # Task 6 — LogicalPlan → proto bytes
│       └── test/scala/offload/
│           ├── FlightSenderIT.scala    # Task 3 — round-trip vs skeleton server
│           ├── SubstraitTranslatorSpec.scala # Task 6 — scan → ReadRel/LocalFiles
│           └── ScanRoundTripIT.scala   # Task 7 — end-to-end correctness vs Spark
└── docs/superpowers/                   # specs + plans (already exists)
```

**Responsibilities:**
- `execute_substrait.{hpp,cpp}` — pure function: `(duckdb_connection, plan bytes) → arrow::Table`. No networking. Independently unit-testable.
- `plan_service.{hpp,cpp}` — Flight glue only: pull bytes from `Ticket`, call `ExecuteSubstrait`, wrap result in a Flight stream.
- `SubstraitTranslator` — pure function: Spark `LogicalPlan` → Substrait proto bytes. No networking.
- `FlightSender` — Flight client glue only: send bytes, collect returned batches.

---

## Task 1: Repo scaffolding & pinned versions

**Files:**
- Create: `VERSIONS.md`
- Create: `README.md`
- Create: `.gitignore`

- [ ] **Step 1: Create `.gitignore`**

```gitignore
# C++ / CMake
duckdb-server/build/
*.o
*.so
*.dylib

# Scala / Maven
spark-translator/target/
*.class

# Data / scratch
*.parquet
*.duckdb_extension
scratch/
```

- [ ] **Step 2: Create `VERSIONS.md`**

```markdown
# Pinned versions (single source of truth)

| Component | Version | Notes |
|---|---|---|
| DuckDB | 1.4 LTS | C API (`duckdb.h` / `libduckdb`) |
| substrait DuckDB extension | community build for the DuckDB pin | `INSTALL substrait FROM community; LOAD substrait;` |
| Arrow C++ | 19.0.0 | built/installed with `-DARROW_FLIGHT=ON` |
| Arrow Java flight-core | 19.0.0 | + `arrow-memory-netty:19.0.0` at runtime |
| Scala | 2.12.20 | substrait-spark spark35 variant is Scala 2.12 only |
| Spark | 3.5.4 | matches `spark35_2.12` |
| io.substrait:spark35_2.12 | 0.93.0 | `ToSubstraitRel`, `PlanProtoConverter` |
| io.substrait:core | 0.93.0 | must match the spark variant version |

Arrow C++ and Arrow Java are released independently; both pinned to 19.0.0 for
guaranteed Flight wire interop.
```

- [ ] **Step 3: Create `README.md`**

```markdown
# spark_duckdb — Spark→Substrait→DuckDB offload POC + benchmark

Spark plans a query, we lift its optimized logical plan to Substrait, ship the
IR to a standalone C++ DuckDB Flight server, DuckDB executes it against Parquet,
and Arrow results stream back. See `docs/superpowers/specs/` for the design and
`docs/superpowers/plans/` for the implementation plan.

## Layout
- `duckdb-server/` — C++ Arrow Flight server embedding DuckDB (C API).
- `spark-translator/` — Scala Flight client + Spark→Substrait translator.

## Versions
See `VERSIONS.md`.

## Build (Phase 1)
- Server: `cd duckdb-server && cmake -B build && cmake --build build`
- Translator: `cd spark-translator && mvn test`
```

- [ ] **Step 4: Commit**

```bash
git add VERSIONS.md README.md .gitignore
git commit -m "chore: scaffold repo and pin versions"
```

---

## Task 2: C++ Flight server walking skeleton (fixed batch)

A `FlightServerBase` whose `DoGet` ignores the ticket and returns one hardcoded
single-column Arrow batch. Proves the build (Arrow + Flight) and that a client
can connect and read batches. No DuckDB yet.

**Files:**
- Create: `duckdb-server/CMakeLists.txt`
- Create: `duckdb-server/src/plan_service.hpp`
- Create: `duckdb-server/src/plan_service.cpp`
- Create: `duckdb-server/src/main.cpp`

- [ ] **Step 1: Write `duckdb-server/CMakeLists.txt`**

```cmake
cmake_minimum_required(VERSION 3.25)
project(duckdb_server CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Arrow's CMake config does NOT support COMPONENTS — use two find_package calls.
find_package(Arrow 19.0.0 REQUIRED)
find_package(ArrowFlight 19.0.0 REQUIRED)

add_executable(flight_server
  src/main.cpp
  src/plan_service.cpp)
target_include_directories(flight_server PRIVATE src)
# arrow_flight_shared transitively brings in arrow_shared.
target_link_libraries(flight_server PRIVATE ArrowFlight::arrow_flight_shared)
```

- [ ] **Step 2: Write `duckdb-server/src/plan_service.hpp`**

```cpp
#pragma once
#include <arrow/flight/server.h>
#include <memory>

namespace offload {

// Flight server. In the skeleton, DoGet returns a fixed batch and ignores the
// ticket. Later tasks make DoGet execute the Substrait plan carried in the ticket.
class PlanService : public arrow::flight::FlightServerBase {
 public:
  arrow::Status DoGet(const arrow::flight::ServerCallContext& context,
                      const arrow::flight::Ticket& request,
                      std::unique_ptr<arrow::flight::FlightDataStream>* stream) override;
};

}  // namespace offload
```

- [ ] **Step 3: Write `duckdb-server/src/plan_service.cpp` (fixed-batch version)**

```cpp
#include "plan_service.hpp"

#include <arrow/api.h>
#include <arrow/flight/server.h>

namespace offload {

namespace flight = arrow::flight;

arrow::Status PlanService::DoGet(
    const flight::ServerCallContext&, const flight::Ticket&,
    std::unique_ptr<flight::FlightDataStream>* stream) {
  // Build a fixed 1-column ("n": int64) batch: [1, 2, 3].
  arrow::Int64Builder builder;
  ARROW_RETURN_NOT_OK(builder.AppendValues({1, 2, 3}));
  std::shared_ptr<arrow::Array> arr;
  ARROW_RETURN_NOT_OK(builder.Finish(&arr));

  auto schema = arrow::schema({arrow::field("n", arrow::int64())});
  auto batch = arrow::RecordBatch::Make(schema, arr->length(), {arr});

  // Wrap in an OWNING reader so it outlives the stream.
  ARROW_ASSIGN_OR_RAISE(auto reader,
      arrow::RecordBatchReader::Make({batch}, schema));
  *stream = std::make_unique<flight::RecordBatchStream>(reader);
  return arrow::Status::OK();
}

}  // namespace offload
```

- [ ] **Step 4: Write `duckdb-server/src/main.cpp`**

```cpp
#include <arrow/flight/server.h>
#include <iostream>
#include <memory>

#include "plan_service.hpp"

int main() {
  auto loc_result = arrow::flight::Location::ForGrpcTcp("0.0.0.0", 33333);
  if (!loc_result.ok()) {
    std::cerr << loc_result.status().ToString() << std::endl;
    return 1;
  }
  arrow::flight::FlightServerOptions options(loc_result.ValueOrDie());

  auto server = std::make_unique<offload::PlanService>();
  if (auto st = server->Init(options); !st.ok()) {
    std::cerr << "Init failed: " << st.ToString() << std::endl;
    return 1;
  }
  std::cout << "flight_server listening on grpc://0.0.0.0:33333" << std::endl;
  if (auto st = server->Serve(); !st.ok()) {
    std::cerr << "Serve failed: " << st.ToString() << std::endl;
    return 1;
  }
  return 0;
}
```

- [ ] **Step 5: Build and verify it compiles + boots**

Run:
```bash
cd duckdb-server && cmake -B build && cmake --build build
```
Expected: builds `build/flight_server` with no errors.

Then:
```bash
./build/flight_server &
sleep 1
echo "listening on grpc://0.0.0.0:33333"  # confirm the server printed this line above
kill %1
```
Expected: server prints `flight_server listening on grpc://0.0.0.0:33333`.

> If `find_package(Arrow)` fails, Arrow 19.0.0 with Flight is not installed/visible. Install via your platform (conda `arrow-cpp=19`, vcpkg `arrow[flight]`, or a 19.0.0 source build with `-DARROW_FLIGHT=ON`) and set `-DCMAKE_PREFIX_PATH` accordingly. Record the working method in `README.md`.

- [ ] **Step 6: Commit**

```bash
git add duckdb-server/CMakeLists.txt duckdb-server/src/main.cpp \
        duckdb-server/src/plan_service.hpp duckdb-server/src/plan_service.cpp
git commit -m "feat(server): Flight server skeleton returning a fixed Arrow batch"
```

---

## Task 3: Scala Flight client + round-trip integration test (Milestone 1 complete)

A `FlightSender` that opens a Flight client, sends a `Ticket` of arbitrary bytes,
and collects returned batches into a row count. An integration test boots the
skeleton server as a subprocess and asserts it reads back 3 rows.

**Files:**
- Create: `spark-translator/pom.xml`
- Create: `spark-translator/src/main/scala/offload/FlightSender.scala`
- Test: `spark-translator/src/test/scala/offload/FlightSenderIT.scala`

- [ ] **Step 1: Write `spark-translator/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>
  <groupId>offload</groupId>
  <artifactId>spark-translator</artifactId>
  <version>0.1.0</version>
  <packaging>jar</packaging>

  <properties>
    <maven.compiler.source>11</maven.compiler.source>
    <maven.compiler.target>11</maven.compiler.target>
    <scala.version>2.12.20</scala.version>
    <scala.binary.version>2.12</scala.binary.version>
    <arrow.version>19.0.0</arrow.version>
  </properties>

  <dependencies>
    <dependency>
      <groupId>org.scala-lang</groupId>
      <artifactId>scala-library</artifactId>
      <version>${scala.version}</version>
    </dependency>
    <dependency>
      <groupId>org.apache.arrow</groupId>
      <artifactId>flight-core</artifactId>
      <version>${arrow.version}</version>
    </dependency>
    <dependency>
      <groupId>org.apache.arrow</groupId>
      <artifactId>arrow-memory-netty</artifactId>
      <version>${arrow.version}</version>
      <scope>runtime</scope>
    </dependency>
    <dependency>
      <groupId>org.scalatest</groupId>
      <artifactId>scalatest_${scala.binary.version}</artifactId>
      <version>3.2.19</version>
      <scope>test</scope>
    </dependency>
  </dependencies>

  <build>
    <plugins>
      <plugin>
        <groupId>net.alchim31.maven</groupId>
        <artifactId>scala-maven-plugin</artifactId>
        <version>4.9.2</version>
        <executions>
          <execution>
            <goals><goal>compile</goal><goal>testCompile</goal></goals>
          </execution>
        </executions>
        <configuration>
          <scalaVersion>${scala.version}</scalaVersion>
        </configuration>
      </plugin>
      <plugin>
        <groupId>org.scalatest</groupId>
        <artifactId>scalatest-maven-plugin</artifactId>
        <version>2.2.0</version>
        <executions>
          <execution>
            <id>test</id>
            <goals><goal>test</goal></goals>
          </execution>
        </executions>
      </plugin>
    </plugins>
  </build>
</project>
```

> Arrow Flight on JDK 11+ needs Netty to access internal APIs. If the test fails with `InaccessibleObjectException`, add `MAVEN_OPTS="--add-opens=java.base/java.nio=ALL-UNNAMED"` and record it in `README.md`.

- [ ] **Step 2: Write `spark-translator/src/main/scala/offload/FlightSender.scala`**

```scala
package offload

import org.apache.arrow.flight.{FlightClient, Location, Ticket}
import org.apache.arrow.memory.RootAllocator

/** Sends plan bytes to the DuckDB Flight server and counts the rows returned. */
object FlightSender {

  /** Returns the total number of rows across all returned record batches. */
  def sendAndCountRows(host: String, port: Int, planBytes: Array[Byte]): Long = {
    val allocator = new RootAllocator()
    val client = FlightClient.builder(allocator, Location.forGrpcInsecure(host, port)).build()
    try {
      val stream = client.getStream(new Ticket(planBytes))
      var rows = 0L
      val root = stream.getRoot
      while (stream.next()) {
        rows += root.getRowCount.toLong
      }
      stream.close()
      rows
    } finally {
      client.close()
      allocator.close()
    }
  }
}
```

- [ ] **Step 3: Write the failing integration test `FlightSenderIT.scala`**

```scala
package offload

import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Paths

class FlightSenderIT extends AnyFunSuite {

  /** Boots the C++ skeleton server, waits until the port answers, returns the Process. */
  private def startServer(): Process = {
    val exe = Paths.get("..", "duckdb-server", "build", "flight_server").toString
    val p = new ProcessBuilder(exe).inheritIO().start()
    Thread.sleep(1500) // give it time to bind; replace with a real port poll if flaky
    p
  }

  test("round-trips the fixed 3-row batch from the skeleton server") {
    val server = startServer()
    try {
      val rows = FlightSender.sendAndCountRows("127.0.0.1", 33333, Array[Byte](1, 2, 3))
      assert(rows == 3L)
    } finally {
      server.destroy()
    }
  }
}
```

- [ ] **Step 4: Run the test, expect FAIL (server not built / client not wired)**

Run (build the C++ server first if not already):
```bash
cd duckdb-server && cmake -B build && cmake --build build && cd ../spark-translator && mvn -q test
```
Expected: FAILS first time you have a wiring bug; once `FlightSender` and the server are correct it PASSES. The test is the verification gate — there is no separate "make it fail" production-code change here because `FlightSender` is written in Step 2.

- [ ] **Step 5: Run the test, expect PASS**

Run:
```bash
cd spark-translator && mvn -q test
```
Expected: `FlightSenderIT` passes — `rows == 3`. **Milestone 1 (walking skeleton) is now complete.**

- [ ] **Step 6: Commit**

```bash
git add spark-translator/pom.xml \
        spark-translator/src/main/scala/offload/FlightSender.scala \
        spark-translator/src/test/scala/offload/FlightSenderIT.scala
git commit -m "feat(client): Scala Flight client + round-trip IT against skeleton (Milestone 1)"
```

---

## Task 4: C++ `ExecuteSubstrait` — DuckDB C API → Arrow Table (proves DuckDB local_files→parquet)

A standalone function that takes Substrait plan bytes and returns an
`arrow::Table`, plus a self-contained unit test. The test generates its own
Parquet file and Substrait plan *inside DuckDB* (`COPY ... TO`, then
`get_substrait`), so it does not depend on the JVM. This isolates and proves the
make-or-break server-side path: `from_substrait` reading Parquet via `parquet_scan`.

**Files:**
- Modify: `duckdb-server/CMakeLists.txt` (add DuckDB, the test executable, CTest)
- Create: `duckdb-server/src/execute_substrait.hpp`
- Create: `duckdb-server/src/execute_substrait.cpp`
- Test: `duckdb-server/test/test_execute_substrait.cpp`

- [ ] **Step 1: Write `duckdb-server/src/execute_substrait.hpp`**

```cpp
#pragma once
#include <arrow/api.h>
#include <duckdb.h>      // DuckDB C API
#include <string>

namespace offload {

// Executes a serialized Substrait plan (raw protobuf bytes) on the given DuckDB
// connection via `SELECT * FROM from_substrait(?)` and returns the full result
// as an Arrow Table. The substrait extension must already be LOADed on `conn`.
arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    duckdb_connection conn, const std::string& plan_bytes);

}  // namespace offload
```

- [ ] **Step 2: Write `duckdb-server/src/execute_substrait.cpp`**

```cpp
#include "execute_substrait.hpp"

#include <arrow/c/bridge.h>   // arrow::ImportSchema / ImportRecordBatch
#include <vector>

namespace offload {

arrow::Result<std::shared_ptr<arrow::Table>> ExecuteSubstrait(
    duckdb_connection conn, const std::string& plan_bytes) {
  duckdb_prepared_statement stmt = nullptr;
  if (duckdb_prepare(conn, "SELECT * FROM from_substrait(?)", &stmt) != DuckDBSuccess) {
    std::string err = duckdb_prepare_error(stmt) ? duckdb_prepare_error(stmt) : "prepare failed";
    duckdb_destroy_prepare(&stmt);
    return arrow::Status::Invalid("duckdb prepare: ", err);
  }
  if (duckdb_bind_blob(stmt, 1, plan_bytes.data(), plan_bytes.size()) != DuckDBSuccess) {
    duckdb_destroy_prepare(&stmt);
    return arrow::Status::Invalid("duckdb bind_blob failed");
  }

  duckdb_arrow result = nullptr;
  if (duckdb_execute_prepared_arrow(stmt, &result) != DuckDBSuccess) {
    std::string err = duckdb_query_arrow_error(result) ? duckdb_query_arrow_error(result) : "execute failed";
    duckdb_destroy_arrow(&result);
    duckdb_destroy_prepare(&stmt);
    return arrow::Status::Invalid("duckdb execute: ", err);
  }

  // Import schema (Arrow C Data Interface — ABI stable, version-independent).
  ArrowSchema c_schema;
  if (duckdb_query_arrow_schema(result, reinterpret_cast<duckdb_arrow_schema*>(&c_schema)) != DuckDBSuccess) {
    duckdb_destroy_arrow(&result);
    duckdb_destroy_prepare(&stmt);
    return arrow::Status::Invalid("duckdb arrow_schema failed");
  }
  ARROW_ASSIGN_OR_RAISE(auto schema, arrow::ImportSchema(&c_schema));

  // Pull chunks until an empty array signals end-of-stream.
  std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
  while (true) {
    ArrowArray c_array;
    if (duckdb_query_arrow_array(result, reinterpret_cast<duckdb_arrow_array*>(&c_array)) != DuckDBSuccess) {
      duckdb_destroy_arrow(&result);
      duckdb_destroy_prepare(&stmt);
      return arrow::Status::Invalid("duckdb arrow_array failed");
    }
    if (c_array.length == 0) {           // sentinel: no more data
      if (c_array.release) c_array.release(&c_array);
      break;
    }
    ARROW_ASSIGN_OR_RAISE(auto batch, arrow::ImportRecordBatch(&c_array, schema));
    batches.push_back(batch);
  }

  duckdb_destroy_arrow(&result);
  duckdb_destroy_prepare(&stmt);
  return arrow::Table::FromRecordBatches(schema, batches);
}

}  // namespace offload
```

> Implementation note: `duckdb_query_arrow_schema`/`_array` populate DuckDB-owned
> C structs; `arrow::ImportSchema`/`ImportRecordBatch` take ownership and call the
> structs' `release` callbacks. Confirm the exact `duckdb_arrow_schema`/
> `duckdb_arrow_array` typedefs against the pinned `duckdb.h` — they are pointers
> to `ArrowSchema`/`ArrowArray`; the casts above match DuckDB 1.4's C API.

- [ ] **Step 3: Write the failing test `duckdb-server/test/test_execute_substrait.cpp`**

```cpp
// Self-contained: builds a Parquet file and a Substrait plan entirely within
// DuckDB, then runs that plan back through ExecuteSubstrait and checks the rows.
#include "execute_substrait.hpp"

#include <duckdb.h>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <string>

static std::string GetSubstraitPlan(duckdb_connection conn, const std::string& sql) {
  // get_substrait returns the plan as a BLOB; fetch it as a single-row result.
  std::string q = "SELECT get_substrait('" + sql + "')";
  duckdb_result res;
  if (duckdb_query(conn, q.c_str(), &res) != DuckDBSuccess) {
    std::cerr << "get_substrait failed: " << duckdb_result_error(&res) << std::endl;
    std::exit(2);
  }
  duckdb_blob blob = duckdb_value_blob(&res, 0, 0);
  std::string plan(static_cast<const char*>(blob.data), blob.size);
  duckdb_free(blob.data);
  duckdb_destroy_result(&res);
  return plan;
}

int main() {
  duckdb_database db;
  duckdb_connection conn;
  assert(duckdb_open(nullptr, &db) == DuckDBSuccess);
  assert(duckdb_connect(db, &conn) == DuckDBSuccess);

  // Load substrait (needs network for community install on first run).
  duckdb_result r;
  assert(duckdb_query(conn, "INSTALL substrait FROM community;", &r) == DuckDBSuccess);
  duckdb_destroy_result(&r);
  assert(duckdb_query(conn, "LOAD substrait;", &r) == DuckDBSuccess);
  duckdb_destroy_result(&r);

  // Write a 5-row Parquet file.
  const char* path = "test_scan.parquet";
  std::string copy = std::string("COPY (SELECT i AS id FROM range(5) t(i)) TO '") +
                     path + "' (FORMAT PARQUET);";
  assert(duckdb_query(conn, copy.c_str(), &r) == DuckDBSuccess);
  duckdb_destroy_result(&r);

  // Plan: scan the Parquet file. (Single quotes inside are fine for this literal path.)
  std::string plan = GetSubstraitPlan(conn,
      std::string("SELECT id FROM parquet_scan(''") + path + "'')");

  auto table_res = offload::ExecuteSubstrait(conn, plan);
  if (!table_res.ok()) {
    std::cerr << "ExecuteSubstrait failed: " << table_res.status().ToString() << std::endl;
    std::remove(path);
    return 1;
  }
  auto table = table_res.ValueOrDie();
  std::cerr << "rows=" << table->num_rows() << std::endl;

  std::remove(path);
  duckdb_disconnect(&conn);
  duckdb_close(&db);

  if (table->num_rows() != 5) {
    std::cerr << "FAIL: expected 5 rows, got " << table->num_rows() << std::endl;
    return 1;
  }
  std::cerr << "PASS" << std::endl;
  return 0;
}
```

> Note the doubled single quotes (`''...''`) around the path: the path is embedded
> in the SQL string that is itself a single-quoted argument to `get_substrait`.

- [ ] **Step 4: Update `duckdb-server/CMakeLists.txt` to add DuckDB + the test**

```cmake
cmake_minimum_required(VERSION 3.25)
project(duckdb_server CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Arrow 19.0.0 REQUIRED)
find_package(ArrowFlight 19.0.0 REQUIRED)

# DuckDB: prebuilt libduckdb (set -DDUCKDB_DIR=/path/to/libduckdb when configuring).
# That dir must contain duckdb.h and libduckdb.{so,dylib}.
if(NOT DEFINED DUCKDB_DIR)
  message(FATAL_ERROR "Set -DDUCKDB_DIR to the libduckdb dir (with duckdb.h and libduckdb.*)")
endif()
add_library(duckdb SHARED IMPORTED)
set_target_properties(duckdb PROPERTIES
  IMPORTED_LOCATION "${DUCKDB_DIR}/libduckdb.so"
  INTERFACE_INCLUDE_DIRECTORIES "${DUCKDB_DIR}")

add_library(execute_substrait STATIC src/execute_substrait.cpp)
target_include_directories(execute_substrait PUBLIC src)
target_link_libraries(execute_substrait PUBLIC Arrow::arrow_shared duckdb)

add_executable(flight_server src/main.cpp src/plan_service.cpp)
target_include_directories(flight_server PRIVATE src)
target_link_libraries(flight_server PRIVATE ArrowFlight::arrow_flight_shared execute_substrait)

enable_testing()
add_executable(test_execute_substrait test/test_execute_substrait.cpp)
target_link_libraries(test_execute_substrait PRIVATE execute_substrait Arrow::arrow_shared duckdb)
add_test(NAME execute_substrait COMMAND test_execute_substrait)
```

> On macOS use `libduckdb.dylib`. Adjust `IMPORTED_LOCATION` per platform.

- [ ] **Step 5: Build and run the test, expect PASS**

Run:
```bash
cd duckdb-server && cmake -B build -DDUCKDB_DIR=/path/to/libduckdb \
  && cmake --build build && ctest --test-dir build --output-on-failure
```
Expected: `execute_substrait` test prints `rows=5` then `PASS`; CTest reports 1/1 passed.

> If `LOAD substrait` fails offline, pre-download the matching
> `substrait.duckdb_extension` and load it by path with
> `SET allow_unsigned_extensions=true; LOAD '<path>';`. Record the method in `README.md`.

- [ ] **Step 6: Commit**

```bash
git add duckdb-server/CMakeLists.txt \
        duckdb-server/src/execute_substrait.hpp duckdb-server/src/execute_substrait.cpp \
        duckdb-server/test/test_execute_substrait.cpp
git commit -m "feat(server): ExecuteSubstrait via DuckDB C API + self-contained parquet round-trip test"
```

---

## Task 5: Wire `ExecuteSubstrait` into `DoGet`

Replace the fixed-batch `DoGet` with one that reads plan bytes from the ticket,
runs `ExecuteSubstrait`, and streams the resulting table. The server now owns a
DuckDB connection (substrait loaded once at startup).

**Files:**
- Modify: `duckdb-server/src/plan_service.hpp`
- Modify: `duckdb-server/src/plan_service.cpp`
- Modify: `duckdb-server/src/main.cpp`

- [ ] **Step 1: Update `plan_service.hpp` to hold a DuckDB connection**

```cpp
#pragma once
#include <arrow/flight/server.h>
#include <duckdb.h>
#include <memory>

namespace offload {

class PlanService : public arrow::flight::FlightServerBase {
 public:
  // conn must have the substrait extension already LOADed.
  explicit PlanService(duckdb_connection conn) : conn_(conn) {}

  arrow::Status DoGet(const arrow::flight::ServerCallContext& context,
                      const arrow::flight::Ticket& request,
                      std::unique_ptr<arrow::flight::FlightDataStream>* stream) override;

 private:
  duckdb_connection conn_;
};

}  // namespace offload
```

- [ ] **Step 2: Update `plan_service.cpp` to execute the plan in the ticket**

```cpp
#include "plan_service.hpp"

#include <arrow/api.h>
#include <arrow/flight/server.h>

#include "execute_substrait.hpp"

namespace offload {

namespace flight = arrow::flight;

arrow::Status PlanService::DoGet(
    const flight::ServerCallContext&, const flight::Ticket& request,
    std::unique_ptr<flight::FlightDataStream>* stream) {
  // request.ticket holds the raw Substrait protobuf bytes.
  ARROW_ASSIGN_OR_RAISE(auto table, ExecuteSubstrait(conn_, request.ticket));

  // Stream the table's batches. TableBatchReader is non-owning, so keep the
  // table alive by binding it into the reader via a shared_ptr capture.
  auto reader = std::make_shared<arrow::TableBatchReader>(*table);
  // Wrap so the table outlives the stream: RecordBatchStream holds the reader,
  // and we hand ownership of `table` to the reader's lifetime via a custom holder.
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
  auto owning = std::make_shared<OwningReader>(table);
  *stream = std::make_unique<flight::RecordBatchStream>(owning);
  return arrow::Status::OK();
}

}  // namespace offload
```

- [ ] **Step 3: Update `main.cpp` to open DuckDB + load substrait, pass conn to the service**

```cpp
#include <arrow/flight/server.h>
#include <duckdb.h>
#include <iostream>
#include <memory>

#include "plan_service.hpp"

static bool RunSql(duckdb_connection conn, const char* sql) {
  duckdb_result r;
  bool ok = duckdb_query(conn, sql, &r) == DuckDBSuccess;
  if (!ok) std::cerr << "SQL failed (" << sql << "): " << duckdb_result_error(&r) << std::endl;
  duckdb_destroy_result(&r);
  return ok;
}

int main() {
  duckdb_database db;
  duckdb_connection conn;
  if (duckdb_open(nullptr, &db) != DuckDBSuccess) { std::cerr << "open failed\n"; return 1; }
  if (duckdb_connect(db, &conn) != DuckDBSuccess) { std::cerr << "connect failed\n"; return 1; }
  if (!RunSql(conn, "INSTALL substrait FROM community;")) return 1;
  if (!RunSql(conn, "LOAD substrait;")) return 1;

  auto loc = arrow::flight::Location::ForGrpcTcp("0.0.0.0", 33333);
  if (!loc.ok()) { std::cerr << loc.status().ToString() << std::endl; return 1; }
  arrow::flight::FlightServerOptions options(loc.ValueOrDie());

  auto server = std::make_unique<offload::PlanService>(conn);
  if (auto st = server->Init(options); !st.ok()) { std::cerr << st.ToString() << std::endl; return 1; }
  std::cout << "flight_server listening on grpc://0.0.0.0:33333" << std::endl;
  if (auto st = server->Serve(); !st.ok()) { std::cerr << st.ToString() << std::endl; return 1; }

  duckdb_disconnect(&conn);
  duckdb_close(&db);
  return 0;
}
```

- [ ] **Step 4: Build, expect success**

Run:
```bash
cd duckdb-server && cmake --build build
```
Expected: `flight_server` builds. (Full end-to-end verification is Task 7.)

- [ ] **Step 5: Commit**

```bash
git add duckdb-server/src/plan_service.hpp duckdb-server/src/plan_service.cpp duckdb-server/src/main.cpp
git commit -m "feat(server): DoGet executes the Substrait plan from the ticket via DuckDB"
```

---

## Task 6: Scala `SubstraitTranslator` — Spark LogicalPlan → proto bytes

A pure translator plus a unit test asserting that a `spark.read.parquet(...)`
scan becomes a Substrait `ReadRel` carrying `LocalFiles` with the file path.
This proves risk #1 on the Spark side without any networking.

**Files:**
- Modify: `spark-translator/pom.xml` (add Spark + substrait-spark)
- Create: `spark-translator/src/main/scala/offload/SubstraitTranslator.scala`
- Test: `spark-translator/src/test/scala/offload/SubstraitTranslatorSpec.scala`

- [ ] **Step 1: Add dependencies to `spark-translator/pom.xml`**

Add inside `<properties>`:
```xml
    <spark.version>3.5.4</spark.version>
    <substrait.version>0.93.0</substrait.version>
```
Add inside `<dependencies>`:
```xml
    <dependency>
      <groupId>org.apache.spark</groupId>
      <artifactId>spark-sql_${scala.binary.version}</artifactId>
      <version>${spark.version}</version>
    </dependency>
    <dependency>
      <groupId>io.substrait</groupId>
      <artifactId>spark35_${scala.binary.version}</artifactId>
      <version>${substrait.version}</version>
    </dependency>
    <dependency>
      <groupId>io.substrait</groupId>
      <artifactId>core</artifactId>
      <version>${substrait.version}</version>
    </dependency>
```

- [ ] **Step 2: Write `spark-translator/src/main/scala/offload/SubstraitTranslator.scala`**

```scala
package offload

import io.substrait.plan.PlanProtoConverter
import io.substrait.spark.logical.ToSubstraitRel
import org.apache.spark.sql.Dataset

/** Converts a Spark Dataset's optimized logical plan to Substrait proto bytes. */
object SubstraitTranslator {

  /** Returns the serialized Substrait `Plan` protobuf for the given Dataset. */
  def toProtoBytes(ds: Dataset[_]): Array[Byte] = {
    val optimized = ds.queryExecution.optimizedPlan
    val substraitPlan = new ToSubstraitRel().convert(optimized) // io.substrait.plan.Plan
    val protoPlan = new PlanProtoConverter().toProto(substraitPlan) // io.substrait.proto.Plan
    protoPlan.toByteArray
  }
}
```

- [ ] **Step 3: Write the failing test `SubstraitTranslatorSpec.scala`**

```scala
package offload

import io.substrait.proto.{Plan, Rel, ReadRel}
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

class SubstraitTranslatorSpec extends AnyFunSuite {

  test("parquet scan becomes a ReadRel with LocalFiles carrying the path") {
    val spark = SparkSession.builder().master("local[1]").appName("t").getOrCreate()
    try {
      import spark.implicits._
      val dir = Files.createTempDirectory("scan").toFile
      val path = new java.io.File(dir, "data.parquet").getAbsolutePath
      Seq(1, 2, 3).toDF("id").write.mode("overwrite").parquet(path)

      val df = spark.read.parquet(path)
      val bytes = SubstraitTranslator.toProtoBytes(df)

      val plan = Plan.parseFrom(bytes)
      // Walk to the leaf rel and assert it is a ReadRel with local_files.
      val root: Rel = plan.getRelations(0).getRoot.getInput
      val readRel: ReadRel = findRead(root)
      assert(readRel.hasLocalFiles, "expected ReadRel.local_files for a parquet scan")
      val items = readRel.getLocalFiles.getItemsList
      assert(items.size() >= 1)
      assert(items.get(0).getUriFile.contains("data.parquet"),
             s"expected the parquet path, got ${items.get(0).getUriFile}")
    } finally {
      spark.stop()
    }
  }

  /** Descends single-input rels until it finds the ReadRel. */
  private def findRead(rel: Rel): ReadRel = {
    if (rel.hasRead) rel.getRead
    else if (rel.hasProject) findRead(rel.getProject.getInput)
    else if (rel.hasFilter) findRead(rel.getFilter.getInput)
    else fail(s"no ReadRel found; rel type = ${rel.getRelTypeCase}")
  }
}
```

- [ ] **Step 4: Run the test, expect PASS**

Run:
```bash
cd spark-translator && mvn -q -Dsuites=offload.SubstraitTranslatorSpec test
```
Expected: PASS — the leaf is a `ReadRel` with `local_files` whose first item's `uri_file` contains `data.parquet`.

> If the leaf is a `NamedTable` instead, `spark.read.parquet` produced a
> catalog-backed relation in this environment — re-read it as a bare path so it
> stays a `HadoopFsRelation`. If accessor names differ (`getUriFile` vs
> `getUriPath`), adjust to whichever the proto sets; the research confirms a file
> path is present under `local_files`.

- [ ] **Step 5: Commit**

```bash
git add spark-translator/pom.xml \
        spark-translator/src/main/scala/offload/SubstraitTranslator.scala \
        spark-translator/src/test/scala/offload/SubstraitTranslatorSpec.scala
git commit -m "feat(translator): Spark LogicalPlan -> Substrait proto bytes; assert parquet scan -> local_files"
```

---

## Task 7: End-to-end scan round-trip correctness test (Milestone 2 complete)

Translate a real Spark parquet scan, send it to the running server, and assert
the row count returned by DuckDB equals Spark's own count. This is the headline
Milestone-2 result.

**Files:**
- Test: `spark-translator/src/test/scala/offload/ScanRoundTripIT.scala`

- [ ] **Step 1: Write the failing end-to-end test `ScanRoundTripIT.scala`**

```scala
package offload

import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Paths}

class ScanRoundTripIT extends AnyFunSuite {

  private def startServer(): Process = {
    val exe = Paths.get("..", "duckdb-server", "build", "flight_server").toString
    val p = new ProcessBuilder(exe).inheritIO().start()
    Thread.sleep(2500) // server installs/loads substrait on boot
    p
  }

  test("DuckDB row count over Flight equals Spark's count for a parquet scan") {
    val server = startServer()
    val spark = SparkSession.builder().master("local[1]").appName("e2e").getOrCreate()
    try {
      import spark.implicits._
      // Shared filesystem: absolute path the server can also open.
      val dir = Files.createTempDirectory("e2e").toFile
      val path = new java.io.File(dir, "data.parquet").getAbsolutePath
      (1 to 17).toDF("id").write.mode("overwrite").parquet(path)

      val df = spark.read.parquet(path)
      val sparkCount = df.count()

      val bytes = SubstraitTranslator.toProtoBytes(df)
      val duckCount = FlightSender.sendAndCountRows("127.0.0.1", 33333, bytes)

      assert(duckCount == sparkCount, s"duck=$duckCount spark=$sparkCount")
    } finally {
      spark.stop()
      server.destroy()
    }
  }
}
```

- [ ] **Step 2: Build the server, then run the test**

Run:
```bash
cd duckdb-server && cmake --build build \
  && cd ../spark-translator && mvn -q -Dsuites=offload.ScanRoundTripIT test
```
Expected first run: may FAIL if Spark writes a *directory* of part-files and the
plan enumerates multiple `local_files` items, or if a path is relative. Fixes:
ensure the parquet path is absolute (it is), and confirm the server opens the
same path. The success criterion is `duckCount == sparkCount`.

- [ ] **Step 3: Run the test, expect PASS**

Run:
```bash
cd spark-translator && mvn -q -Dsuites=offload.ScanRoundTripIT test
```
Expected: PASS — `duckCount == 17 == sparkCount`. **Milestone 2 (scan round-trip) is now complete.** The full Spark→Substrait→DuckDB→Arrow path works for a scan.

- [ ] **Step 4: Commit**

```bash
git add spark-translator/src/test/scala/offload/ScanRoundTripIT.scala
git commit -m "test(e2e): scan round-trip — DuckDB row count matches Spark (Milestone 2)"
```

- [ ] **Step 5: Update README with the verified build/run recipe**

Record the exact, working commands discovered during Tasks 2–7 (Arrow install
method, `DUCKDB_DIR`, any `--add-opens` JVM flag, offline-extension fallback) in
`README.md`, then:
```bash
git add README.md && git commit -m "docs: record verified Phase 1 build/run recipe"
```

---

## Phase 1 Done — what we'll know

- Walking skeleton works (Flight client ↔ C++ server).
- The make-or-break risk is resolved both ways: `substrait-spark` emits
  `local_files` for a parquet scan, and DuckDB's consumer reads it via
  `parquet_scan`.
- A correctness harness pattern (compare DuckDB result to Spark) exists.

**Then plan Phase 2 (Milestones 3–5):** filter/project/aggregate/join queries,
TPC-H SF1 data generation, the benchmark harness (timings + translate/transport/
execute breakdown), and the coverage table. Their detail depends on the
coverage behavior observed here.
