# Spark→Substrait→DuckDB Offload — Phase 2 Implementation Plan (Milestone 3 + M4/M5 outline)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Extend the proven scan round-trip to filter/project/aggregate/join queries, with value-level correctness checks (DuckDB result equals Spark result), establishing a reusable offload-vs-Spark test harness.

**Architecture:** Reuse the Phase 1 pipeline (Spark optimized logical plan → `substrait-spark` → Arrow Flight → DuckDB `from_substrait` → Arrow back). Phase 2 adds (a) a `FlightSender` method that collects actual rows, (b) a shared ScalaTest harness that boots the server once and compares offloaded results against Spark as sorted row-multisets, and (c) one operator round-trip per Substrait operator class.

**Tech Stack:** Unchanged from Phase 1 — see `VERSIONS.md`. DuckDB **1.2.2** (C API), substrait community ext for 1.2.2, Arrow C++ 24 server / Arrow Java 19 client, Scala 2.12.20 / Spark 3.5.4 under Temurin 17, `io.substrait:spark35_2.12:0.93.0`.

**The Phase 2 risk:** Filters/aggregates/joins emit Substrait **function references** (extension URIs + signatures like `gt:any_any`, `sum:i32`). DuckDB 1.2.2's substrait consumer must map these from substrait-spark 0.93.0 plans. Task 2 (filter+project) is the canary — it's the first plan with a function reference. If a specific function fails to map, that's recorded as a coverage gap (all-or-nothing per query), not a plan failure.

**Scope note:** This plan details Milestone 3 (Tasks 1–4). Milestones 4–5 (TPC-H data + benchmark harness + report) are outlined at the end and planned in detail once M3 reveals real operator/function coverage.

---

## File Structure

```
spark-translator/
├── src/main/scala/offload/
│   ├── FlightSender.scala          # MODIFY — add sendAndCollectRows (returns actual data)
│   └── SubstraitTranslator.scala   # unchanged
└── src/test/scala/offload/
    ├── RoundTripSupport.scala      # CREATE — server lifecycle + Spark-vs-DuckDB comparison
    ├── ScanRoundTripIT.scala       # MODIFY — use the harness, assert values (not just count)
    ├── FilterProjectIT.scala       # CREATE — filter + project round-trip
    ├── AggregateIT.scala           # CREATE — group-by aggregate round-trip
    └── JoinIT.scala                # CREATE — inner join round-trip
```

**Responsibilities:**
- `FlightSender.sendAndCollectRows` — Flight client glue: send plan bytes, materialize every returned batch into `List[List[String]]` (one inner list per row, cells stringified). No comparison logic.
- `RoundTripSupport` — a ScalaTest trait: boots `flight_server` in `beforeAll`, kills it in `afterAll`, and provides `assertOffloadMatchesSpark(df)` which compares sorted row-multisets. The single place that knows how to canonicalize rows.
- Operator specs — each writes its own Parquet input(s), builds one DataFrame, and calls `assertOffloadMatchesSpark`.

**Why stringify + sort:** query results are unordered and the two engines differ in exact numeric types (Spark `int` vs DuckDB `INTEGER`, Spark `sum`→`long` vs DuckDB→`HUGEINT`). Comparing `toString` of each cell, with rows sorted into a canonical order, is robust for the integer/string test data used here. (Float/decimal formatting differences are deferred to M4, where TPC-H forces the issue.)

---

## Task 1: Value-level harness (collect rows + Spark comparison)

Add row collection to `FlightSender`, create the shared harness, and upgrade the existing scan test to assert values. Establishes the comparison machinery before adding operators.

**Files:**
- Modify: `spark-translator/src/main/scala/offload/FlightSender.scala`
- Create: `spark-translator/src/test/scala/offload/RoundTripSupport.scala`
- Modify: `spark-translator/src/test/scala/offload/ScanRoundTripIT.scala`

- [ ] **Step 1: Add `sendAndCollectRows` to `FlightSender.scala`**

Append this method inside the `FlightSender` object (keep `sendAndCountRows`):

```scala
  /**
   * Sends plan bytes and returns every result row as a list of stringified cells
   * (column order matches the plan's output schema).
   */
  def sendAndCollectRows(host: String, port: Int, planBytes: Array[Byte]): List[List[String]] = {
    import scala.collection.JavaConverters._
    val allocator = new RootAllocator()
    val client = FlightClient.builder(allocator, Location.forGrpcInsecure(host, port)).build()
    try {
      val stream = client.getStream(new Ticket(planBytes))
      val root = stream.getRoot
      val out = scala.collection.mutable.ListBuffer.empty[List[String]]
      while (stream.next()) {
        val vectors = root.getFieldVectors.asScala.toList
        val n = root.getRowCount
        var r = 0
        while (r < n) {
          out += vectors.map { v =>
            val o = v.getObject(r)
            if (o == null) "∅" else o.toString
          }
          r += 1
        }
      }
      stream.close()
      out.toList
    } finally {
      client.close()
      allocator.close()
    }
  }
```

- [ ] **Step 2: Create `RoundTripSupport.scala`**

```scala
package offload

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.{BeforeAndAfterAll, Suite}

import java.nio.file.Paths

/**
 * Boots the DuckDB Flight server once per suite and provides a Spark-vs-DuckDB
 * value comparison. Suites run sequentially (scalatest default), so the fixed
 * port 33333 is safe.
 */
trait RoundTripSupport extends BeforeAndAfterAll { this: Suite =>
  protected val host = "127.0.0.1"
  protected val port = 33333
  private var server: Process = _
  protected var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    val exe = Paths.get("..", "duckdb-server", "build", "flight_server").toAbsolutePath.toString
    server = new ProcessBuilder(exe).inheritIO().start()
    Thread.sleep(3000) // server installs/loads substrait on boot
    spark = SparkSession.builder().master("local[1]").appName(suiteName).getOrCreate()
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
    } finally {
      if (server != null) server.destroy()
      super.afterAll()
    }
  }

  /** Canonical, order-independent comparison of the offloaded result vs Spark. */
  protected def assertOffloadMatchesSpark(df: DataFrame): Unit = {
    val sparkRows: List[List[String]] =
      df.collect().toList.map { row =>
        (0 until row.size).map { i =>
          val o = row.get(i)
          if (o == null) "∅" else o.toString
        }.toList
      }
    val bytes = SubstraitTranslator.toProtoBytes(df)
    val duckRows = FlightSender.sendAndCollectRows(host, port, bytes)

    val sortKey = (r: List[String]) => r.mkString("")
    val sparkSorted = sparkRows.sortBy(sortKey)
    val duckSorted = duckRows.sortBy(sortKey)
    assert(duckSorted == sparkSorted,
      s"offload mismatch\n  spark=${sparkSorted.take(20)}\n  duck =${duckSorted.take(20)}")
  }
}
```

- [ ] **Step 3: Rewrite `ScanRoundTripIT.scala` to use the harness and assert values**

```scala
package offload

import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

class ScanRoundTripIT extends AnyFunSuite with RoundTripSupport {

  test("parquet scan: offloaded rows equal Spark rows") {
    val dir = Files.createTempDirectory("e2e").toFile
    val path = new java.io.File(dir, "data.parquet").getAbsolutePath
    import spark.implicits._
    (1 to 17).toDF("id").write.mode("overwrite").parquet(path)

    val df = spark.read.parquet(path)
    assertOffloadMatchesSpark(df)
  }
}
```

- [ ] **Step 4: Run the scan suite, expect PASS**

Run:
```bash
cd duckdb-server && cmake --build build && cd ../spark-translator \
  && JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem" PATH="$JAVA_HOME/bin:$PATH" \
     mvn -q -B -Dsuites=offload.ScanRoundTripIT test
```
Expected: PASS — the 17 scanned rows match Spark value-for-value (not just count).

- [ ] **Step 5: Commit**

```bash
git add spark-translator/src/main/scala/offload/FlightSender.scala \
        spark-translator/src/test/scala/offload/RoundTripSupport.scala \
        spark-translator/src/test/scala/offload/ScanRoundTripIT.scala
git commit -m "feat(test): value-level offload-vs-Spark harness; scan asserts values"
```

---

## Task 2: Filter + project round-trip (function-reference canary)

First plan carrying a Substrait function reference (`>`). Proves whether substrait-spark 0.93.0 function extensions map into DuckDB 1.2.2.

**Files:**
- Create: `spark-translator/src/test/scala/offload/FilterProjectIT.scala`

- [ ] **Step 1: Write the failing test `FilterProjectIT.scala`**

```scala
package offload

import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

class FilterProjectIT extends AnyFunSuite with RoundTripSupport {

  test("filter + project: offloaded rows equal Spark rows") {
    val dir = Files.createTempDirectory("filter").toFile
    val path = new java.io.File(dir, "data.parquet").getAbsolutePath
    import spark.implicits._
    (1 to 20).map(i => (i, s"name_$i")).toDF("id", "name")
      .write.mode("overwrite").parquet(path)

    val df = spark.read.parquet(path)
      .filter($"id" > 12)
      .select($"id")
    assertOffloadMatchesSpark(df)
  }
}
```

- [ ] **Step 2: Run, observe result**

Run:
```bash
cd spark-translator && JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem" PATH="$JAVA_HOME/bin:$PATH" \
  mvn -q -B -Dsuites=offload.FilterProjectIT test
```
Expected: PASS (rows with id 13..20).

If it FAILS with a DuckDB error like `Unsupported function` or `Could not find function` in the server output, that is the version-gap function-mapping risk materializing. Record the exact function name/signature from the server stderr in `docs/superpowers/coverage.md` (create it: a markdown table of `query | offloaded? | error`). Then mark this operator as a known gap and continue — do NOT block the phase on it.

- [ ] **Step 3: Commit**

```bash
mkdir -p docs/superpowers   # coverage.md only if Step 2 produced a gap
git add spark-translator/src/test/scala/offload/FilterProjectIT.scala docs/superpowers/coverage.md 2>/dev/null || \
  git add spark-translator/src/test/scala/offload/FilterProjectIT.scala
git commit -m "test(e2e): filter+project round-trip (first function reference)"
```

---

## Task 3: Aggregate round-trip

Group-by with `sum` and `count` — exercises Substrait `AggregateRel` and aggregate function references.

**Files:**
- Create: `spark-translator/src/test/scala/offload/AggregateIT.scala`

- [ ] **Step 1: Write the failing test `AggregateIT.scala`**

```scala
package offload

import org.apache.spark.sql.functions.{count, sum}
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

class AggregateIT extends AnyFunSuite with RoundTripSupport {

  test("group-by aggregate: offloaded rows equal Spark rows") {
    val dir = Files.createTempDirectory("agg").toFile
    val path = new java.io.File(dir, "data.parquet").getAbsolutePath
    import spark.implicits._
    (1 to 30).map(i => (i % 3, i)).toDF("k", "v")
      .write.mode("overwrite").parquet(path)

    val df = spark.read.parquet(path)
      .groupBy($"k")
      .agg(sum($"v").as("sum_v"), count($"v").as("cnt"))
      .select($"k", $"sum_v", $"cnt")
    assertOffloadMatchesSpark(df)
  }
}
```

- [ ] **Step 2: Run, observe result**

Run:
```bash
cd spark-translator && JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem" PATH="$JAVA_HOME/bin:$PATH" \
  mvn -q -B -Dsuites=offload.AggregateIT test
```
Expected: PASS — three groups (k=0,1,2) with matching sums/counts. If a function fails to map, record it in `docs/superpowers/coverage.md` and continue (same policy as Task 2).

- [ ] **Step 3: Commit**

```bash
git add spark-translator/src/test/scala/offload/AggregateIT.scala
git commit -m "test(e2e): group-by aggregate round-trip"
```

---

## Task 4: Inner join round-trip

Two Parquet inputs joined on a key — exercises Substrait `JoinRel` and multiple `local_files` scans in one plan.

**Files:**
- Create: `spark-translator/src/test/scala/offload/JoinIT.scala`

- [ ] **Step 1: Write the failing test `JoinIT.scala`**

```scala
package offload

import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

class JoinIT extends AnyFunSuite with RoundTripSupport {

  test("inner join: offloaded rows equal Spark rows") {
    val dir = Files.createTempDirectory("join").toFile
    val leftPath = new java.io.File(dir, "left.parquet").getAbsolutePath
    val rightPath = new java.io.File(dir, "right.parquet").getAbsolutePath
    import spark.implicits._
    (1 to 10).map(i => (i, s"L$i")).toDF("id", "lval")
      .write.mode("overwrite").parquet(leftPath)
    (1 to 10).filter(_ % 2 == 0).map(i => (i, s"R$i")).toDF("id", "rval")
      .write.mode("overwrite").parquet(rightPath)

    val left = spark.read.parquet(leftPath)
    val right = spark.read.parquet(rightPath)
    val df = left.join(right, Seq("id"), "inner").select($"id", $"lval", $"rval")
    assertOffloadMatchesSpark(df)
  }
}
```

- [ ] **Step 2: Run, observe result**

Run:
```bash
cd spark-translator && JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem" PATH="$JAVA_HOME/bin:$PATH" \
  mvn -q -B -Dsuites=offload.JoinIT test
```
Expected: PASS — 5 joined rows (even ids 2,4,6,8,10). On a mapping failure, record in `docs/superpowers/coverage.md` and continue.

- [ ] **Step 3: Run the full suite, expect all green (or documented gaps)**

Run:
```bash
cd duckdb-server && ctest --test-dir build --output-on-failure && cd ../spark-translator \
  && JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem" PATH="$JAVA_HOME/bin:$PATH" mvn -q -B test
```
Expected: C++ 1/1 pass; Scala — scan/filter/aggregate/join suites pass, except any operator explicitly recorded as a coverage gap.

- [ ] **Step 4: Commit**

```bash
git add spark-translator/src/test/scala/offload/JoinIT.scala
git commit -m "test(e2e): inner join round-trip (Milestone 3 complete)"
```

---

## Milestone 3 Done — what we'll know

- Whether substrait-spark 0.93.0 function references (comparison, aggregate) map into DuckDB 1.2.2, and which (if any) don't — captured in `docs/superpowers/coverage.md`.
- A reusable value-level offload-vs-Spark harness.
- The operator set that round-trips correctly, which determines viable TPC-H queries.

## Milestones 4–5 — outline (planned in detail after M3)

**M4 — TPC-H + benchmark harness.** Generate TPC-H SF1 as Parquet (DuckDB's `tpch` extension: `INSTALL tpch; LOAD tpch; CALL dbgen(sf=1); COPY each table TO parquet`). Express the chosen queries (start with Q6 — pure scan+filter+aggregate, most likely to offload; then Q1, Q3) as Spark DataFrames/SQL over the Parquet tables. Build a harness that, per query, records: native-Spark wall time, offload wall time, a translate/transport/execute breakdown, and an offloaded?/error column. Output a results table. *Detail depends on which operators/functions M3 shows as viable, and on resolving float/decimal stringification for value checks (or switching to tolerance-based numeric comparison).*

**M5 — report.** Summarize timings + breakdown + the coverage table into a short write-up (the project's "C" research goal).

*Why outlined, not detailed:* TPC-H query coverage is a direct function of M3's operator/function results; specifying Q1/Q3 DataFrames and value comparisons before knowing what maps would be guesswork.
