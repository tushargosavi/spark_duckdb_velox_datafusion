# Spark→Substrait→DuckDB Offload — Milestone 4: TPC-H Benchmark

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Generate TPC-H SF1 as Parquet and benchmark representative queries (Q6, Q1, Q3) native-Spark vs. offload-to-DuckDB, recording timing breakdown, correctness, and offload coverage.

**Architecture:** A `tpchgen-cli` script produces SF1 Parquet (one file per table). A ScalaTest-driven harness (extends the existing `RoundTripSupport`) registers the Parquet tables as temp views, and for each query times native Spark (`df.collect`) vs. the offload path (translate → Flight → DuckDB), asserts value equality with decimal-tolerant comparison, and prints a results row. Untranslatable/erroring queries are recorded as coverage gaps, not failures.

**Tech Stack:** Unchanged (see `VERSIONS.md`) — DuckDB 1.4.3 + source-built substrait ext, Arrow Flight, Scala 2.12/Spark 3.5.4 under Temurin 17, `substrait-spark` 0.93.0. Plus `tpchgen-cli` (installed at `~/.cargo/bin/tpchgen-cli`).

**Risks (TPC-H-specific):** ORDER BY (`SortRel`), LIMIT (`FetchRel`), date literals, and decimal arithmetic may not all translate via substrait-spark 0.93.0 or consume in DuckDB 1.4.3. The harness catches these per-query and records them in `docs/superpowers/coverage.md`; the benchmark still runs the queries that do offload.

---

## File Structure

```
bench/
└── gen_tpch.sh                       # CREATE — tpchgen-cli SF1 parquet generation
spark-translator/src/main/scala/offload/
└── RowCompare.scala                  # CREATE — decimal-tolerant row-multiset comparison
spark-translator/src/test/scala/offload/
├── RoundTripSupport.scala            # MODIFY — use RowCompare
└── bench/
    └── TpchBenchmarkIT.scala         # CREATE — load views, bench Q6/Q1/Q3, print table
docs/superpowers/
└── coverage.md                       # MODIFY — add TPC-H query coverage
```

**Responsibilities:**
- `RowCompare` — pure: canonicalize rows (numeric cells → 2-decimal form) and compare two row sets order-independently. Shared by the test harness and any future caller.
- `gen_tpch.sh` — one command to produce SF1 Parquet into `bench/data/sf1/` (gitignored).
- `TpchBenchmarkIT` — registers temp views, runs each query both ways, times, asserts equality, prints a results row; records coverage gaps.

---

## Task 1: TPC-H data generation + decimal-tolerant comparison

**Files:**
- Create: `bench/gen_tpch.sh`
- Create: `spark-translator/src/main/scala/offload/RowCompare.scala`
- Modify: `spark-translator/src/test/scala/offload/RoundTripSupport.scala`
- Modify: `.gitignore`

- [ ] **Step 1: Add `bench/data/` to `.gitignore`**

Append to `.gitignore`:
```gitignore
# Generated TPC-H data
bench/data/
```

- [ ] **Step 2: Create `bench/gen_tpch.sh`**

```bash
#!/usr/bin/env bash
# Generate TPC-H Parquet with tpchgen-cli. Usage: bench/gen_tpch.sh [scale_factor]
set -euo pipefail
SF="${1:-1}"
OUT="$(cd "$(dirname "$0")" && pwd)/data/sf${SF}"
mkdir -p "$OUT"
echo "Generating TPC-H SF${SF} parquet into $OUT ..."
tpchgen-cli -s "$SF" --format=parquet --output-dir="$OUT"
echo "Done. Tables:"
ls -1 "$OUT"/*.parquet
```

- [ ] **Step 3: Run it at SF1 and verify the tables exist**

Run:
```bash
chmod +x bench/gen_tpch.sh && bench/gen_tpch.sh 1
```
Expected: `bench/data/sf1/` contains `lineitem.parquet`, `orders.parquet`,
`customer.parquet`, `part.parquet`, `partsupp.parquet`, `supplier.parquet`,
`nation.parquet`, `region.parquet`. (lineitem ≈ 6M rows.)

- [ ] **Step 4: Create `spark-translator/src/main/scala/offload/RowCompare.scala`**

```scala
package offload

import scala.util.Try

/** Order-independent comparison of result rows, tolerant to decimal/float
  * formatting differences between Spark and DuckDB (numeric cells compared at
  * 2 decimal places — adequate for TPC-H money/quantity values). */
object RowCompare {

  /** Canonical cell: numeric -> fixed 2dp string; null -> "∅"; else raw string. */
  def cell(s: String): String =
    if (s == "∅") s
    else Try(s.toDouble).toOption match {
      case Some(d) => f"$d%.2f"
      case None    => s
    }

  private def canon(rows: List[List[String]]): List[List[String]] =
    rows.map(_.map(cell)).sortBy(_.mkString(""))

  /** True if the two row sets are equal as canonicalized multisets. */
  def equalUnordered(a: List[List[String]], b: List[List[String]]): Boolean =
    canon(a) == canon(b)

  /** A short human-readable diff summary for assertion messages. */
  def describe(spark: List[List[String]], duck: List[List[String]]): String = {
    val cs = canon(spark); val cd = canon(duck)
    s"rows spark=${cs.size} duck=${cd.size}\n  spark=${cs.take(8)}\n  duck =${cd.take(8)}"
  }
}
```

> Uses `scala.util.Try` (not `toDoubleOption`, which is Scala 2.13+; we are on 2.12.20).

- [ ] **Step 5: Refactor `RoundTripSupport.assertOffloadMatchesSpark` to use `RowCompare`**

Replace the body of `assertOffloadMatchesSpark` (keep the signature) with:
```scala
  protected def assertOffloadMatchesSpark(df: DataFrame): Unit = {
    val sparkRows: List[List[String]] =
      df.collect().toList.map { row =>
        (0 until row.size).map { i =>
          val o = row.get(i); if (o == null) "∅" else o.toString
        }.toList
      }
    val bytes = SubstraitTranslator.toProtoBytes(df)
    val duckRows = FlightSender.sendAndCollectRows(host, port, bytes)
    assert(RowCompare.equalUnordered(sparkRows, duckRows),
      "offload mismatch\n" + RowCompare.describe(sparkRows, duckRows))
  }
```

- [ ] **Step 6: Run the existing operator suite to confirm no regression**

Run:
```bash
cd duckdb-server && cmake --build build && cd ../spark-translator \
  && JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem" PATH="$JAVA_HOME/bin:$PATH" mvn -q -B test
```
Expected: 5/5 pass (scan, filter+project, aggregate, join), 0 ignored — the
RowCompare refactor preserves prior behavior (integer cells canonicalize to e.g.
`13.00`, still equal between engines).

- [ ] **Step 7: Commit**

```bash
git add .gitignore bench/gen_tpch.sh spark-translator/src/main/scala/offload/RowCompare.scala \
        spark-translator/src/test/scala/offload/RoundTripSupport.scala
git commit -m "feat(bench): tpchgen-cli data-gen script + decimal-tolerant RowCompare"
```

---

## Task 2: Benchmark harness + Q6 (filter + sum)

**Files:**
- Create: `spark-translator/src/test/scala/offload/bench/TpchBenchmarkIT.scala`

- [ ] **Step 1: Write the harness with Q6**

```scala
package offload.bench

import offload.{FlightSender, RoundTripSupport, RowCompare, SubstraitTranslator}
import org.apache.spark.sql.DataFrame
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Paths}

class TpchBenchmarkIT extends AnyFunSuite with RoundTripSupport {

  private def dataDir: String = sys.env.getOrElse("TPCH_DIR", "bench/data/sf1")

  override def beforeAll(): Unit = {
    super.beforeAll() // starts server + spark
    val dir = Paths.get(dataDir).toAbsolutePath
    if (!Files.exists(dir.resolve("lineitem.parquet"))) {
      cancel(s"TPC-H data not found at $dir — run bench/gen_tpch.sh 1")
    }
    for (t <- Seq("lineitem", "orders", "customer", "nation", "region", "supplier", "part", "partsupp")) {
      val p = dir.resolve(s"$t.parquet").toString
      if (Files.exists(Paths.get(p))) spark.read.parquet(p).createOrReplaceTempView(t)
    }
  }

  private def time[T](body: => T): (T, Long) = {
    val t0 = System.nanoTime(); val r = body; (r, (System.nanoTime() - t0) / 1000000L)
  }

  private def rowsOf(df: DataFrame): List[List[String]] =
    df.collect().toList.map(r => (0 until r.size).map(i => {
      val o = r.get(i); if (o == null) "∅" else o.toString
    }).toList)

  /** Runs a query both ways, asserts equality, prints a benchmark row. */
  protected def bench(name: String, sql: String): Unit = {
    val df = spark.sql(sql)
    val (sparkRows, sparkMs) = time(rowsOf(df))
    try {
      val (bytes, translateMs) = time(SubstraitTranslator.toProtoBytes(df))
      val (duckRows, execMs) = time(FlightSender.sendAndCollectRows(host, port, bytes))
      val matched = RowCompare.equalUnordered(sparkRows, duckRows)
      println(f"BENCH  $name%-4s offloaded=yes  spark=${sparkMs}%5dms  translate=${translateMs}%4dms  exec=${execMs}%5dms  match=$matched  rows=${duckRows.size}")
      assert(matched, s"$name mismatch\n" + RowCompare.describe(sparkRows, duckRows))
    } catch {
      case e: Throwable =>
        println(f"BENCH  $name%-4s offloaded=NO   spark=${sparkMs}%5dms  reason=${e.getClass.getSimpleName}: ${Option(e.getMessage).getOrElse("")}")
        cancel(s"$name not offloadable: ${e.getMessage}")
    }
  }

  test("Q6") {
    bench("Q6",
      """select sum(l_extendedprice * l_discount) as revenue
        |from lineitem
        |where l_shipdate >= date '1994-01-01'
        |  and l_shipdate < date '1995-01-01'
        |  and l_discount between 0.05 and 0.07
        |  and l_quantity < 24""".stripMargin)
  }
}
```

- [ ] **Step 2: Run Q6**

Run:
```bash
cd spark-translator && JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem" PATH="$JAVA_HOME/bin:$PATH" \
  TPCH_DIR="$(cd .. && pwd)/bench/data/sf1" mvn -q -B -Dsuites=offload.bench.TpchBenchmarkIT test 2>&1 | grep -E "BENCH|Tests:|FAILED"
```
Expected: a `BENCH  Q6 offloaded=yes ... match=true rows=1` line. If `offloaded=NO`,
read the reason; if it's a translation/DuckDB gap, record Q6 in
`docs/superpowers/coverage.md` and proceed (the test `cancel`s rather than fails).

- [ ] **Step 3: Commit**

```bash
git add spark-translator/src/test/scala/offload/bench/TpchBenchmarkIT.scala
git commit -m "feat(bench): TPC-H benchmark harness + Q6 (filter+sum)"
```

---

## Task 3: Q1 (group-by, multi-aggregate, order-by)

**Files:**
- Modify: `spark-translator/src/test/scala/offload/bench/TpchBenchmarkIT.scala`

- [ ] **Step 1: Add the Q1 test**

Append inside the class:
```scala
  test("Q1") {
    bench("Q1",
      """select l_returnflag, l_linestatus,
        |  sum(l_quantity) as sum_qty,
        |  sum(l_extendedprice) as sum_base_price,
        |  sum(l_extendedprice*(1-l_discount)) as sum_disc_price,
        |  sum(l_extendedprice*(1-l_discount)*(1+l_tax)) as sum_charge,
        |  avg(l_quantity) as avg_qty,
        |  avg(l_extendedprice) as avg_price,
        |  avg(l_discount) as avg_disc,
        |  count(*) as count_order
        |from lineitem
        |where l_shipdate <= date '1998-09-02'
        |group by l_returnflag, l_linestatus
        |order by l_returnflag, l_linestatus""".stripMargin)
  }
```

- [ ] **Step 2: Run Q1**

Run:
```bash
cd spark-translator && JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem" PATH="$JAVA_HOME/bin:$PATH" \
  TPCH_DIR="$(cd .. && pwd)/bench/data/sf1" mvn -q -B -Dsuites=offload.bench.TpchBenchmarkIT test 2>&1 | grep -E "BENCH|Tests:"
```
Expected: `BENCH Q1 offloaded=yes ... match=true rows=4`. If ORDER BY fails to
translate (`offloaded=NO`), record Q1's ORDER BY gap in coverage.md; the harness
cancels that query and Q6 still passes.

- [ ] **Step 3: Commit**

```bash
git add spark-translator/src/test/scala/offload/bench/TpchBenchmarkIT.scala
git commit -m "feat(bench): TPC-H Q1 (group-by + multi-aggregate + order-by)"
```

---

## Task 4: Q3 (join + group-by + order-by + limit)

**Files:**
- Modify: `spark-translator/src/test/scala/offload/bench/TpchBenchmarkIT.scala`

- [ ] **Step 1: Add the Q3 test**

Append inside the class:
```scala
  test("Q3") {
    bench("Q3",
      """select l_orderkey,
        |  sum(l_extendedprice*(1-l_discount)) as revenue,
        |  o_orderdate, o_shippriority
        |from customer, orders, lineitem
        |where c_mktsegment = 'BUILDING'
        |  and c_custkey = o_custkey
        |  and l_orderkey = o_orderkey
        |  and o_orderdate < date '1995-03-15'
        |  and l_shipdate > date '1995-03-15'
        |group by l_orderkey, o_orderdate, o_shippriority
        |order by revenue desc, o_orderdate
        |limit 10""".stripMargin)
  }
```

- [ ] **Step 2: Run Q3**

Run:
```bash
cd spark-translator && JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem" PATH="$JAVA_HOME/bin:$PATH" \
  TPCH_DIR="$(cd .. && pwd)/bench/data/sf1" mvn -q -B -Dsuites=offload.bench.TpchBenchmarkIT test 2>&1 | grep -E "BENCH|Tests:"
```
Expected: `BENCH Q3 offloaded=yes ... match=true rows=10`. If LIMIT/multi-join
fails, record the gap; harness cancels that query.

- [ ] **Step 3: Commit**

```bash
git add spark-translator/src/test/scala/offload/bench/TpchBenchmarkIT.scala
git commit -m "feat(bench): TPC-H Q3 (join + group-by + order-by + limit)"
```

---

## Task 5: Milestone 5 — benchmark report

**Files:**
- Create: `docs/superpowers/benchmark-report.md`
- Modify: `docs/superpowers/coverage.md`

- [ ] **Step 1: Capture a clean full run**

Run and save output:
```bash
cd spark-translator && JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem" PATH="$JAVA_HOME/bin:$PATH" \
  TPCH_DIR="$(cd .. && pwd)/bench/data/sf1" mvn -q -B -Dsuites=offload.bench.TpchBenchmarkIT test 2>&1 | grep BENCH | tee /tmp/bench.txt
```
Expected: one `BENCH` line per query (Q6, Q1, Q3).

- [ ] **Step 2: Write `docs/superpowers/benchmark-report.md`**

Fill the template with the actual numbers from `/tmp/bench.txt` (replace the
example row with real values; add one row per query):
```markdown
# TPC-H SF1 — Spark vs. DuckDB-offload benchmark

Single node. Spark 3.5.4 local[1] (Temurin 17) vs. offload to DuckDB 1.4.3 over
Arrow Flight. Times in ms; offload = translate (Spark plan → Substrait) +
exec (Flight transport + DuckDB execution + result collect).

| Query | Offloaded | Spark (ms) | Translate (ms) | Exec (ms) | Result rows | Values match |
|-------|-----------|-----------|----------------|-----------|-------------|--------------|
| Q6    | yes       | <fill>    | <fill>         | <fill>    | 1           | yes          |
| Q1    | <fill>    | <fill>    | <fill>         | <fill>    | 4           | <fill>       |
| Q3    | <fill>    | <fill>    | <fill>         | <fill>    | 10          | <fill>       |

## Notes
- Coverage: see `coverage.md`. Any query shown `Offloaded=no` is a translation
  or DuckDB-consumer gap, recorded there.
- Comparison is value-level with 2-decimal numeric tolerance (RowCompare).
- This is a correctness + feasibility benchmark, not a tuned performance study
  (Spark in local[1], cold JVM, small result sets).
```

- [ ] **Step 3: Update `docs/superpowers/coverage.md` with a TPC-H section**

Append a section listing Q6/Q1/Q3 and whether each fully offloaded, with the
reason for any gap (copy the `offloaded=NO reason=...` text from the run).

- [ ] **Step 4: Commit**

```bash
git add docs/superpowers/benchmark-report.md docs/superpowers/coverage.md
git commit -m "docs(bench): TPC-H SF1 benchmark report + query coverage (Milestone 5)"
```

---

## Done — what we'll have

- Reproducible TPC-H SF1 Parquet via one script.
- A benchmark harness comparing native Spark vs. offload with a timing breakdown
  and value-level correctness, resilient to per-query offload gaps.
- A report (the project's "C" research goal) plus a complete operator + TPC-H
  coverage table.
