# TPC-H — Spark vs. DuckDB-offload benchmark

Single node, 16 cores. **Native Spark 3.5.4 `local[*]` (all cores, `-Xmx6g`,
Temurin 17)** vs. **offload to DuckDB 1.4.3** over Arrow Flight (DuckDB also uses
all cores). Both engines therefore run multithreaded — a fair comparison. Data:
TPC-H Parquet from `tpchgen-cli`. Times in ms; `offload = translate` (Spark
optimized plan → Substrait) `+ exec` (Flight transport + DuckDB execution +
result collect). Values compared at 2-decimal tolerance (`RowCompare`).

All 8 queries fully offload and **match Spark value-for-value**.

## SF1 (lineitem ≈ 6M rows)

| Query | Spark (ms) | Translate (ms) | Exec (ms) | Offload total (ms) | Speedup | Rows |
|-------|-----------|----------------|-----------|--------------------|---------|------|
| Q6  (filter + sum)              |  2428 | 1162 | 339 | 1501 | 1.6× | 1  |
| Q1  (group-by, multi-agg, sort) |  3475 |   21 | 146 |  167 | 21×  | 4  |
| Q3  (3-join, sort, limit)       |  2152 |   23 | 123 |  146 | 15×  | 10 |
| Q5  (6-table join)              |  1958 |   15 | 173 |  188 | 10×  | 5  |
| Q10 (4-join, sort, limit 20)    |  1974 |   15 | 200 |  215 | 9×   | 20 |
| Q12 (CASE in agg, IN)           |  1165 |   14 |  83 |   97 | 12×  | 2  |
| Q14 (CASE + LIKE + arithmetic)  |   542 |    4 |  87 |   91 | 6×   | 1  |
| Q19 (complex OR/IN/between)     |   813 |   10 | 109 |  119 | 7×   | 1  |

## SF10 (lineitem ≈ 60M rows)

| Query | Spark (ms) | Translate (ms) | Exec (ms) | Offload total (ms) | Speedup | Rows |
|-------|-----------|----------------|-----------|--------------------|---------|------|
| Q6  (filter + sum)              |  3946 | 1013 | 665 | 1678 | 2.4× | 1  |
| Q1  (group-by, multi-agg, sort) | 24244 |   19 | 764 |  783 | 31×  | 4  |
| Q3  (3-join, sort, limit)       |  7478 |   19 | 779 |  798 | 9×   | 10 |
| Q5  (6-table join)              | 12361 |   10 |1096 | 1106 | 11×  | 5  |
| Q10 (4-join, sort, limit 20)    |  5873 |   10 |1081 | 1091 | 5×   | 20 |
| Q12 (CASE in agg, IN)           |  3296 |   14 | 553 |  567 | 6×   | 2  |
| Q14 (CASE + LIKE + arithmetic)  |  2466 |    8 | 717 |  725 | 3×   | 1  |
| Q19 (complex OR/IN/between)     |  3103 |   10 | 763 |  773 | 4×   | 1  |

## Observations
- **Offload wins every query at both scales, even with Spark fully multithreaded.**
  The margin grows with data size and with aggregation/join intensity: Q1 (a full
  scan + group-by over lineitem) is ~21× at SF1 and ~31× at SF10.
- **DuckDB execution scales gently** with data (Q1 exec 146ms→764ms for 10× data),
  while native Spark grows much faster (Q1 3.5s→24s) — DuckDB scans+aggregates the
  whole table and only a tiny result crosses Arrow Flight.
- **Translate is a one-time JVM warmup.** Whichever query runs first (Q6 here)
  shows translate ≈ 1s from substrait-spark class-loading/JIT; every subsequent
  query translates in ~10–20ms. A long-lived offload service pays this once, so
  steady-state offload total ≈ exec time.
- **Operator/expression coverage exercised:** scan, filter, projection, decimal &
  date arithmetic, `BETWEEN`/`IN`/`LIKE`, `CASE`, group-by, `sum`/`avg`/`count`,
  2–6 table joins, `ORDER BY`, and `LIMIT` — all round-trip from substrait-spark
  0.93.0 to DuckDB 1.4.3 and match Spark.

## Caveats
A **correctness + feasibility** benchmark, not a tuned performance study: cold JVM,
default Spark/DuckDB configs, small result sets, numerics compared at 2 decimals.
The robust takeaways are (a) the full Spark→Substrait→DuckDB path is **correct**
across these query shapes, and (b) offloading scan/aggregate/join-heavy analytics
to in-process DuckDB is substantially faster than Spark on a single node even when
both use all cores. Distributed Spark is out of scope.

## Reproduce
```bash
bench/gen_tpch.sh 10                      # or 1; generates bench/data/sf<N>
cd duckdb-server && cmake --build build
cd ../spark-translator
JAVA_HOME=~/.sdkman/candidates/java/17.0.19-tem PATH="$JAVA_HOME/bin:$PATH" \
  TPCH_DIR="$(cd .. && pwd)/bench/data/sf10" \
  mvn -q -B -Dsuites=offload.bench.TpchBenchmarkIT test 2>&1 | grep BENCH
```
