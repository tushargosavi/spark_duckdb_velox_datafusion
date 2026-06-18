# TPC-H SF1 — Spark vs. DuckDB-offload benchmark

Single node. Native **Spark 3.5.4** (`local[1]`, Temurin 17) vs. **offload to
DuckDB 1.4.3** over Arrow Flight. Data: TPC-H SF1 Parquet (`tpchgen-cli`,
lineitem ≈ 6M rows). Times in ms; `offload = translate` (Spark optimized plan →
Substrait) `+ exec` (Flight transport + DuckDB execution + result collect).
Values compared at 2-decimal tolerance (`RowCompare`).

## SF1 (lineitem ≈ 6M rows)

| Query | Offloaded | Values match | Spark (ms) | Translate (ms) | Exec (ms) | Offload total (ms) | Result rows |
|-------|-----------|--------------|-----------|----------------|-----------|--------------------|-------------|
| Q6 (filter + sum)                  | yes | yes | 2361 | 1195 | 390 | 1585 | 1  |
| Q1 (group-by, multi-agg, order-by) | yes | yes | 7497 |   25 | 162 |  187 | 4  |
| Q3 (3-table join, group, order, limit) | yes | yes | 2624 | 21 | 112 | 133 | 10 |

## SF10 (lineitem ≈ 60M rows; test JVM `-Xmx6g`)

| Query | Offloaded | Values match | Spark (ms) | Translate (ms) | Exec (ms) | Offload total (ms) | Speedup |
|-------|-----------|--------------|-----------|----------------|-----------|--------------------|---------|
| Q6 | yes | yes |  5470 | 1062 | 657 | 1719 |  3× |
| Q1 | yes | yes | 56063 |   19 | 747 |  766 | ~73× |
| Q3 | yes | yes | 20115 |   16 | 747 |  763 | ~26× |

At SF10 the gap widens sharply: DuckDB execution stays roughly flat (~0.65–0.75s,
it scans 60M rows natively and returns only the small aggregate), while native
Spark `local[1]` scales poorly (Q1 ≈ 56s). The offloaded result still matches
Spark value-for-value on every query.

## Observations
- **All three queries fully offload and match Spark value-for-value.** Operator
  classes exercised: scan, filter, projection, decimal arithmetic, date
  predicates, group-by, `sum`/`avg`/`count`, multi-table join, `ORDER BY`
  (`SortRel`), and `LIMIT` (`FetchRel`).
- **Offload is faster than native Spark on every query** here — dramatically so
  for the aggregation-heavy Q1 (187ms vs 7497ms, ~40×), since DuckDB scans+aggregates
  6M lineitem rows far faster than Spark `local[1]` and only the tiny aggregated
  result crosses the wire.
- **Translate cost is a one-time warmup.** Q6 (first query translated in the JVM)
  shows translate=1195ms from substrait-spark class-loading/JIT; once warm, Q1/Q3
  translate in ~20–25ms. A long-lived offload service pays this once.
- DuckDB returns `DATE` as Arrow `date32`; the client renders it as ISO (`LocalDate`)
  to compare against Spark's `java.sql.Date`.

## Caveats
This is a **correctness + feasibility** benchmark, not a tuned performance study:
Spark runs single-threaded (`local[1]`) with a cold JVM, result sets are small,
and the comparison rounds numerics to 2 decimals. The headline result is that the
full Spark→Substrait→DuckDB offload path produces **correct** results across
representative TPC-H query shapes; the timings are indicative, not authoritative.

## Reproduce
```bash
bench/gen_tpch.sh 1                      # generate SF1 parquet
cd duckdb-server && cmake --build build  # build the Flight server
cd ../spark-translator
JAVA_HOME=~/.sdkman/candidates/java/17.0.19-tem PATH="$JAVA_HOME/bin:$PATH" \
  TPCH_DIR="$(cd .. && pwd)/bench/data/sf1" \
  mvn -q -B -Dsuites=offload.bench.TpchBenchmarkIT test 2>&1 | grep BENCH
```
