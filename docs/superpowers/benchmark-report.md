# TPC-H benchmark — Spark vs. offload to DuckDB, DataFusion and Velox

Latest run: **2026-12-23**, SF10, all 22 queries. The original June 2026 run
(DuckDB only) is kept below as history; it used other versions and settings, so
its times should not be compared with these.

## SF10, December 2026

| | Suite total | Total vs Spark | Geomean speedup | Fastest engine on |
|---|---|---|---|---|
| Native Spark 3.5.10 (32 GB heap) | 133.1 s | – | – | – |
| DataFusion 56.0.0 | **12.8 s** | 10.4× | 11.5× | 20 of 22 |
| DuckDB 1.5.6 | 19.7 s | 6.8× | 6.7× | 2 of 22 (Q1, Q10) |
| Velox `636ca126` | 26.4 s | 5.0× | 5.1× | 0 of 22 |

Every engine offloads all 22 queries, is faster than Spark on each one, and
matches Spark's values. The Zig engine was not run: its source is not on this
machine.

Times in ms, median of 3 passes. Engine times are `exec`: the Flight request,
execution and collecting the rows. They leave out plan translation, about
4–40 ms per query plus a one-time ~1.1 s for the first query in a JVM.

| Query | Spark | DuckDB | DataFusion | Velox | DuckDB speedup | DataFusion speedup | Velox speedup |
|---|---|---|---|---|---|---|---|
| Q1 | 13,283 | 994 | 1,091 | 1,161 | 13.4× | 12.2× | 11.4× |
| Q2 | 4,508 | 375 | 237 | 604 | 12.0× | 19.0× | 7.5× |
| Q3 | 5,710 | 633 | 395 | 852 | 9.0× | 14.5× | 6.7× |
| Q4 | 4,340 | 724 | 213 | 867 | 6.0× | 20.4× | 5.0× |
| Q5 | 10,563 | 896 | 590 | 1,013 | 11.8× | 17.9× | 10.4× |
| Q6 | 1,059 | 338 | 202 | 373 | 3.1× | 5.2× | 2.8× |
| Q7 | 7,893 | 1,129 | 814 | 1,450 | 7.0× | 9.7× | 5.4× |
| Q8 | 4,526 | 1,024 | 454 | 949 | 4.4× | 10.0× | 4.8× |
| Q9 | 8,088 | 1,159 | 837 | 1,252 | 7.0× | 9.7× | 6.5× |
| Q10 | 5,249 | 853 | 1,401 | 1,148 | 6.2× | 3.7× | 4.6× |
| Q11 | 2,352 | 213 | 105 | 458 | 11.0× | 22.4× | 5.1× |
| Q12 | 2,923 | 506 | 239 | 617 | 5.8× | 12.2× | 4.7× |
| Q13 | 4,629 | 564 | 329 | 1,917 | 8.2× | 14.1× | 2.4× |
| Q14 | 2,046 | 445 | 240 | 583 | 4.6× | 8.5× | 3.5× |
| Q15 | 3,106 | 930 | 422 | 822 | 3.3× | 7.4× | 3.8× |
| Q16 | 4,097 | 351 | 194 | 384 | 11.7× | 21.1× | 10.7× |
| Q17 | 8,058 | 1,493 | 710 | 2,387 | 5.4× | 11.3× | 3.4× |
| Q18 | 10,265 | 1,492 | 630 | 3,113 | 6.9× | 16.3× | 3.3× |
| Q19 | 2,518 | 594 | 353 | 439 | 4.2× | 7.1× | 5.7× |
| Q20 | 2,678 | 733 | 276 | 619 | 3.7× | 9.7× | 4.3× |
| Q21 | 22,603 | 4,010 | 2,941 | 4,877 | 5.6× | 7.7× | 4.6× |
| Q22 | 2,655 | 265 | 128 | 504 | 10.0× | 20.7× | 5.3× |

- **DataFusion** loses only Q1 (narrowly) and Q10, where it is the slowest of
  the three.
- **Velox** is furthest behind the fastest engine on Q13 (5.8×) and Q18 (4.9×).
  It beats DuckDB on Q8, Q15, Q19 and Q20.

### Velox update: `844c77cc` → `636ca126`

The same `velox-server` source built against each pin, 3 passes each,
interleaved. The new pin is **about 3% faster overall** (27.1 s → 26.4 s; geomean
2.4%). In 10 queries every new pass beat every old pass (Q1, Q4, Q7, Q9, Q12,
Q13, Q16, Q17, Q18, Q22); Q11 was slower in every pass, by about 30 ms. The
other differences are within run-to-run noise. Each pin ran in its own build
image, so the matching Folly versions are part of the comparison.

| Query | Old pin (ms) | New pin (ms) | Change |
|---|---|---|---|
| Q1 | 1,215 | 1,161 | -4% |
| Q2 | 624 | 604 | -3% |
| Q3 | 842 | 852 | +1% |
| Q4 | 902 | 867 | -4% |
| Q5 | 1,023 | 1,013 | -1% |
| Q6 | 373 | 373 | 0% |
| Q7 | 1,516 | 1,450 | -4% |
| Q8 | 953 | 949 | 0% |
| Q9 | 1,313 | 1,252 | -5% |
| Q10 | 1,196 | 1,148 | -4% |
| Q11 | 428 | 458 | +7% |
| Q12 | 664 | 617 | -7% |
| Q13 | 2,147 | 1,917 | -11% |
| Q14 | 562 | 583 | +4% |
| Q15 | 813 | 822 | +1% |
| Q16 | 412 | 384 | -7% |
| Q17 | 2,427 | 2,387 | -2% |
| Q18 | 3,175 | 3,113 | -2% |
| Q19 | 457 | 439 | -4% |
| Q20 | 593 | 619 | +4% |
| Q21 | 4,949 | 4,877 | -1% |
| Q22 | 557 | 504 | -10% |

### Method
- **Machine:** one GCP VM, Intel Xeon 2.0 GHz, 16 cores / 32 threads, 117 GB RAM.
  Everything ran inside the `build/docker.sh` image; other containers were up but
  the host was otherwise idle.
- **Data:** SF10 Parquet from `tpchgen-cli` 4.0.0, read into the page cache
  beforehand, so these are warm-cache numbers.
- **Runs:** `TpchBenchmarkIT`, one engine per pass, a new JVM and server each
  time, engine order rotated between passes. Each query runs once per pass, in
  Spark first and then in the engine. Engines used their default settings.
- **Spark heap:** the harness gives Spark's JVM 6 GB (`-Xmx6g` in
  `spark-translator/pom.xml`), which is too little for 32 threads: Spark took
  151.5 s instead of 133.1 s, and one DuckDB pass ended with Spark running out of
  memory on Q22. That pass was discarded and rerun. The Spark column therefore
  comes from 3 separate passes with a 32 GB heap. The engine passes used the 6 GB
  harness; repeating DuckDB with 32 GB gave the same engine total (19.6 s).
- **Limits:** a single node and single-user runs. Results are small and values are
  compared at 2-decimal tolerance. Distributed Spark is out of scope.

### Reproduce
```bash
build/docker.sh build/build-all.sh duckdb datafusion spark velox
build/docker.sh bench/gen_tpch.sh 10
# For the Spark column, first raise -Xmx6g to -Xmx32g in spark-translator/pom.xml.
build/docker.sh bash -c 'cd spark-translator && TPCH_DIR=$PWD/../bench/data/sf10 \
  mvn -B test -Dsuites=offload.bench.TpchBenchmarkIT -Doffload.engines=velox' | grep BENCH
```

---

# History: June 2026, DuckDB 1.4.3 only

Single node, 16 cores. **Native Spark 3.5.4 `local[*]` (all cores, `-Xmx6g`,
Temurin 17)** vs. **offload to DuckDB 1.4.3** over Arrow Flight (DuckDB also uses
all cores) — both multithreaded, a fair comparison. Data: TPC-H Parquet from
`tpchgen-cli`. Query text: the official set from DuckDB's `tpch_queries()`, in
`bench/tpch/qNN.sql`. Times in ms; `offload total = translate` (Spark plan →
Substrait) `+ exec` (Flight + DuckDB execution + collect). Values compared at
2-decimal tolerance (`RowCompare`).

## Coverage: 17 / 22 offload and match Spark value-for-value
The 5 gaps are all in **DuckDB 1.4.3's substrait consumer** (substrait-spark
0.93.0 translated every query). See `coverage.md`.

| Gap | DuckDB `from_substrait` error | Construct |
|---|---|---|
| Q11 | `Unsupported expression type subquery` | scalar subquery in `HAVING` |
| Q15 | `Unsupported expression type subquery` | scalar subquery over a CTE |
| Q16 | `Unsupported join type` | `NOT IN` → anti-join |
| Q21 | `Unsupported join type` | `EXISTS`/`NOT EXISTS` → semi/anti-join |
| Q22 | `Unsupported join type` | `NOT EXISTS` → anti-join |

## SF10 (lineitem ≈ 60M rows) — the 17 offloadable queries

| Query | Spark (ms) | Translate (ms) | Exec (ms) | Offload total (ms) | Speedup |
|-------|-----------|----------------|-----------|--------------------|---------|
| Q1  | 27577 | 1184 | 1127 | 2311 | 12× |
| Q2  |  4318 |   34 |  321 |  355 | 12× |
| Q3  |  6818 |    7 |  834 |  841 |  8× |
| Q4  |  5671 |    5 |  865 |  870 |  7× |
| Q5  | 11336 |   10 | 1059 | 1069 | 11× |
| Q6  |  1835 |    4 |  357 |  361 |  5× |
| Q7  |  9506 |   13 | 1492 | 1505 |  6× |
| Q8  |  4945 |   19 | 1411 | 1430 |  3× |
| Q9  | 10979 |    9 | 1830 | 1839 |  6× |
| Q10 |  6488 |    7 | 1167 | 1174 |  6× |
| Q12 |  4041 |    8 |  612 |  620 |  7× |
| Q13 |  5719 |    3 | 1209 | 1212 |  5× |
| Q14 |  3009 |    4 |  743 |  747 |  4× |
| Q17 | 13793 |    5 | 2589 | 2594 |  5× |
| Q18 | 18166 |    5 | 2676 | 2681 |  7× |
| Q19 |  3040 |    5 |  772 |  777 |  4× |
| Q20 |  2606 |    5 |  881 |  886 |  3× |

(Q1's total includes the one-time ~1.2s substrait-spark JVM warmup; warm, its
offload is ~1.1s → ~24×. Every other query was translated warm.)

## SF1 (lineitem ≈ 6M rows) — same 17 queries, condensed

| Query | Spark (ms) | Offload total (ms) | Speedup |  | Query | Spark (ms) | Offload total (ms) | Speedup |
|---|---|---|---|---|---|---|---|---|
| Q1  | 5013 | 1413* | 4× |  | Q10 | 1380 | 172 | 8× |
| Q2  | 1902 |  148 | 13× |  | Q12 |  976 |  90 | 11× |
| Q3  | 1692 |  127 | 13× |  | Q13 | 1239 | 115 | 11× |
| Q4  | 1439 |  125 | 12× |  | Q14 |  593 |  96 |  6× |
| Q5  | 1878 |  145 | 13× |  | Q17 | 2044 | 232 |  9× |
| Q6  |  505 |   54 |  9× |  | Q18 | 2251 | 305 |  7× |
| Q7  | 1840 |  189 | 10× |  | Q19 |  538 | 105 |  5× |
| Q8  | 1463 |  193 |  8× |  | Q20 |  957 | 121 |  8× |
| Q9  | 3022 |  245 | 12× |  |     |      |     |     |

(*Q1 SF1 total includes the JVM-warmup translate; it ran first.)

## Observations
- **Offload wins all 17 offloadable queries at both scales, with Spark fully
  multithreaded.** Margins range ~3–13×, widening with data size and join/aggregate
  intensity (Q1, Q5, Q9, Q17, Q18 are the heaviest and gain most).
- **DuckDB execution scales gently** with data: e.g. Q18 exec 300ms→2676ms for 10×
  rows, while native Spark grows 2.3s→18.2s. DuckDB scans/joins the full tables and
  only a small result crosses Arrow Flight.
- **Translate is one-time warmup** (~1s for the first query, ~5–35ms after);
  steady-state offload total ≈ exec time.
- **Coverage breadth:** the 17 cover 2–6 table joins, group-by, `sum`/`avg`/`count`,
  `CASE`, `LIKE`, `IN`, `BETWEEN`, `ORDER BY`, `LIMIT`, decimal/date arithmetic,
  nested derived tables (Q7), and `EXISTS`/`IN` subqueries that Spark rewrites into
  joins (Q4/Q18/Q20). The 5 gaps are scalar subqueries and semi/anti joins the
  DuckDB 1.4.3 consumer doesn't implement.

## Caveats
A **correctness + feasibility** benchmark, not a tuned performance study: cold JVM,
default configs, small result sets, 2-decimal numeric comparison. Robust takeaways:
(a) the Spark→Substrait→DuckDB path is **correct** across 17 of the 22 standard
TPC-H queries, and (b) offloading scan/join/aggregate analytics to in-process
DuckDB is several× faster than single-node Spark even when both use all cores.
Distributed Spark is out of scope.

## Reproduce
```bash
bench/gen_tpch.sh 10                              # generate SF10 (or 1)
cd duckdb-server && cmake --build build
cd ../spark-translator
JAVA_HOME=~/.sdkman/candidates/java/17.0.19-tem PATH="$JAVA_HOME/bin:$PATH" \
  TPCH_DIR="$(cd .. && pwd)/bench/data/sf10" \
  mvn -q -B -Dsuites=offload.bench.TpchBenchmarkIT test 2>&1 | grep BENCH
# one query, interactively:  bin/tpch-query.sh 7 10
```
