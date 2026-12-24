# TPC-H benchmark — Spark vs. offload to DuckDB, DataFusion and Velox

Latest run: **2026-12-23**, SF10, all 22 queries; Velox was measured again on
**2026-12-24** after changes to `velox-server`. The original June 2026 run
(DuckDB only) is kept below as history; it used other versions and settings, so
its times should not be compared with these.

## SF10, December 2026

| | Suite total | Peak memory | vs Spark, 8 GB heap | vs Spark, 80 GB heap | Fastest engine on |
|---|---|---|---|---|---|
| **DataFusion 56.0.0** | 12.7 s | 6.0 GB | 11.8× | 10.4× | 20 of 22 |
| DuckDB 1.5.6 | 19.7 s | 4.8 GB | 7.6× | 6.7× | 2 of 22 (Q1, Q10) |
| Velox `636ca126` | 23.5 s | 7.3 GB | 6.4× | 5.6× | 0 of 22 |

Every engine offloads all 22 queries, is faster than Spark on each one at every
heap size, and matches Spark's values. The Zig engine was not run: its source is
not on this machine.

### Spark with comparable memory

The native engines have no memory cap here, yet none used more than 7.3 GB. That
gives two fair ways to size Spark:

| Spark 3.5.10 heap | Comparable in | Suite total | Peak memory of its JVM | Spills to disk |
|---|---|---|---|---|
| 8 GB | memory **used**: just above the largest engine | 149.4 s | 10.0 GB | yes |
| 31 GB | harness default | 140.1 s | 24.4 GB | no |
| 80 GB | memory **available**: in effect uncapped | 132.1 s | 37.5 GB | no |

- **Memory is not what separates Spark from the engines.** Ten times the heap
  makes Spark 12% faster; the slowest engine is still 5.6× faster than that.
- **Q21 gains most** (31.0 s → 22.7 s), about half of the total improvement.
- **31 GB vs 80 GB is a small difference:** Spark's passes vary by up to 6% at one
  heap size, and the two ranges nearly touch.

### Per query

Times in ms, median of 3 passes. Engine times are `exec`: the Flight request,
execution and collecting the rows. They leave out plan translation, about
4–40 ms per query plus a one-time ~1.1 s for the first query in a JVM.

| Query | Spark 8 GB | Spark 31 GB | Spark 80 GB | DuckDB | DataFusion | Velox |
|---|---|---|---|---|---|---|
| Q1 | 13,089 | 13,548 | 13,071 | 1,008 | 1,069 | 1,335 |
| Q2 | 4,406 | 4,423 | 4,308 | 362 | 242 | 616 |
| Q3 | 6,438 | 5,965 | 5,576 | 647 | 406 | 854 |
| Q4 | 4,399 | 4,336 | 4,164 | 733 | 222 | 846 |
| Q5 | 10,254 | 9,447 | 8,791 | 893 | 598 | 1,015 |
| Q6 | 965 | 1,270 | 912 | 318 | 189 | 366 |
| Q7 | 8,084 | 8,788 | 7,972 | 1,135 | 807 | 1,482 |
| Q8 | 5,168 | 4,726 | 4,772 | 1,072 | 454 | 951 |
| Q9 | 8,486 | 8,276 | 7,820 | 1,164 | 820 | 1,282 |
| Q10 | 5,928 | 5,550 | 5,499 | 853 | 1,466 | 1,170 |
| Q11 | 2,405 | 2,412 | 2,398 | 209 | 99 | 444 |
| Q12 | 3,333 | 3,069 | 2,889 | 521 | 231 | 677 |
| Q13 | 4,823 | 4,824 | 4,516 | 553 | 355 | 879 |
| Q14 | 2,199 | 2,360 | 2,406 | 442 | 240 | 562 |
| Q15 | 3,262 | 3,165 | 3,292 | 934 | 417 | 804 |
| Q16 | 4,342 | 4,313 | 4,129 | 348 | 191 | 299 |
| Q17 | 10,802 | 8,310 | 8,297 | 1,424 | 701 | 2,106 |
| Q18 | 11,974 | 11,349 | 11,116 | 1,533 | 634 | 2,056 |
| Q19 | 2,220 | 2,460 | 2,258 | 591 | 352 | 442 |
| Q20 | 2,661 | 3,121 | 2,633 | 749 | 279 | 613 |
| Q21 | 31,021 | 25,608 | 22,703 | 3,939 | 2,776 | 4,200 |
| Q22 | 3,176 | 2,820 | 2,607 | 243 | 125 | 505 |

- **DataFusion** loses only Q1 (narrowly) and Q10, where it is the slowest of
  the three.
- **Velox** is furthest behind the fastest engine on Q11 (4.5×) and Q22 (4.0×).
  It beats DuckDB on Q8, Q15, Q16, Q19 and Q20.

### Velox server changes, 2026-12-24

The server before (`6d8e31e`) and after (`ed0b24c`) two changes, same Velox pin,
3 passes each, alternating. The suite is **13% faster** (26.9 s → 23.5 s; geomean
9%). The old server's 26.9 s is close to the 26.6 s measured the day before, so
the Velox column above can be read next to the other engines.

- **Rows are collected per partition before a local exchange.** Velox does this
  only from 33 partitions by default, and this machine runs 32 drivers. This
  setting is not a Velox default; the other engines run with theirs.
- **Decimal averages and divisions keep the precision the plan declares**
  (25.522006 instead of 25.52), which costs some time.

In 10 queries every new pass beat every old pass (Q3, Q5, Q6, Q10, Q13, Q16, Q17,
Q18, Q21, Q22). **Q1 is slower in every pass**, by 13%. It computes three decimal
averages, so the precision fix is the likely cause; that was not tested
separately. Other differences are within run-to-run noise.

| Query | Before (ms) | After (ms) | Change |
|---|---|---|---|
| Q1 | 1,178 | 1,335 | +13% |
| Q2 | 617 | 616 | 0% |
| Q3 | 888 | 854 | -4% |
| Q4 | 873 | 846 | -3% |
| Q5 | 1,049 | 1,015 | -3% |
| Q6 | 379 | 366 | -3% |
| Q7 | 1,500 | 1,482 | -1% |
| Q8 | 957 | 951 | -1% |
| Q9 | 1,288 | 1,282 | 0% |
| Q10 | 1,206 | 1,170 | -3% |
| Q11 | 453 | 444 | -2% |
| Q12 | 648 | 677 | +4% |
| Q13 | 2,002 | 879 | -56% |
| Q14 | 573 | 562 | -2% |
| Q15 | 819 | 804 | -2% |
| Q16 | 399 | 299 | -25% |
| Q17 | 2,410 | 2,106 | -13% |
| Q18 | 3,121 | 2,056 | -34% |
| Q19 | 462 | 442 | -4% |
| Q20 | 608 | 613 | +1% |
| Q21 | 4,974 | 4,200 | -16% |
| Q22 | 535 | 505 | -6% |

### Velox update: `844c77cc` → `636ca126`

The same `velox-server` source built against each pin, 3 passes each,
interleaved, on 2026-12-23, before the server changes above. The new pin is **about 3% faster overall** (27.1 s → 26.4 s; geomean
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
- **Runs:** `TpchBenchmarkIT`, 9 passes: each of the 3 engines once at each of the
  3 Spark heap sizes. So each Spark figure is a median over 3 passes at that heap,
  and each engine figure a median over 3 passes of that engine. One engine per
  pass, a new JVM and server each time. Each query runs once per pass, in Spark
  first and then in the engine. DuckDB and DataFusion used their default
  settings; Velox changes one, as described above. The Velox figures come from
  the 2026-12-24 passes, run the same way; the Spark, DuckDB and DataFusion
  figures are from 2026-12-23.
- **Memory:** peak resident memory (`VmHWM`) of the engine's server process and of
  the Spark JVM, highest of the 3 passes. An engine's peak includes Parquet
  files it memory-maps; the operating system's page cache is not counted for
  either side.
- **Earlier 6 GB heap:** the harness used to fix Spark's heap at 6 GB. In 13 passes
  at that size, one failed when Spark ran out of memory on Q22, and the median
  total was 151.5 s. The heap is now `test.heap` in `spark-translator/pom.xml`,
  31 GB by default (at 32 GB Java switches to larger object pointers).
- **Limits:** a single node and single-user runs. Results are small and values are
  compared at 2-decimal tolerance. Distributed Spark is out of scope.

### Reproduce
```bash
build/docker.sh build/build-all.sh duckdb datafusion spark velox
build/docker.sh bench/gen_tpch.sh 10
build/docker.sh bash -c 'cd spark-translator && TPCH_DIR=$PWD/../bench/data/sf10 \
  mvn -B test -Dsuites=offload.bench.TpchBenchmarkIT -Doffload.engines=velox \
  -Dtest.heap=8g' | grep BENCH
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
