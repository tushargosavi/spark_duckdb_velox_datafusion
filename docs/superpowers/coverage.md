# Operator coverage — substrait-spark 0.93.0 → DuckDB 1.4.3 / DataFusion 54 / Velox

Round-trip = Spark optimized logical plan → `substrait-spark` 0.93.0 → Arrow Flight
→ backend Substrait consumer → Arrow result.

Three backends are wired up:
- **DuckDB 1.4.3** on `:33333`
- **DataFusion 54** on `:33334`
- **Velox** (pinned checkout, see `third_party/velox.commit`) on `:33335` — via a
  custom Substrait→Velox translator in `velox-server/` (Velox deleted its
  in-tree consumer in 2024; Gluten's speaks a different Substrait dialect)

| Operator class | Substrait | DuckDB | DataFusion | Velox | Notes |
|---|---|---|---|---|---|
| Table scan (parquet) | `ReadRel.local_files` | ✅ | ✅ | ✅ | values match Spark |
| Filter + Project | `FilterRel`/`ProjectRel` + `gt` fn ref | ✅ | ✅ | ✅ | function reference maps fine |
| Group-by aggregate | `AggregateRel` (`sum`, `count`) | ✅ | ✅ | ✅ | DuckDB fixed by upgrade to 1.4.3 |
| Inner join | `JoinRel` + two `local_files` | ✅ | ✅ | ✅ | values match Spark |

## Velox backend — first increment (2026-08-10)

The four basic round-trips above pass against Velox alongside the other two
engines (`mvn test` runs every suite against all three). The C++ unit suite
additionally executes the **real dumped TPC-H q06 plan** against SF1 and matches
the reference revenue (123141078.2283), covering decimal multiply/sum, date
filters, and `and`/`is_not_null` lowering. The translator covers
scan/filter/project (incl. `emit` remapping), single-grouping aggregates
(sum/count/avg/min/max incl. `distinct`, with post-cast to Spark's declared
types), inner/left/right/full/semi/anti equi-joins (with join-side renaming on
column collisions), null-aware NOT-IN anti joins, cross/theta joins via nested
loop, sort, and limit. Scalar call types resolve through Velox's own function
registry because Spark's declared decimal types differ from Velox's inference
(e.g. multiply: DECIMAL(30,4) vs DECIMAL(31,4)). Unsupported constructs
(GROUPING SETS, measure filters, ReadRel projection masks, timestamps beyond
the type map) fail loudly naming the construct.

## Velox — 22 of 22 offload (TPC-H sweep, 2026-08-10)

**Offloaded ✅ (22): every TPC-H query**, with row-level value parity vs Spark
(`TpchBenchmarkIT`, SF1). Velox is the first backend to clear the full set —
DuckDB offloads 17, DataFusion 19. Notably Q7/Q8/Q9 (the `extract(YEAR ...)`
queries that block DataFusion) work because the translator lowers substrait
`extract` + enum `YEAR` to Velox `year()` itself instead of relying on a
consumer.

What the sweep added to the translator (see spec
`2026-08-10-velox-tpch-sweep-design.md`):
`like`/`starts_with`/`ends_with`/`substr`; `contains` → `strpos > 0`;
`extract(YEAR)` → `year()`; IN-lists (`singularOrList`) → or-of-eq;
left-semi/left-anti joins; the null-aware NOT-IN anti pattern
`or(eq(a,b), is_null(eq(a,b)))` → single-key null-aware anti join;
`CrossRel` and keyless inner theta joins → nested-loop join;
`count(distinct)`; decimal type unification for comparisons and CASE
branches (Spark's coercions are lost when call types re-resolve through
Velox's registry).

**Timing caveat:** velox-server executes single-threaded (serial `Task::next()`)
while DuckDB/DataFusion/Spark use all cores — exec times below are not
core-for-core comparable. Even so, serial Velox beats native Spark wall-clock on
every query at SF1 (Spark's per-query overhead dominates at this scale).

| Query | Spark ms | Velox exec ms | rows | match |
|---|---|---|---|---|
| Q1 | 5067 | 752 | 4 | ✅ |
| Q2 | 1889 | 356 | 100 | ✅ |
| Q3 | 1409 | 671 | 10 | ✅ |
| Q4 | 1409 | 412 | 5 | ✅ |
| Q5 | 1707 | 1178 | 5 | ✅ |
| Q6 | 692 | 206 | 1 | ✅ |
| Q7 | 1731 | 658 | 4 | ✅ |
| Q8 | 1391 | 989 | 2 | ✅ |
| Q9 | 2502 | 1387 | 175 | ✅ |
| Q10 | 1651 | 530 | 20 | ✅ |
| Q11 | 854 | 242 | 1048 | ✅ |
| Q12 | 1007 | 207 | 2 | ✅ |
| Q13 | 1259 | 602 | 42 | ✅ |
| Q14 | 506 | 339 | 1 | ✅ |
| Q15 | 935 | 359 | 1 | ✅ |
| Q16 | 932 | 103 | 18314 | ✅ |
| Q17 | 1761 | 522 | 1 | ✅ |
| Q18 | 2236 | 1116 | 57 | ✅ |
| Q19 | 545 | 232 | 1 | ✅ |
| Q20 | 912 | 236 | 186 | ✅ |
| Q21 | 2376 | 2245 | 100 | ✅ |
| Q22 | 585 | 148 | 7 | ✅ |

## Resolved: aggregate crash was a DuckDB-version issue
With the earlier **DuckDB 1.2.2** prebuilt extension, `from_substrait` **segfaulted**
on substrait-spark 0.93.0 `AggregateRel` plans (reproduced standalone for
count/sum/both). DuckDB 1.2.2 handled its *own* aggregate substrait fine, so the
crash was the 1.2.2 consumer choking on the newer-spec plan shape.

Building the `duckdb-substrait` extension from source against **DuckDB 1.4.3**
(repo `v1.2.2-16-g29518b2`, `duckdb` submodule `v1.4.3`) gives a consumer new
enough to parse 0.93.0 aggregate plans. The exact plan that segfaulted 1.2.2 now
returns correct results on 1.4.3. All four operator classes round-trip and match
Spark. The version-skew risk (#2) is resolved by pinning to the newer pairing.

## TPC-H query coverage — all 22 queries (Milestone 4)
The full TPC-H set (official query text from DuckDB's `tpch_queries()`, in
`bench/tpch/qNN.sql`) was swept at SF1. substrait-spark 0.93.0 translated every
query without error; gaps are in the backend consumers.

### DuckDB — 17 of 22 offload

**Offloaded ✅ (17):** Q1, Q2, Q3, Q4, Q5, Q6, Q7, Q8, Q9, Q10, Q12, Q13, Q14,
Q17, Q18, Q19, Q20 — covering 2–6 table joins, group-by, `sum`/`avg`/`count`,
`CASE`, `LIKE`, `IN`, `BETWEEN`, `ORDER BY`, `LIMIT`, decimal/date arithmetic,
`EXISTS`/`IN` subqueries that Spark rewrites into joins (Q4/Q18/Q20), and nested
derived tables (Q7).

**Gaps ❌ (5)** — DuckDB `from_substrait` errors:

| Query | DuckDB consumer error | Construct |
|---|---|---|
| Q11 | `Unsupported expression type subquery` | scalar subquery in `HAVING` |
| Q15 | `Unsupported expression type subquery` | scalar subquery (`= max(...)`) over a CTE |
| Q16 | `Unsupported join type` | `NOT IN` → anti-join |
| Q21 | `Unsupported join type` | `EXISTS`/`NOT EXISTS` → semi/anti-join |
| Q22 | `Unsupported join type` | `NOT EXISTS` → anti-join + correlated scalar subquery |

### DataFusion — 19 of 22 offload

**Offloaded ✅ (19):** Q1, Q2, Q3, Q4, Q5, Q6, Q10, Q11, Q12, Q13, Q14, Q15, Q16,
Q17, Q18, Q19, Q20, Q21, Q22.

DataFusion succeeds on the subquery/anti-join/semi-join queries that DuckDB
cannot consume, so its gaps are different:

**Gaps ❌ (3)** — DataFusion `from_substrait_plan` errors:

| Query | DataFusion consumer error | Construct |
|---|---|---|
| Q7 | `This feature is not implemented: Function argument non-Value type not supported` | `extract(year FROM l_shipdate)` |
| Q8 | `This feature is not implemented: Function argument non-Value type not supported` | `extract(year FROM o_orderdate)` |
| Q9 | `This feature is not implemented: Function argument non-Value type not supported` | `extract(year FROM o_orderdate)` |

The gaps are the way `substrait-spark` emits `EXTRACT(YEAR FROM <date>)` for these
three queries; a newer `datafusion-substrait` consumer may close them.
