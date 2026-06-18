# Operator coverage — substrait-spark 0.93.0 → DuckDB 1.4.3

Round-trip = Spark optimized logical plan → `substrait-spark` 0.93.0 → Arrow Flight
→ DuckDB 1.4.3 `from_substrait` (substrait extension built from source) → Arrow result.

| Operator class | Substrait | Offloaded? | Notes |
|---|---|---|---|
| Table scan (parquet) | `ReadRel.local_files` | ✅ | values match Spark |
| Filter + Project | `FilterRel`/`ProjectRel` + `gt` fn ref | ✅ | function reference maps fine |
| Group-by aggregate | `AggregateRel` (`sum`, `count`) | ✅ | **fixed by the DuckDB upgrade** (see below) |
| Inner join | `JoinRel` + two `local_files` | ✅ | values match Spark |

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

## TPC-H query coverage (Milestone 4)
All eight benchmarked queries fully offload and match Spark value-for-value at
SF1 and SF10 (see `benchmark-report.md`):

| Query | Offloaded | Constructs exercised |
|---|---|---|
| Q6  | ✅ | filter, decimal arithmetic, date predicates, `sum`, `between` |
| Q1  | ✅ | group-by, `sum`/`avg`/`count`, arithmetic, `ORDER BY` (`SortRel`) |
| Q3  | ✅ | 3-table join, group-by, `ORDER BY ... DESC`, `LIMIT` (`FetchRel`) |
| Q5  | ✅ | 6-table join, group-by, sort |
| Q10 | ✅ | 4-table join, group-by, sort, `LIMIT 20` |
| Q12 | ✅ | `CASE` in aggregate, `IN`, multi-predicate filter |
| Q14 | ✅ | `CASE`, `LIKE`, arithmetic ratio |
| Q19 | ✅ | complex disjunction of conjunctions, `IN`, `BETWEEN` |

No TPC-H coverage gaps observed on the substrait-spark 0.93.0 ↔ DuckDB 1.4.3
pairing for these queries.
