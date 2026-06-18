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

## TPC-H query coverage — all 22 queries (Milestone 4)
The full TPC-H set (official query text from DuckDB's `tpch_queries()`, in
`bench/tpch/qNN.sql`) was swept at SF1. **17 of 22 offload and match Spark
value-for-value**; the 5 gaps are all in DuckDB 1.4.3's substrait *consumer*
(substrait-spark 0.93.0 translated every query without error).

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

The gaps are scalar subqueries and semi/anti join types that the DuckDB 1.4.3
substrait consumer does not yet implement. A newer extension build may close
them; not pursued here.
