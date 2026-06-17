# Operator coverage — substrait-spark 0.93.0 → DuckDB 1.2.2

Round-trip = Spark optimized logical plan → `substrait-spark` 0.93.0 → Arrow Flight
→ DuckDB 1.2.2 `from_substrait` (community extension) → Arrow result.

| Operator class | Substrait | Offloaded? | Notes |
|---|---|---|---|
| Table scan (parquet) | `ReadRel.local_files` | ✅ | Phase 1, Milestone 2 |
| Filter + Project | `FilterRel`/`ProjectRel` + `gt` fn ref | ✅ | function reference maps fine |
| Inner join | `JoinRel` + two `local_files` | ✅ | values match Spark |
| **Aggregate (group-by)** | `AggregateRel` | ❌ | **segfault inside DuckDB 1.2.2 `duckdb_execute_prepared_arrow` / `from_substrait`** — reproduced standalone (no Arrow/JVM involved). Crashes for `count`-only, `sum`-only, and combined; i.e. the `AggregateRel` shape substrait-spark 0.93.0 emits is not consumable by the 1.2.2 extension. Not a clean "unsupported" error — a hard crash. |

## Impact
Aggregates are central to TPC-H (Q1, Q3, Q6 all aggregate). The benchmark
milestone (M4) is blocked on aggregate offload with the **0.93.0 ↔ 1.2.2**
pairing. This is the version-skew risk (#2 in the spec) fully realized: 1.2.2's
consumer predates the spec era of substrait-spark 0.93.0.

## Candidate mitigations (pending decision)
1. Use an older `substrait-spark` contemporaneous with DuckDB 1.2.2's extension
   (early-2025 substrait spec), e.g. the legacy `io.substrait:spark` line.
2. Build the `duckdb-substrait` extension from source against a newer DuckDB
   (e.g. 1.4) so the consumer matches 0.93.0.
3. Limit the benchmark to non-aggregate queries (scan/filter/project/join).
