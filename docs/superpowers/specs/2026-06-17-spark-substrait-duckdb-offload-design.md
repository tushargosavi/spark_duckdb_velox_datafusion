# Spark → Substrait → DuckDB Offload: POC + Benchmark

**Date:** 2026-06-17
**Status:** Approved design, pending implementation plan
**Goals:** Learning / proof-of-concept (A) + research/benchmark (C)

## Summary

Take a Spark query, convert its optimized logical plan to a Substrait IR plan,
ship that plan to a standalone C++ DuckDB server over Arrow Flight, have DuckDB
execute the *entire* plan against Parquet files on a shared local filesystem,
and stream Arrow results back to the Spark side. Spark acts purely as a
frontend/planner; DuckDB does all execution. The project doubles as a benchmark
comparing native Spark vs. the DuckDB-offload path.

This is a single-node POC. It is **not** a production accelerator: no
distribution, no partial offload, no Spark fallback.

## Scope decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Primary goal | A (POC) + C (benchmark) | Prove the round-trip, then measure it |
| Deployment | Separate C++ DuckDB server (not embedded) | Faithful "send IR to a service" model |
| Data source | DuckDB reads Parquet directly | Plan-only crosses the wire; clean benchmark |
| Spark's role | Frontend / planner only | All execution in DuckDB |
| Unsupported plans | All-or-nothing; fail loudly | Simple; coverage gaps become benchmark data |
| Workload | TPC-H subset + hand-written queries | Standard + targeted functionality tests |
| Transport | Arrow Flight | Carries the plan + streams Arrow natively |
| Spark language | Scala (JVM) | `substrait-spark` is JVM-only |

## Architecture

```
┌─────────────────────────────┐         ┌──────────────────────────────┐
│ Spark-side Translator (JVM)  │         │  DuckDB Flight Server (C++)   │
│                              │         │                              │
│  spark.sql / DataFrame       │         │   Arrow Flight server         │
│        │                     │         │        │                     │
│  optimizedPlan               │ plan    │   DuckDB (embedded)           │
│        │            Substrait │ bytes   │   + substrait extension       │
│  substrait-spark ───────────────────►  │   FromSubstrait(bytes)        │
│        │                     │  (Flight │        │                     │
│  Flight client  ◄───────────────────── │   execute on Parquet          │
│        │            Arrow     │ batches │   fetch as Arrow              │
│  collect + time results      │         │   stream back                 │
└─────────────────────────────┘         └──────────────────────────────┘
                         shared local filesystem (Parquet files)
```

**Contract between the processes:**
- Right-going: a Substrait `Plan` protobuf (the IR).
- Left-going: Arrow record batches (results).
- Both over Arrow Flight.
- Scan-node file paths are resolved by the *server* against a shared local
  filesystem (acceptable for a single-node POC).

## Components

### `spark-translator/` (Scala, Maven or sbt)
- Entry point accepts a SQL string or a DataFrame.
- Obtains `df.queryExecution.optimizedPlan`.
- Converts `LogicalPlan` → Substrait `Plan` using the `substrait-spark`
  library (`ToSubstraitRel`).
- Serializes the plan to protobuf bytes.
- Arrow Flight client: sends the plan, receives the Arrow result stream.
- Collects and times results.

### `duckdb-server/` (C++, CMake)
- Arrow Flight server embedding DuckDB with the `substrait` extension loaded.
- On receiving plan bytes: `Connection::FromSubstrait(bytes)` → relation →
  execute → fetch as Arrow → stream record batches back over Flight.
- DuckDB opens the Parquet files itself via the paths embedded in the scan node.

### `bench/`
- TPC-H Parquet generation via DuckDB's `tpch` extension at SF1 (SF10 optional).
- Query set: TPC-H Q1, Q3, Q6 + hand-written queries exercising
  scan/filter/project/aggregate/join.
- Harness records per query: native-Spark time, offload time, a
  translate/transport/execute breakdown, and a coverage column
  (offloaded? / error message).

## Data flow

1. User submits `spark.sql(...)` or a DataFrame.
2. Translator extracts `optimizedPlan`.
3. `substrait-spark` converts it to a Substrait `Plan` protobuf.
4. Flight client sends the plan bytes to the server.
5. Server calls `FromSubstrait(bytes)` → DuckDB relation.
6. DuckDB executes against Parquet, fetches results as Arrow.
7. Server streams Arrow batches back.
8. Client collects and times them.

## Key technical risks (validate first)

1. **Scan representation mismatch (highest risk).** Whether `substrait-spark`
   emits a Parquet read as a `LocalFiles`/`ReadRel` form DuckDB's consumer
   accepts (path format, file-format enum). First milestone is a scan-only
   round-trip specifically to prove this.
2. **Version alignment.** `substrait-spark` ↔ `substrait-java` ↔ the Substrait
   spec version DuckDB's extension supports must be compatible (protobuf is
   versioned). Pin all three up front.
3. **Function / type coverage.** Substrait references functions by extension URI
   + signature (`sum:dec`, `gt:date_date`, etc.). Spark and DuckDB mostly agree,
   but decimals/dates/string functions have edge cases — handled by
   all-or-nothing with loud `unsupported: X` errors.

## Error handling

- Translation hits an unsupported node → catch, report `unsupported: <node>`,
  skip the query (counts against coverage).
- Server parse/execute failure → Flight error status with a message, surfaced
  at the client.

## Milestones

1. **Walking skeleton.** C++ Flight server that echoes; Scala client that
   connects. No DuckDB yet.
2. **Scan-only round-trip.** `SELECT * FROM parquet_file` → Substrait → DuckDB →
   Arrow back. Proves risk #1.
3. **Operators.** Add filter, project, aggregate, then join — one hand-written
   query each; assert results match Spark.
4. **TPC-H.** Data generation + Q6, Q1, Q3; build the benchmark harness and the
   coverage table.
5. **Report.** Timings + breakdown + coverage write-up (the "C" goal).

## Testing

- **Unit:** translator produces expected Substrait for simple plans
  (scan, filter, project, aggregate, join).
- **Integration / correctness:** end-to-end queries; assert DuckDB results equal
  Spark results.
- **Coverage** is a reported metric, not a pass/fail gate.

## Explicitly out of scope (YAGNI)

- Distributed execution across multiple DuckDB servers.
- Partial offload / plan splitting with Spark fallback.
- Shipping data from Spark to DuckDB (Spark feeds DuckDB).
- Object-store / remote filesystem path resolution.
- Reconstructing results back into a Spark DataFrame for further Spark processing.
