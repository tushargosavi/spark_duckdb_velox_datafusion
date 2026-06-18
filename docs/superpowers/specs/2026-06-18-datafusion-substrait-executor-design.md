# DataFusion Substrait Executor (Flight server)

**Date:** 2026-06-18
**Status:** Approved design, pending implementation plan
**Goal:** Benchmark comparison — run the same Spark→Substrait plans through
DataFusion as an alternative engine, alongside DuckDB and native Spark.

## Summary

Add a second offload backend: a standalone **Rust DataFusion** server that
speaks the same Arrow Flight protocol as the existing C++ DuckDB server. It
receives a Substrait `Plan` protobuf as a Flight `Ticket`, consumes it into a
DataFusion `LogicalPlan`, executes it end-to-end against Parquet on the local
filesystem, and streams Arrow record batches back.

The Flight protocol is the contract. The Scala translator (`SubstraitTranslator`)
and client (`FlightSender`) are already backend-agnostic — they send Substrait
proto bytes to a host/port and read Arrow batches back. **No translator/client
code changes are required.** This work is a new server plus a parameterized test
harness so the existing suites can run against either engine.

This stays a single-node POC: no distribution, no partial offload, no Spark
fallback — same constraints as the DuckDB path.

## Scope decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Primary goal | Benchmark comparison | Same plans, alternative engine, side-by-side timing |
| Deployment | Standalone Rust server (not embedded) | Faithful "send IR to a service" model; matches DuckDB |
| Engine selection | Separate fixed ports — DuckDB `33333`, DataFusion `33334` | Both run simultaneously; client picks by host/port |
| Build / deps | Standard Cargo crate from crates.io | DataFusion is pure Rust; builds cleanly, no vendoring |
| Scan resolution | Consume `ReadRel`/`LocalFiles` paths from the plan | Stateless server, same as DuckDB; registration fallback if needed |
| First increment | Basic round-trips (scan, filter+project, aggregate, join) | Prove parity before extending to TPC-H |
| Unsupported plans | Fail loudly; document gaps | Coverage gaps become benchmark data |

## Architecture

```
Spark → SubstraitTranslator (proto bytes) ──Flight Ticket──▶ [ engine server ] ──Arrow stream──▶ FlightSender
                                                            ├─ duckdb-server      :33333 (C++,  exists)
                                                            └─ datafusion-server  :33334 (Rust, NEW)
```

Both servers are stateless: each request carries a complete Substrait plan whose
`ReadRel`s embed the parquet file paths. The server reads those paths from a
shared local filesystem and streams results back. No per-session state.

## New component: `datafusion-server/`

A Cargo crate parallel to `duckdb-server/`.

| Concern | DuckDB (C++, existing) | DataFusion (Rust, new) |
|---------|------------------------|------------------------|
| Flight server | `arrow::flight::server` | `arrow-flight` `FlightServiceServer` (tonic) |
| Request entry | `PlanService::DoGet` | `impl FlightService::do_get` |
| Decode plan | raw bytes → `from_substrait(?)` | `prost::Message::decode` → `substrait::proto::Plan` |
| Consume plan | (DuckDB substrait ext) | `datafusion_substrait::logical_plan::consumer::from_substrait_plan(&state, &plan)` → `LogicalPlan` |
| Execute | `SELECT * FROM from_substrait(?)` | `ctx.execute_logical_plan(plan).await?.collect().await?` |
| Result → wire | DuckDB chunks → Arrow C-data → `RecordBatchStream` | `Vec<RecordBatch>` → `FlightDataEncoderBuilder` |
| Listens on | `0.0.0.0:33333` | `0.0.0.0:33334` |

### Files

- `datafusion-server/Cargo.toml` — dependencies and the binary target.
- `datafusion-server/src/main.rs` — tokio runtime, build `SessionContext`,
  bind the Flight server to `0.0.0.0:33334` (port overridable via env var).
- `datafusion-server/src/plan_service.rs` — the `FlightService` impl. Core is
  `do_get`: ticket bytes → decode → consume → execute → encode Arrow stream.
  Errors map to `tonic::Status` with the engine error message.

### Dependencies (crates.io, system Rust 1.94)

`datafusion`, `datafusion-substrait`, `arrow-flight`, `arrow`, `tonic`,
`tokio`, `prost`, `futures`. Pin compatible versions in `Cargo.toml`; the
`datafusion` and `datafusion-substrait` versions must match, and their bundled
`arrow`/`substrait` versions drive the `arrow-flight`/`prost` choices.

## The one real technical risk: scan resolution

Spark emits each parquet scan as a Substrait `ReadRel` with `LocalFiles`
(file paths embedded in the plan). DuckDB's `from_substrait` reads those paths
directly with zero server-side registration. DataFusion must do the same.

- **Primary approach:** rely on `datafusion-substrait`'s built-in `LocalFiles`
  consumer, which builds a parquet listing scan from the embedded path. If this
  works, the server is fully stateless, identical to DuckDB.
- **Fallback (only if the consumer rejects Spark's `LocalFiles` shape):** before
  consuming, walk the decoded plan, extract each `ReadRel`'s file path, and
  `ctx.register_parquet(name, path, ParquetReadOptions::default())` so the
  consumer resolves the scan as a `NamedTable`. Still stateless per request.

Start with the primary; add the fallback only if a basic round-trip fails. The
implementation plan must verify the actual `ReadRel` shape Spark emits (dump one
decoded plan) before assuming either path.

## Harness / test integration

The existing `RoundTripSupport` trait boots one DuckDB server on a fixed port and
compares offloaded results against Spark. Parameterize it by **engine**:

- An `OffloadEngine` abstraction = (server executable/launch command, port).
  Two instances: `DuckDb` (`../duckdb-server/build/flight_server`, 33333) and
  `DataFusion` (`../datafusion-server/target/release/datafusion-server`, 33334).
- `RoundTripSupport` boots the selected engine in `beforeAll` and exposes the
  same `assertOffloadMatchesSpark(df)` against that engine's port.
- Existing IT suites (`ScanRoundTripIT`, `FilterProjectIT`, `AggregateIT`,
  `JoinIT`) run against **both** engines. Mechanism (e.g. a test mixin or a
  parameterized base) chosen in the plan; the constraint is that adding the
  DataFusion engine must not regress the DuckDB runs, and both must be runnable.
- `OffloadQuery` already accepts `-Doffload.port`, so the ad-hoc runner needs no
  code change to target DataFusion.

A `bin/` wrapper (parallel to the DuckDB build/run path) builds and launches the
DataFusion server.

## Scope — first increment

In scope:
1. `datafusion-server` crate: Flight server, `do_get` plan execution, port 33334.
2. Scan resolution working for Spark's `LocalFiles` plans.
3. Round-trip parity against Spark for: parquet scan, filter+project, aggregate,
   join (the four basic IT suites the DuckDB path already passes).
4. Engine-parameterized `RoundTripSupport` running those suites on both engines.
5. A self-contained Rust unit test (temp parquet → known Substrait plan →
   assert batches), mirroring `test_execute_substrait.cpp`.

Out of scope (deferred to a follow-up once basics pass):
- TPC-H query coverage and benchmark-timing integration against DataFusion.
- Dependency vendoring / offline builds.
- Any change to `SubstraitTranslator` or `FlightSender`.

## Testing

- **Rust unit:** `cargo test` in `datafusion-server` — decode a known plan over a
  temp parquet, execute, assert the resulting batches. Self-contained, no Spark.
- **Scala e2e:** the four basic IT suites run against port 33334 and assert
  offloaded rows equal Spark rows (order-independent), proving parity.

## Success criteria

The four basic IT suites pass against the DataFusion server (port 33334) with the
same Spark-vs-offload value comparison they already pass against DuckDB, and the
DuckDB runs are unaffected.
