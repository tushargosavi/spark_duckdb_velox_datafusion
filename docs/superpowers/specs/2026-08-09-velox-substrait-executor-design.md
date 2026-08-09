# Velox Substrait Executor (Flight server)

**Date:** 2026-08-09
**Status:** Approved design, pending implementation plan
**Goal:** Benchmark comparison — run the same Spark→Substrait plans through
Velox as a third engine, alongside DuckDB, DataFusion, and native Spark.

## Summary

Add a third offload backend: a standalone **C++ Velox** server that speaks the
same Arrow Flight protocol as the existing DuckDB (`:33333`) and DataFusion
(`:33334`) servers. It receives a Substrait `Plan` protobuf as a Flight
`Ticket`, translates it into a Velox `PlanNode` tree with a **custom, scoped
Substrait→Velox translator**, executes it against Parquet on the local
filesystem, and streams Arrow record batches back.

The Flight protocol is the contract. `SubstraitTranslator` and `FlightSender`
are backend-agnostic; **no translator/client code changes are required.** This
work is a new server plus one new entry in the engine-parameterized test
harness.

This stays a single-node POC: no distribution, no partial offload, no Spark
fallback — same constraints as the other two backends.

## Why a custom translator

Velox deleted its in-tree `velox/substrait` consumer in 2024
(facebookincubator/velox#8895); `velox/substrait` returns 404 on current main.
The maintained Substrait→Velox conversion lives inside Apache Gluten, but it is
coupled to Gluten's runtime (memory managers, backend init) and consumes
Gluten's own Substrait dialect (composite function signatures, Gluten split
conventions) — not what the io.substrait `spark35` v0.93 producer emits.
Alternatives considered and rejected:

| Option | Verdict |
|--------|---------|
| Pin a pre-2024 Velox that still has `velox/substrait` | Abandoned module, older Substrait dialect than our producer, 2+ year old engine defeats the benchmark goal |
| Extract Gluten's converter | Large extraction surgery **plus** a dialect mismatch with our plans |
| **Custom scoped translator against current Velox** | **Chosen** — ~1–2k lines of C++ for basic-IT coverage, full control, grows incrementally toward TPC-H. Fills the same role `rewrite.rs` fills for DataFusion. |

## Scope decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Primary goal | Benchmark comparison | Same plans, third engine, side-by-side timing |
| Deployment | Standalone C++ server (not embedded) | Matches DuckDB/DataFusion "send IR to a service" model |
| Engine selection | Fixed port `33335` (`VELOX_FLIGHT_PORT` override) | All three engines can run simultaneously; client picks by host/port |
| Velox dependency | Pinned checkout in `third_party/velox` (gitignored), built once by script | Repo-contained and reproducible, like `third_party/duckdb143`; no prebuilt libvelox exists |
| Plan consumption | Custom Substrait→Velox translator in the server | See "Why a custom translator" |
| Scan resolution | `ReadRel`/`LocalFiles` paths from the plan → Hive connector splits | Stateless server, shared filesystem, same as the other backends |
| First increment | Basic round-trips (scan, filter+project, aggregate, join) | Prove parity before extending to TPC-H |
| Unsupported plans | Fail loudly; document gaps | Coverage gaps become benchmark data |

## Architecture

```
Spark → SubstraitTranslator (proto bytes) ──Flight Ticket──▶ [ engine server ] ──Arrow stream──▶ FlightSender
                                                            ├─ duckdb-server      :33333 (C++,  exists)
                                                            ├─ datafusion-server  :33334 (Rust, exists)
                                                            └─ velox-server       :33335 (C++,  NEW)
```

All servers are stateless: each request carries a complete Substrait plan whose
`ReadRel`s embed the parquet file paths. The server reads those paths from a
shared local filesystem and streams results back. No per-session state.

## New component: `velox-server/`

A C++20 CMake project parallel to `duckdb-server/`.

| Concern | DuckDB (existing) | Velox (new) |
|---------|-------------------|-------------|
| Flight server | `arrow::flight::FlightServerBase` | same |
| Request entry | `PlanService::DoGet` | same pattern |
| Decode plan | raw bytes → `from_substrait(?)` | protoc-generated `substrait::Plan::ParseFromArray` |
| Consume plan | DuckDB substrait extension | custom `substrait_to_velox` translator → `core::PlanNode` tree |
| Execute | `SELECT * FROM from_substrait(?)` | `exec::Task` serial mode (`Task::next()` loop) |
| Result → wire | DuckDB chunks → Arrow C-data | `RowVector` → `exportToArrow` (C-ABI bridge) → `ImportRecordBatch` → `RecordBatchStream` |
| Listens on | `0.0.0.0:33333` | `0.0.0.0:33335` |

### Files

- `velox-server/CMakeLists.txt` — links the Velox build tree
  (`third_party/velox`) plus the same system Arrow/ArrowFlight duckdb-server
  uses; protoc step for the vendored Substrait protos.
- `velox-server/proto/substrait/…` — vendored Substrait `.proto` files
  (matching the io.substrait v0.93 spec version), compiled at build time.
- `src/main.cpp` — one-time Velox init (memory manager, register Presto scalar
  and aggregate functions, Hive connector, native parquet reader factory), bind
  Flight server to `0.0.0.0:33335`.
- `src/plan_service.{hpp,cpp}` — `DoGet` only: ticket bytes → execute →
  `RecordBatchStream`. Near-copy of the DuckDB one.
- `src/substrait_to_velox.{hpp,cpp}` — the translator (below).
- `src/execute_substrait.{hpp,cpp}` — run the translated plan, collect
  `RowVector` batches, export to an `arrow::Table`.
- `bin/build-velox.sh` — clone Velox at the pinned commit if absent, build a
  minimal release config (parquet on, tests off).
- `bin/velox-server.sh` — build velox-server and launch it.

## Translator design (`substrait_to_velox`)

Input: a `substrait.Plan` decoded from the ticket. Output: a
`core::PlanNodePtr` tree plus, per scan node, the `HiveConnectorSplit`s to
feed the `Task`.

**Function resolution.** Resolve `extension_uris`/`extension_functions`
anchors to names (e.g. `gte:date_date`), strip the signature suffix, then map
through a static table to Velox's Presto-dialect names (`add`→`plus`,
`equal`→`eq`, `and`/`or`/`not`→special forms; aggregates
`sum`/`count`/`avg`/`min`/`max` pass through). Unknown function → loud error
naming the function.

**Type mapping.** `i8..i64`→`TINYINT..BIGINT`, `fp32`/`fp64`→`REAL`/`DOUBLE`,
`string`→`VARCHAR`, `bool`→`BOOLEAN`, `date`→`DATE`,
`decimal(p,s)`→`DECIMAL(p,s)`, `timestamp`→`TIMESTAMP`. Nullability is
dropped (Velox types don't carry it).

**Expressions** become typed Velox expression trees directly — no SQL-string
round-trip: field reference → `FieldAccessTypedExpr` resolved against the
input row type; literal → `ConstantTypedExpr`; scalar function →
`CallTypedExpr`; cast → `CastTypedExpr`; if/then → `IF`/`SWITCH` special form.

**Relations.**

| Substrait | Velox | Notes |
|-----------|-------|-------|
| `ReadRel` + `LocalFiles` | `TableScanNode` (Hive connector, parquet) | `RowType` from `base_schema`; file item → one split; directory item → enumerate the directory's `*.parquet` files into N splits; strip `file://`. Same file/folder shapes `rewrite.rs` handles for DataFusion. |
| `FilterRel` | `FilterNode` | |
| `ProjectRel` | `ProjectNode` | Substrait `emit` remapping handled generally — the Spark producer uses it heavily. |
| `AggregateRel` | `AggregationNode` (step = single) | Grouping keys are field refs (Spark pre-projects complex keys); measures → aggregate calls. |
| `JoinRel` | `HashJoinNode` | Split condition into equi-key conjuncts (keys) + residual filter. Inner/left/right/full/semi/anti. No equi-keys → `NestedLoopJoinNode`. |
| `FetchRel` / `SortRel` | `LimitNode` / `OrderByNode` | Cheap to include; needed for TPC-H later. |
| `RelRoot.names` | final rename `ProjectNode` | Output column names match what `FlightSender` expects. |

The dumped Substrait JSON plans in `bench/` are the ground truth for the exact
shapes the io.substrait 0.93 `spark35` producer emits; the implementation
validates against those, not the spec in the abstract.

## Execution and results

- Translated tree → `core::PlanFragment` → `exec::Task` in **serial mode**:
  add all scan splits up front (`addSplit` + `noMoreSplits`), then drain
  `Task::next()` into `RowVector` batches. Serial mode needs no driver thread
  pool and avoids depending on Velox test-utils libraries.
- One Velox memory pool per request, released after the stream completes.
- Each `RowVector` → `exportToArrow` → `arrow::ImportRecordBatch` →
  `arrow::Table` → the existing `OwningReader` + `RecordBatchStream` pattern.

## Error handling

Translation failures (unknown function, unsupported rel) and Velox runtime
exceptions are caught at the `DoGet` boundary and returned as a Flight error
carrying the engine message. Fail loudly; gaps become benchmark data.

## Harness / test integration

- `OffloadEngine.scala` gains
  `Velox("velox", "../velox-server/build/velox_server", 33335)`, added to the
  `all` map and default selection. The existing suites (`ScanRoundTripIT`,
  `FilterProjectIT`, `AggregateIT`, `JoinIT`) then run against Velox via the
  existing `RoundTripSupport` boot mechanism.
- `bin/velox-server.sh` parallels `bin/datafusion-server.sh`.
- `OffloadQuery` already accepts `-Doffload.port`; no change for ad-hoc runs.

## Testing

- **C++ unit:** mirrors `test_execute_substrait.cpp` — load a dumped Substrait
  plan from `bench/` (protobuf JSON) or a fixture parquet + plan, run the full
  translate-and-execute path, assert values. No Spark, no Flight.
- **Scala e2e:** the four basic IT suites run against port 33335 and assert
  offloaded rows equal Spark rows (order-independent), proving parity.

## Known risks

1. **Protobuf symbol conflict** — Arrow Flight and Velox both link
   libprotobuf; both must resolve to one consistent protobuf. Resolve in the
   implementation plan (likely: build Velox against the same protobuf the
   system Arrow uses).
2. **Function/dialect mismatches** — exact Presto function names and the
   precise shapes the spark35 producer emits are verified empirically against
   the `bench/` plan dumps during implementation, with the mapping table
   extended as tests demand.
3. **Velox build cost** — first build ~30–60 min on 16 cores, 10–20+ GB disk.
   One-time; scripted by `bin/build-velox.sh` against a pinned commit.

## Scope — first increment

In scope:
1. `velox-server`: Flight server, `DoGet` plan execution, port 33335.
2. Custom translator covering scan/filter/project/aggregate/join (+ limit/sort
   opportunistically).
3. Round-trip parity vs Spark for the four basic IT suites.
4. `OffloadEngine` entry so the suites run against all three engines.
5. A self-contained C++ unit test for the translate-and-execute path.

Out of scope (deferred until basics pass):
- TPC-H query coverage and benchmark timing against Velox.
- Any change to `SubstraitTranslator` or `FlightSender`.
- Distribution, partial offload, Spark fallback.

## Success criteria

The four basic IT suites pass against the Velox server (port 33335) with the
same Spark-vs-offload value comparison they already pass against DuckDB and
DataFusion, and the existing engines' runs are unaffected.
