# Zig SQL Engine Substrait Executor (fourth Flight backend)

**Date:** 2026-09-09
**Status:** Proposed design, pending implementation plan
**Goal:** Run the same Spark→Substrait plans through the Zig SQL engine
(`~/devel/sql/sql_engine_zig`) as a fourth engine, alongside DuckDB,
DataFusion, Velox, and native Spark, with row-level parity and timing.

## Summary

Add `zig-server/`: a standalone Arrow Flight server on **`:33336`** that speaks
the same protocol as the other three backends. It receives a Substrait `Plan`
as the Flight `Ticket`, translates it into the Zig engine's `LogicalPlan`, runs
it through the engine's existing morsel/volcano executor against Parquet on the
local filesystem, and streams Arrow record batches back.

The split is the same as `duckdb-server`: a **thin C++ Flight shell** (Arrow
Flight + protobuf, ~150 lines, near-copy of `duckdb-server/src`) and the
**engine behind a C API**. The Zig engine grows three things: a C-ABI static
library target, an Arrow C Data Interface exporter, and a Substrait→`LogicalPlan`
translator. The translator fills the role `substrait_to_velox.cpp` fills for
Velox and `rewrite.rs` fills for DataFusion.

`SubstraitTranslator` and `FlightSender` stay untouched; the harness gains one
`OffloadEngine` entry. Single-node POC, all-or-nothing offload, no Spark
fallback — same constraints as the other backends.

## What the Zig engine has today (survey 2026-09-09)

| Concern | State | Pointer |
|---|---|---|
| Build | Zig 0.16, `build.zig` with ~50 named modules; **no library artifact, no `export fn`** | `build.zig:113` (CLI), no `.zon` |
| Entry point | `query.runSqlWithConfig(sql, tables, registry, diag, config)` → `QueryResult{schema, batches}` (materialized) | `src/query.zig:157` |
| Batches | Columnar `RecordBatch{columns: []Array}`; `Array` = bool/int/float/bigint/int128/double/string/date/timestamp/decimal(i128); **LSB-first validity bitmaps already match Arrow** | `src/columnar/array.zig:524` |
| Strings | Umbra/German strings (16-byte descriptors + data buffer) — **not** Arrow `Utf8`; needs an offsets conversion | `src/columnar/array.zig:236` |
| Arrow / gRPC / HTTP / sockets | **none** | — |
| Protobuf | hand-rolled wire reader for ORC metadata only | `src/parquet/orc/protobuf.zig:22` |
| Logical plan | 7 nodes: `bound_scan`, `subquery_scan`, `filter`, `project`, `cross_join`, `join{join_type: []const u8}`, `aggregate{group_by}`. **No Sort/Limit/Offset node**; ORDER BY/LIMIT applied post-hoc by `applyOrderByLimit`; aggregate calls live in the `project` above `aggregate` | `src/plan/logical_plan.zig:29`, `src/query.zig:585` |
| Expressions | `literal` (int/string/decimal/date/timestamp — **no bool/double literal**), `bound_column{table_ordinal, column_ordinal, data_type}`, `cast`, `case`, `unary`, `binary` (arith/compare/and/or/concat/**like**/ilike), `scalar_call`, `aggregate_call{sum,avg,min,max,count; distinct}` | `src/frontend/expr.zig:131` |
| Scalar functions | ~50: math, `substring/substr`, `upper/lower/length/concat`, `year/month/day`, `to_date`, `coalesce`, `nullif`… **missing `starts_with`, `ends_with`, `contains`** | `src/plan/function_registry.zig:25` |
| Tables | JSON catalog → `TableDef{files[], format}`; a **directory of `part-*.parquet` is already one table** (`discoverScanFiles`, Hive partition inference); runtime `physical.TableRegistry` keyed by table ordinal | `src/common/catalog.zig:564`, `src/plan/physical.zig:340` |
| Parquet | own reader; codecs **uncompressed/snappy/gzip only**; row-group stats + partition pruning; lazy per-row-group splits | `src/parquet/page_reader.zig:163` |
| Parallelism | morsel-driven worker pool (`ExecutionConfig.worker_pool`, reusable process-wide); 19/22 TPC-H shapes run on morsel pipelines, rest fall back to single-threaded volcano | `src/query.zig:36` |
| TPC-H via SQL | **22/22 at SF0.05**, value-matched against DuckDB (measured 2026-09-09 via `zig build difftest`; `docs/testing-and-benchmarking.md:67` still records the older 9/22) | `sql/tpch/qNN.sql` |

The last row matters twice over. The engine already answers all 22 TPC-H
queries correctly from SQL, so the executor is not the constraint. And Spark
hands us an **optimized, decorrelated** plan on top of that: `IN`/`EXISTS`
subqueries arrive as semi/anti joins, `INTERVAL` arithmetic is already
constant-folded into date literals, `EXTRACT` is a plain scalar call. Coverage
should therefore be bounded by translator completeness, not by engine features.

## Decisions

| Decision | Choice | Rationale |
|---|---|---|
| Flight transport | **C++ shell** (`arrow::flight::FlightServerBase`), copy of `duckdb-server` | Zig has no gRPC/HTTP2; writing one is out of scope for a benchmark. System Arrow 25 + Flight already used by two servers |
| Engine boundary | **C API** exported from a Zig static library (`libsqlengine.a` + hand-written `sqlengine.h`) | Zig `export fn` is first-class; mirrors the DuckDB C-API pattern; keeps all engine logic in the engine repo |
| Result transport | **Arrow C Data Interface** (`ArrowSchema`/`ArrowArray`) → `arrow::ImportRecordBatch` | Exactly what `execute_substrait.cpp` does for DuckDB; validity bitmaps already Arrow-compatible |
| Plan transport into Zig | **Protobuf JSON** (`MessageToJsonString` in the shell, `std.json` in Zig) | No protobuf decoder in Zig; JSON is a few KB per plan; and `bench/tpch/plans/*.substrait.json` are already this exact format, so **Zig unit tests run all 22 plans with no Spark/Flight** |
| Substrait consumer | **Custom translator in Zig** (`src/substrait/`), emits typed `LogicalPlan` + `Expression` directly, skipping the SQL parser | Same reasoning as the Velox spec; SQL-text generation was rejected (loses the point, hits parser gaps) |
| Port | `33336`, `ZIG_FLIGHT_PORT` override | All four engines can run at once |
| Engine location | Sibling checkout, `SQL_ENGINE_ZIG_DIR` (CMake var / env) defaulting to `../../sql_engine_zig`; pinned commit recorded in `VERSIONS.md` | Both repos live on this machine; same pattern as `DUCKDB_DIR` |
| State | Stateless per request (tables registered from `LocalFiles` paths each call); one process-wide worker pool | Same as the other backends |
| Unsupported constructs | Fail loudly naming the construct | Gaps become benchmark data |

## Architecture

```
Spark → SubstraitTranslator ──Flight Ticket (proto bytes)──▶ zig-server (C++)      :33336
                                                              │ Plan::ParseFromArray → MessageToJsonString
                                                              ▼
                                                    sqlz_execute_substrait_json(json)   ── C API, libsqlengine.a (Zig)
                                                              │ std.json → substrait.translate → LogicalPlan
                                                              │ physical.lower / morsel pipelines → batches
                                                              ▼
                                                    sqlz_result_next → ArrowArray ──▶ arrow::ImportRecordBatch
                                                              ▼
                                                    RecordBatchStream ──Arrow stream──▶ FlightSender
```

## Engine-side work (`sql_engine_zig`)

### 1. Library target + C API (`src/capi.zig`, `include/sqlengine.h`) — **landed** (sql_engine_zig-bv2)

`zig build lib` writes `zig-out/lib/libsqlengine.a` and `zig-out/include/sqlengine.h`.
The shipped surface is the sketch below plus three additions experience asked
for: `sqlz_engine_set_path_prefix` (a plan's embedded absolute paths need not
be where the server sees the same data), and `sqlz_result_row_count` /
`sqlz_result_column_count` for callers that only need a count.

Two properties the Flight server can rely on:

- **Exported batches outlive their result.** `arrow_export` copies buffers, so
  `sqlz_result_free` may be called as soon as the batches have been moved out.
  The C++ shell can therefore release the query's whole arena before it starts
  streaming.
- **One engine per process.** It owns the worker pool; requests are serialised
  on an internal mutex, so the handle is safe to share across gRPC threads.

`zig build capi-smoke` compiles `examples/capi_smoke.c` against the library and
runs it, which is the ABI gate: Zig's own tests can call the exported functions
but only a C compiler confirms that C agrees on layout and calling convention.

Verified: all 22 TPC-H plans run through the C API, and separately through a
C++ consumer that imports each result with `arrow::ImportSchema` +
`ImportRecordBatch` + `ValidateFull()` on Arrow 25 — the exact path
`zig-server`'s `DoGet` will take. Values were spot-checked against DuckDB.

The original sketch follows.

### 1a. Original sketch

`zig build lib -Doptimize=ReleaseFast` → `zig-out/lib/libsqlengine.a`. The root
module imports `query`, `plan/physical`, `common/catalog`, `common/source`,
`substrait/*`; it must **not** import `repl`/`main` (they pull in readline).

```c
typedef struct sqlz_engine sqlz_engine;
typedef struct sqlz_result sqlz_result;
sqlz_engine* sqlz_engine_open(uint32_t threads);           // 0 = all cores; owns the worker pool
int  sqlz_execute_substrait_json(sqlz_engine*, const char* json, size_t len,
                                 sqlz_result** out, char** err);   // 0 ok; err via sqlz_free
int  sqlz_result_schema(sqlz_result*, struct ArrowSchema* out);
int  sqlz_result_next(sqlz_result*, struct ArrowArray* out);       // 1 = batch, 0 = end, <0 error
void sqlz_result_free(sqlz_result*);
void sqlz_free(void*);
void sqlz_engine_close(sqlz_engine*);
```

First increment: the result is materialized (`QueryResult`), `sqlz_result_next`
walks its batches. Streaming through `pipeline.ResultSink.append` /
`PlanRunner.run(on_batch)` is a later optimization (all other backends also
materialize before streaming).

### 2. Arrow C Data export (`src/columnar/arrow_export.zig`)

| Engine `Array` | Arrow format | Notes |
|---|---|---|
| boolean | `b` | bit-packed already |
| int / bigint | `i` / `l` | |
| float / double | `f` / `g` | |
| date | `tdD` | days since epoch already |
| timestamp | `ts<u>:` | unit from `DataType.timestamp.unit` |
| decimal(p,s) | `d:p,s` | i128 little-endian, matches Arrow decimal128 |
| int128 | `d:38,0` | |
| string | `u` | **Umbra → offsets+data conversion**; use `U` (large) if data > 2 GiB |

Each exported `ArrowArray` owns malloc'd copies of its buffers and frees them in
`release`. Copying is simple and safe (the engine's batches live in a request
arena that dies with `sqlz_result_free`, while Arrow's importer keeps buffers
alive by calling `release` later). Zero-copy is a later optimization.

### 3. Substrait translator (`src/substrait/`) — **landed** (sql_engine_zig-m1x)

Shipped as `src/substrait/json.zig` (proto-JSON accessors) plus
`translate.zig` (the consumer); no separate `functions.zig` proved necessary.
All 22 dumped plans translate, execute, and match the engine's own SQL results
cell for cell. Three things differed from the design below:

- **No typed intermediate model.** The translator walks `std.json.Value`
  directly. Proto-JSON's `oneof`-as-single-key objects, omitted zero-valued
  fields (`{"structField":{}}` *is* column 0) and 64-bit-ints-as-strings all
  fight static structs, and the translator asks "which variant is set?" far
  more often than it asks for a fixed field.
- **Types come from the engine, not from Substrait.** Only `bound_column`
  types are filled from the base schema; `type_checker` and `cast_insert` then
  annotate exactly as they do for a parsed query. Reading Spark's declared
  `outputType` instead would have reintroduced the decimal-precision mismatch
  the Velox translator had to work around.
- **Two engine constraints originally forced materialisation, both since
  fixed in the engine (`sql_engine_zig-fni`).** The engine numbered a plan's
  columns once, globally, walking left before right, so any operator inside a
  join's right subtree read past the end of its own batch: filters under
  joins (q02/q11/q15/q17/q20/q22) and bushy join trees (q18). The first
  consumer worked around it by materialising every non-leaf join input.
  `physical.flattenPlan` now numbers each expression against its evaluating
  operator's own input, the morsel join chain accepts a filtered scan on
  either side, and the workaround is gone. Aggregates likewise stay inline
  (`project(aggregate(join))`, the engine's own shape) rather than becoming
  derived tables, which is what had kept every aggregate query's joins on the
  unspilled volcano path (`sql_engine_zig-7t1`); only an aggregate consumed
  by a join or another aggregate is wrapped.

The original design follows.

### 3a. Original design

**Decode.** `std.json` into a small typed model covering only what the
`spark35` 0.93 producer emits (validated against the 22 dumps): `extensions`
(anchor → name, signature suffix stripped), `relations[].root{input, names}`,
rels `read/filter/project/aggregate/join/cross/sort/fetch`, `common.emit`,
expressions `selection/literal/scalarFunction/cast/ifThen/singularOrList`,
types `bool/i8..i64/fp32/fp64/string/date/timestamp/decimal`. Proto-JSON
quirks to handle: int64 fields are strings, enums are strings, decimal literal
`value` is base64 of 16 little-endian bytes.

**Column resolution model.** Substrait references are positional
(`struct_field.field` into the input's flattened output). The engine's
`bound_column` addresses `(table_ordinal, column_ordinal)`. The translator
carries, per rel, an **output column map**: position → `Expression`.

| Substrait | Engine | Rule |
|---|---|---|
| `ReadRel` + `LocalFiles` | `bound_scan` at a fresh table ordinal | Synthesize a `TableDef{format=parquet, files=[path]}` from `base_schema` + items (`uri_file`/`uri_folder`, strip `file://`; folders already expand to part files). Column map = `bound_column(ordinal, i)` per base column. Reject `projection` masks and `filter` on the read (Spark emits neither) |
| `FilterRel` | `filter` | Predicate translated against the input map |
| `ProjectRel` | inline substitution | New map = input map ++ translated expressions, then `emit.outputMapping` applied. No engine node emitted unless it is the root (root emits a `project`) |
| `AggregateRel` | `subquery_scan(project(aggregate))` | Group-by exprs from `groupings` (single grouping only; GROUPING SETS → error); `measures` → `aggregate_call` items in the wrapping `project`. The derived table gets a fresh ordinal; map = its output columns. This matches how the engine's own analyzer materializes derived tables |
| `JoinRel` | `join{join_type}` | Map = left ++ right; `expression` becomes `on`. INNER/LEFT/LEFT_SEMI/LEFT_ANTI map to the engine's strings; RIGHT/FULL/null-aware NOT-IN → error in the first increment (none appear in TPC-H plans except one `LEFT`) |
| `CrossRel` | `cross_join` | |
| `SortRel` / `FetchRel` | post-hoc order/limit | Only accepted directly under the root (all Spark plans do this): translator returns `{plan, sort_keys, limit, offset}` and execution reuses `applyOrderByLimit`. Sort/fetch elsewhere → error. Adding real `sort`/`limit` logical nodes is a follow-up in the engine |
| `RelRoot.names` | output schema names | |

**Expressions / functions** (`functions.zig`, one static table):
`and/or/not` → `binary/unary`; `equal/not_equal/lt/lte/gt/gte/add/subtract/
multiply/divide` → `BinaryOp`; `is_null/is_not_null` → `UnaryOp`; `like` →
`BinaryOp.like`; `starts_with/ends_with/contains` → **new scalar functions** in
`function_registry` (or LIKE with an escaped pattern as a stopgap);
`extract(enum YEAR, x)` → `year(x)`; `substring` → `substring`;
`sum/count/avg/min/max` → `aggregate_call` (`distinct` flag honoured);
`cast` → `cast{to}`; `ifThen` → `case`; `singularOrList` → OR-of-`eq`.
Literals: `i32/i64` → integer, `string`, `date`, `decimal` → i128 + p/s;
`boolean`/`fp64` literals → error until `Literal` grows those variants (none in
TPC-H). Unknown function → error naming it.

**Types.** Every translated expression carries `data_type` from the Substrait
`output_type` / base schema so `physical.exprType` works without the SQL
analyzer. Spark's declared decimal precision for arithmetic must agree with the
engine's inference (the engine follows the Spark type-system spec, so this
should hold; the Velox translator needed a unification pass — verify on q01).

### 4. Execution entry (`src/query.zig`) — **landed** (sql_engine_zig-3fz)

The second half of `runSqlWithConfig` (subplan materialisation → morsel
dispatch → volcano fallback → terminal ORDER BY/LIMIT) is factored into a
shared `executeResolved`, reached from two public entry points:

```zig
pub fn executeLogicalPlan(
    a: std.mem.Allocator,
    plan: *logical_plan.LogicalPlan,   // typed; every expr carries data_type
    order_limit: OrderLimit,
    registry: *const physical.TableRegistry,
    diag: ?*errors.Diagnostic,
    config: ExecutionConfig,
) errors.EngineError!QueryResult
```

`tables` is not a parameter: it is only needed to re-analyze hidden ORDER BY
columns, which is a SQL-only concern, so it moved into the SQL side of the
internal `Terminal` union. The terminal clauses cross the boundary as

```zig
pub const OutputOrderItem = struct { column_ordinal: u16, descending: bool, nulls: NullsOrder };
pub const OrderLimit = struct { order_by: []const OutputOrderItem, limit: ?u64, offset: u64 };
```

so a translated `SortRel`/`FetchRel` addresses output columns by position, the
form Substrait already uses. An out-of-range position is `error.ColumnNotFound`.

Table registration still reuses the `main.zig` `loadTableData`/`registerTable`
pattern with the lazy parquet split path.

## Server-side work (`spark_duckdb_velox_datafusion`)

- `zig-server/CMakeLists.txt` — `find_package(Arrow)`, `find_package(ArrowFlight)`,
  `find_package(Protobuf)`; protoc over the **already vendored**
  `velox-server/proto/substrait` (shared, not copied); imports
  `${SQL_ENGINE_ZIG_DIR}/zig-out/lib/libsqlengine.a` + `include/sqlengine.h`.
- `src/main.cpp` — `sqlz_engine_open`, bind `0.0.0.0:33336`, print
  `zig_server listening on grpc://0.0.0.0:33336` (the harness only waits on the
  port, but keep the convention).
- `src/plan_service.{hpp,cpp}` — `DoGet` only, copy of the DuckDB one.
- `src/execute_substrait.{hpp,cpp}` — `ParseFromArray` → `MessageToJsonString`
  → `sqlz_execute_substrait_json` → import schema + batches → `arrow::Table`
  (same `OwningReader`/`RecordBatchStream` pattern).
- `test/test_execute_substrait.cpp` — load `bench/tpch/plans/q06.substrait.json`,
  run through the C API, assert the SF1 revenue (123141078.2283), mirroring the
  Velox unit test.
- `bin/zig-server.sh` — `zig build lib -Doptimize=ReleaseFast` in
  `SQL_ENGINE_ZIG_DIR`, then cmake configure/build, then exec.
- `spark-translator/src/test/scala/offload/OffloadEngine.scala` —
  `Zig("zig", "../zig-server/build/zig_server", 33336)`, added to `all` and the
  default selection.
- Docs: README (layout, build section, table row), QUICKSTART (port 33336),
  VERSIONS.md (Zig 0.16, engine commit pin), `docs/superpowers/coverage.md`
  (new column + per-query table after the sweep).

## Testing

1. **Zig unit (engine repo):** Arrow export round-trip per array type (build an
   `Array`, export, re-read the C structs); translator tests that load
   `bench/tpch/plans/qNN.substrait.json` and assert plan shape; execute-tests
   that run q01/q03/q06 against `data/tpch/sf0.05` and compare against the
   SQL path (`difftest` already provides DuckDB-verified answers). The dumps
   embed absolute SF1 paths under an old repo location
   (`/home/tushar/devel/spark_duckdb/...`), so the translator takes an optional
   path-prefix rewrite, used by tests to point at local data. Regenerating the
   dumps (`offload.DumpPlans`) also fixes the paths.
2. **C++ unit (`zig-server`):** one plan through the C API, no Flight.
3. **Scala e2e:** `ScanRoundTripIT`, `FilterProjectIT`, `AggregateIT`, `JoinIT`
   against `:33336`; then `TpchBenchmarkIT` with `-Doffload.engines=zig`.

## Known risks

1. ~~**Zig↔C++ link surface**~~ — resolved. The library sets
   `bundle_compiler_rt`, without which `g++`/`ld` fails on `undefined
   reference to __zig_probe_stack` (pulled in by std's debug and sort paths).
   Link it as `c++ server.cc libsqlengine.a -lpthread`. The lib root imports
   `query`/`substrait`/`table_loader` and never touches the REPL, so `readline`
   does not come along.
2. ~~**Arrow ownership**~~ — resolved in the export module: each top-level
   `ArrowSchema`/`ArrowArray` owns one arena freed by its `release`, children
   only mark themselves released, and all buffers are copied. Leak-checked in
   Zig tests and verified to survive destruction of the engine-side arena.
3. ~~**Decimal typing**~~ — did not arise. Because the consumer types
   expressions with the engine's own `type_checker` rather than with Spark's
   declared `outputType`, the Substrait and SQL paths infer identical decimal
   precision and scale on all 22 queries.
4. ~~**Executor gaps surface as coverage gaps**~~ — the sweep came in at 22/22,
   not short of it, because Spark hands over an already-optimised plan and the
   engine answers all 22 from SQL too. `starts_with`/`ends_with`/`contains`
   were added to the engine (sql_engine_zig-y7w). Still unsupported and failing
   loudly: RIGHT/FULL joins, GROUPING SETS, boolean and floating-point
   literals, correlated (outer) references, and `ReadRel` projection masks —
   none of which the Spark producer emits for TPC-H.
5. **Parquet codec** — the engine reads uncompressed/snappy/gzip only. Confirm
   `tpchgen-cli` output is snappy (its default) and that Spark-written part
   files in the IT suites are too (Spark default is snappy). ZSTD would need a
   decoder.
6. **Threading** — one worker pool shared across requests; the harness sends
   sequentially, but the C API should still serialize requests with a mutex
   until the pool is proven reentrant.

## Status (2026-09-09)

Every engine-side task is done: `sql_engine_zig-tc7` (Arrow export),
`sql_engine_zig-3fz` (non-SQL execution entry), `sql_engine_zig-y7w` (string
predicates), `sql_engine_zig-m1x` (Substrait consumer) and
`sql_engine_zig-bv2` (library + C API). All 22 TPC-H plans translate, execute
and import into Arrow C++ with values matching DuckDB.

What remains is entirely in **this** repo: the `zig-server` Flight shell on
port 33336, `bin/zig-server.sh`, the `OffloadEngine` entry, and then the
round-trip suites and benchmark.

## Scope — first increment

In scope:
1. Engine: `lib` target, C API, Arrow export (all types incl. strings).
2. Engine: Substrait JSON decode + translator for scan/filter/project/
   aggregate/join/cross + root-level sort/fetch; `starts_with`/`ends_with`/
   `contains`/`extract(YEAR)`.
3. `zig-server` Flight shell, `bin/zig-server.sh`, `OffloadEngine` entry.
4. Parity on the four basic IT suites; C++ unit test; Zig unit tests on dumps.

Out of scope (follow-ups): TPC-H sweep + SF1/SF10 timing tables (milestone 5),
zero-copy Arrow export, streaming results through `ResultSink`, native protobuf
decode, footer cache across requests, logical Sort/Limit nodes in the engine.

## Milestones

| # | Deliverable | Gate |
|---|---|---|
| 1 | `zig build lib` + C API skeleton + Arrow export | **Met 2026-09-09.** `zig build capi-smoke` links `examples/capi_smoke.c` against `libsqlengine.a`, runs a real Substrait plan against parquet and prints rows via `ArrowArray` |
| 2 | Substrait JSON decoder + translator + `executeLogicalPlan` | **Met 2026-09-09.** All 22 dumps run against `data/tpch/sf0.05`; every query matches the SQL path cell for cell, and the SQL path is DuckDB-verified 41/41 |
| 3 | `zig-server` + harness entry | `mvn -Doffload.engines=zig test` passes the four IT suites |
| 4 | TPC-H sweep | **Met.** 22/22 at SF1 with every result matching Spark under a 26 GB cap (Q18 after bushy join trees were absorbed into the morsel chain, `sql_engine_zig-4v0`). Table in `coverage.md` |
| 5 | Timings + follow-ups | SF1 timings recorded; SF10 run from the same harness, 15/22 under a 20 GB cap after column pruning, bushy-tree absorption and morsel derived tables (see `coverage.md`/`README.md`) |

## Success criteria

The four basic IT suites pass against the Zig server on port 33336 with the
same Spark-vs-offload value comparison the other three engines pass, the
existing engines are unaffected, and `TpchBenchmarkIT` produces a per-query
offloaded/not-offloaded picture for the Zig engine.
