# Quickstart — run Spark queries offloaded to DuckDB, DataFusion, or Velox

This walks through launching an Arrow Flight backend and running a Spark SQL
query on **your own Parquet data**, executed in the backend engine and returned
to the JVM.

Pipeline: your Spark SQL → optimized logical plan → Substrait → Arrow Flight →
engine executes against your Parquet → Arrow results back.

Four backends are supported:
- **DuckDB** (C++ server on `:33333`) — original backend.
- **DataFusion** (Rust server on `:33334`) — second engine; benchmark target.
- **Velox** (C++ server on `:33335`) — third engine; custom Substrait→Velox
  translator (Velox has no in-tree Substrait consumer anymore).
- **Zig SQL engine** (C++ server on `:33336`) — fourth engine; a thin Flight
  shell over `sql_engine_zig`'s C API, with the Substrait consumer inside that
  engine.

## 0. One-time setup

You need (see `VERSIONS.md` for why these exact pieces):

1. **System Arrow C++ ≥ 19 with Flight**, CMake ≥ 3.25, a C++20 compiler.
2. **DuckDB 1.4.3 + the substrait extension**, vendored at `third_party/duckdb143/`
   (`duckdb.h`, `libduckdb.so`, `substrait.duckdb_extension`). Build the extension
   from source (`substrait-io/duckdb-substrait-extension`, `duckdb` submodule
   v1.4.3: `GEN=ninja make release`) and copy those three files in. See the
   "vendor DuckDB" section of `README.md`.
3. **Temurin JDK 17 + Maven** for the Spark side. The helper script defaults
   `JAVA_HOME` to `~/.sdkman/candidates/java/17.0.19-tem`; override `JAVA_HOME`
   if yours differs.
4. **Rust + Cargo** if you want to run the DataFusion backend.
5. **A Velox build** if you want the Velox backend: `bin/build-velox.sh` clones
   the pinned checkout into `third_party/velox`; the first `bin/velox-server.sh`
   compiles all of Velox (~30-60 min, needs its C++ deps — folly/fizz/wangle/
   fbthrift etc. — installed, e.g. under `~/.local`).
6. **A `sql_engine_zig` checkout and Zig 0.16** if you want the Zig backend. It
   is expected as a sibling directory (`../sql_engine_zig`); set
   `SQL_ENGINE_ZIG_DIR` if it lives elsewhere. `bin/zig-server.sh` builds both
   the engine's static library and the server.

Build the servers:
```bash
# DuckDB
cd duckdb-server
cmake -B build            # DUCKDB_DIR defaults to ../third_party/duckdb143
cmake --build build

# DataFusion
cd datafusion-server
cargo build --release

# Velox (first build is long)
bin/build-velox.sh
bin/velox-server.sh   # Ctrl-C once it prints "listening" if you only wanted the build

# Zig SQL engine
bin/zig-server.sh     # Ctrl-C once it prints "listening" if you only wanted the build
```

## 1. Launch a server

Pick a backend. Leave it running; stop with Ctrl-C.

### DuckDB (port 33333)

```bash
./duckdb-server/build/flight_server
# -> flight_server listening on grpc://0.0.0.0:33333
```

It opens DuckDB, loads the (unsigned) substrait extension, and serves Arrow
Flight on port 33333.

### DataFusion (port 33334)

```bash
bin/datafusion-server.sh
# -> datafusion flight_server listening on grpc://0.0.0.0:33334
```

This builds `datafusion-server` if needed and runs it. The port can be overridden
with `DATAFUSION_FLIGHT_PORT`.

### Velox (port 33335)

```bash
bin/velox-server.sh
# -> velox_server listening on grpc://0.0.0.0:33335
```

This configures/builds `velox-server` if needed and runs it. The port can be
overridden with `VELOX_FLIGHT_PORT`.

### Zig SQL engine (port 33336)

```bash
bin/zig-server.sh
# -> zig_server listening on grpc://0.0.0.0:33336
```

This rebuilds the engine's static library (`zig build lib` in the sibling
`sql_engine_zig` checkout), then configures/builds `zig-server` and runs it.
Overrides: `ZIG_FLIGHT_PORT` for the port, `ZIG_ENGINE_THREADS` for the worker
count (0 = one per core), `ZIG_ENGINE_MEMORY_LIMIT_MB` to cap the address space so a
runaway query fails cleanly rather than killing the server,
`SQL_ENGINE_JOIN_BUILD_BUDGET_MB` to make the engine run a hash join whose build
side would exceed that many MB in several partition passes (slower, bounded
memory), and `ZIG_PATH_PREFIX_FROM` / `ZIG_PATH_PREFIX_TO` to
rewrite a leading path prefix when a plan's embedded absolute paths differ from
where this server sees the same data.

## 2. Run a query on your own data

Use the helper script (a server must be running):

```bash
bin/offload-query.sh <parquet-path> "<spark-sql>" [host] [port]
```

The default host/port is `127.0.0.1 33333` (DuckDB). To target DataFusion, pass
`127.0.0.1 33334`; for Velox, `127.0.0.1 33335`; for the Zig engine,
`127.0.0.1 33336`. Same client, same SQL, same data — different engine.

**How your data becomes tables:**
- If `<parquet-path>` is a **directory of `name.parquet` files**, each is
  registered as a temp view named `name`. (This is what `tpchgen-cli` produces,
  and what the example below uses.)
- If `<parquet-path>` is a **single `.parquet` file** (or a Spark-written
  part-directory containing `_SUCCESS`/`part-*`), it is registered as one view
  named `data`.

### Example (verified)

```bash
# DuckDB (default port)
bin/offload-query.sh bench/data/sf1 \
  "SELECT l_returnflag, count(*) AS c, round(sum(l_quantity),2) AS qty
   FROM lineitem GROUP BY l_returnflag ORDER BY l_returnflag"

# DataFusion (same SQL, different port)
bin/offload-query.sh bench/data/sf1 \
  "SELECT l_returnflag, count(*) AS c, round(sum(l_quantity),2) AS qty
   FROM lineitem GROUP BY l_returnflag ORDER BY l_returnflag" \
  127.0.0.1 33334
```
Output:
```
Registered views: orders, nation, lineitem, customer, region, part, supplier, partsupp
l_returnflag	c	qty
---	---	---
A	1478493	37734107.00
N	3043852	77624935.00
R	1478870	37719753.00

3 rows  (translate=1056ms, duckdb exec+transport=296ms)
```

### Your own single file

```bash
bin/offload-query.sh /path/to/my_table.parquet \
  "SELECT category, count(*) FROM data GROUP BY category"
```
(`data` is the view name for a single-file/part-dir input.)

## 2b. Run a single TPC-H query (by number)

The 22 official TPC-H queries live in `bench/tpch/qNN.sql`. To run one offloaded
and check its result manually (after generating data with `bench/gen_tpch.sh`):

```bash
bin/tpch-query.sh <1-22> [scale-factor] [host] [port]      # default port 33333 (DuckDB)
# e.g.
bin/tpch-query.sh 7                          # Q7 on SF1 via DuckDB
bin/tpch-query.sh 1 10                       # Q1 on SF10 via DuckDB
bin/tpch-query.sh 1 1 127.0.0.1 33334        # Q1 via DataFusion
bin/tpch-query.sh 1 1 127.0.0.1 33335        # Q1 via Velox
bin/tpch-query.sh 1 1 127.0.0.1 33336        # Q1 via the Zig engine
```
It prints the query text, then the offloaded result and timing. Coverage differs
by engine: DuckDB offloads 17/22 queries; DataFusion offloads 19/22. See
`docs/superpowers/coverage.md` for the known gaps.

## 3. What works

Verified end-to-end and matching Spark results: table scans, filters,
projections, decimal/date predicates, `GROUP BY`, `sum`/`avg`/`count`, multi-table
joins, `ORDER BY`, and `LIMIT`. See `docs/superpowers/coverage.md` for the
per-engine coverage table (DuckDB vs DataFusion).

If a query uses a construct that doesn't translate, the tool prints
`NOT OFFLOADABLE (translation failed): ...` and exits non-zero — nothing silently
falls back to Spark (offload is all-or-nothing by design).

## Notes & troubleshooting

- **Shared filesystem:** the server reads the Parquet files *itself*, by the
  absolute path embedded in the plan. Server and client must see the same paths
  (true on one machine; for remote servers the paths must match on the server).
- **JDK:** Spark 3.5 needs Java 8/11/17. The script uses Temurin 17 and sets the
  `--add-opens` flags Spark requires on JDK 17.
- **`Address already in use`** on launch means a server is already on that port:
  `pkill -x flight_server` (DuckDB), `pkill -x datafusion-server` (DataFusion),
  `pkill -x velox_server` (Velox), or `pkill -x zig_server` (Zig), then relaunch.
- **Custom extension path:** set `SUBSTRAIT_EXTENSION_PATH` before launching the
  server to load the extension from elsewhere.
- **Under the hood**, the script runs `mvn compile exec:java` on
  `offload.OffloadQuery`, which calls `SubstraitTranslator.toProtoBytes(df)` then
  `FlightSender.sendAndCollectRows(...)` — the same building blocks the tests use.
