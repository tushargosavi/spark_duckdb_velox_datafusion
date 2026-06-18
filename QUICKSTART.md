# Quickstart — run Spark queries offloaded to DuckDB

This walks through launching the C++ DuckDB Flight server and running a Spark SQL
query on **your own Parquet data**, executed in DuckDB and returned to the JVM.

Pipeline: your Spark SQL → optimized logical plan → Substrait → Arrow Flight →
DuckDB executes against your Parquet → Arrow results back.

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

Build the server:
```bash
cd duckdb-server
cmake -B build            # DUCKDB_DIR defaults to ../third_party/duckdb143
cmake --build build
```

## 1. Launch the server

```bash
./duckdb-server/build/flight_server
# -> flight_server listening on grpc://0.0.0.0:33333
```

Leave it running. It opens DuckDB, loads the (unsigned) substrait extension, and
serves Arrow Flight on port 33333. Stop it with Ctrl-C.

## 2. Run a query on your own data

Use the helper script (the server must be running):

```bash
bin/offload-query.sh <parquet-path> "<spark-sql>" [host] [port]
```

**How your data becomes tables:**
- If `<parquet-path>` is a **directory of `name.parquet` files**, each is
  registered as a temp view named `name`. (This is what `tpchgen-cli` produces,
  and what the example below uses.)
- If `<parquet-path>` is a **single `.parquet` file** (or a Spark-written
  part-directory containing `_SUCCESS`/`part-*`), it is registered as one view
  named `data`.

### Example (verified)

```bash
bin/offload-query.sh bench/data/sf1 \
  "SELECT l_returnflag, count(*) AS c, round(sum(l_quantity),2) AS qty
   FROM lineitem GROUP BY l_returnflag ORDER BY l_returnflag"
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
bin/tpch-query.sh <1-22> [scale-factor]      # default scale-factor = 1
# e.g.
bin/tpch-query.sh 7        # Q7 on SF1
bin/tpch-query.sh 1 10     # Q1 on SF10
```
It prints the query text, then the offloaded result and timing. 17 of the 22
queries offload today; see `docs/superpowers/coverage.md` for the 5 known gaps.

## 3. What works

Verified end-to-end (Spark → DuckDB) and matching Spark results: table scans,
filters, projections, decimal/date predicates, `GROUP BY`, `sum`/`avg`/`count`,
multi-table joins, `ORDER BY`, and `LIMIT`. See `docs/superpowers/coverage.md`.

If a query uses a construct that doesn't translate, the tool prints
`NOT OFFLOADABLE (translation failed): ...` and exits non-zero — nothing silently
falls back to Spark (offload is all-or-nothing by design).

## Notes & troubleshooting

- **Shared filesystem:** the server reads the Parquet files *itself*, by the
  absolute path embedded in the plan. Server and client must see the same paths
  (true on one machine; for remote servers the paths must match on the server).
- **JDK:** Spark 3.5 needs Java 8/11/17. The script uses Temurin 17 and sets the
  `--add-opens` flags Spark requires on JDK 17.
- **`Address already in use`** on launch means a server is already on 33333:
  `pkill -x flight_server`, then relaunch.
- **Custom extension path:** set `SUBSTRAIT_EXTENSION_PATH` before launching the
  server to load the extension from elsewhere.
- **Under the hood**, the script runs `mvn compile exec:java` on
  `offload.OffloadQuery`, which calls `SubstraitTranslator.toProtoBytes(df)` then
  `FlightSender.sendAndCollectRows(...)` — the same building blocks the tests use.
