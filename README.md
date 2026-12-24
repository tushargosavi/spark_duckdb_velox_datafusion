# spark_duckdb — Spark→Substrait→DuckDB offload POC + benchmark

Spark plans a query, we lift its optimized logical plan to Substrait, ship the
IR to a standalone C++ DuckDB Flight server, DuckDB executes it against Parquet,
and Arrow results stream back. See `docs/superpowers/specs/` for the design and
`docs/superpowers/plans/` for the implementation plan.

**Phase 1 status (Milestones 1–2): complete.** A Spark `spark.read.parquet(...)`
scan round-trips through Substrait → Arrow Flight → DuckDB and returns a row
count matching Spark.

## Layout
- `duckdb-server/` — C++ Arrow Flight server embedding DuckDB (C API).
- `datafusion-server/` — Rust Arrow Flight server executing Substrait via DataFusion.
- `bin/plan-bench.sh` — run one optimizer's plans on Velox, DuckDB and DataFusion
  to compare operators; see `docs/superpowers/plan-replay.md`.
- `velox-server/` — C++ Arrow Flight server executing Substrait via Velox
  (custom Substrait→Velox translator; see below).
- `zig-server/` — C++ Arrow Flight server executing Substrait via the Zig SQL
  engine (`sql_engine_zig`), reached through its C API.
- `spark-translator/` — Scala Flight client + Spark→Substrait translator.
- `build/` — Dockerfile for the build environment, plus scripts to run it.
- `third_party/duckdb156/` — DuckDB 1.5.6 C lib + substrait extension (gitignored; see below).
- `third_party/velox/` — Velox checkout pinned by `third_party/velox.commit`
  (gitignored; cloned by `bin/build-velox.sh`).
- `sql_engine_zig` — sibling checkout (not vendored); `bin/zig-server.sh` builds
  its static library. Override the location with `SQL_ENGINE_ZIG_DIR`.

## Versions
See `VERSIONS.md`. Key reality checks:
- DuckDB pinned to **1.5.6** with the matching prebuilt `substrait` community
  extension; the two must be the same version.
- DuckDB driven via its **C API** (modern Arrow interface, 1.4+).
- Arrow **C++ 27** (system) server interoperates with Arrow **Java 20** client.
- Scala/Spark build runs under **Temurin 17** (JDK 25 is the machine default).

## Build container
`build/Dockerfile` has every tool and library needed (Ubuntu 24.04, amd64). With Docker installed:
```bash
build/docker.sh build/build-all.sh            # build everything
build/docker.sh build/build-all.sh duckdb     # or selected components
build/docker.sh                               # interactive shell
```
The repo is mounted at its host path and files are written as your user. Binaries
link the container's libraries, so run them in the container too. Do not reuse
CMake `build/` directories configured outside it. Mount a `sql_engine_zig`
checkout by placing it alongside this repo or setting `SQL_ENGINE_ZIG_DIR`.

## Prerequisites (building without the container)
- CMake ≥ 3.25, a C++20 compiler, system Arrow 19+ with Flight
  (`find_package(Arrow)` + `find_package(ArrowFlight)`).
- Temurin 17 + Maven for the Scala side.

### One-time: vendor DuckDB 1.5.6 + the substrait extension
(Not needed in the build container, which has them in `/opt/duckdb`.)
```bash
mkdir -p third_party/duckdb156 && cd third_party/duckdb156
curl -fsSLO https://github.com/duckdb/duckdb/releases/download/v1.5.6/libduckdb-linux-amd64.zip
unzip libduckdb-linux-amd64.zip duckdb.h libduckdb.so
curl -fsSL https://community-extensions.duckdb.org/v1.5.6/linux_amd64/substrait.duckdb_extension.gz \
  | gunzip > substrait.duckdb_extension
```
The extension is unsigned; the server loads it with `allow_unsigned_extensions`
(override the path via `$SUBSTRAIT_EXTENSION_PATH`).

## Build & test

### C++ server (+ DuckDB substrait unit test)
```bash
cd duckdb-server
cmake -B build -DCMAKE_EXPORT_COMPILE_COMMANDS=ON   # DUCKDB_DIR defaults to $DUCKDB_DIR, then ../third_party/duckdb156
cmake --build build
ctest --test-dir build --output-on-failure          # self-contained parquet round-trip
./build/flight_server                               # serves grpc://0.0.0.0:33333
```

### Scala translator + end-to-end test
```bash
cd spark-translator
export JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem"   # Temurin 17
export PATH="$JAVA_HOME/bin:$PATH"
mvn test    # SubstraitTranslatorSpec (unit) + ScanRoundTripIT (boots the server, e2e)
```
The scalatest run passes JDK 17 `--add-opens` flags (configured in `pom.xml`)
required by Arrow and Spark.

### Rust DataFusion server (second engine)
```bash
cd datafusion-server
cargo build --release          # pulls datafusion + datafusion-substrait from crates.io
cargo test                     # self-contained Substrait round-trip unit test
./target/release/datafusion-server   # serves grpc://0.0.0.0:33334 (DATAFUSION_FLIGHT_PORT overrides)
```
The server is stateless: each Flight `do_get` carries a complete Substrait plan whose
parquet scans it reads directly. Spark writes parquet as a directory of `part-*` files,
so the server rewrites multi-file `LocalFiles` scans into registered parquet tables
before handing the plan to DataFusion's Substrait consumer.

### C++ Velox server (third engine)
```bash
bin/build-velox.sh             # clone Velox at the pinned commit (third_party/velox.commit)
bin/velox-server.sh            # configure + build (first build ~30-60 min) + serve :33335
```
Velox deleted its in-tree Substrait consumer in 2024, so `velox-server` carries a
**custom scoped Substrait→Velox translator** (`src/substrait_to_velox.cpp`):
scan/filter/project/aggregate/join/sort/limit map to Velox `PlanNode`s, `LocalFiles`
parquet paths (single files or Spark part-file directories) become Hive-connector
splits, and results export over Velox's Arrow C-ABI bridge. Unsupported constructs
fail loudly with the construct named. Port override: `VELOX_FLIGHT_PORT`. See
`docs/superpowers/specs/2026-08-09-velox-substrait-executor-design.md`.
C++ unit tests (incl. real TPC-H q06 against SF1): `ctest --test-dir velox-server/build`.

### Zig SQL engine server (fourth engine)
```bash
bin/zig-server.sh              # builds libsqlengine.a + the server, serves :33336
```
The engine is a sibling checkout (`../sql_engine_zig`, or `SQL_ENGINE_ZIG_DIR`).
It has no gRPC or Arrow of its own, so the split mirrors `duckdb-server`: a thin
C++ Flight shell talks to the engine across a **C API** (`libsqlengine.a`, built
by `zig build lib`), passing the plan as protobuf JSON and getting Arrow batches
back over the Arrow C Data Interface. The Substrait consumer itself lives in the
engine repo (`src/substrait/`). Port override: `ZIG_FLIGHT_PORT`; worker count:
`ZIG_ENGINE_THREADS`; `ZIG_ENGINE_MEMORY_LIMIT_MB` caps the process's address space so
a runaway query fails with a clean engine error instead of taking the server (and
every later benchmark query) down; `SQL_ENGINE_JOIN_BUILD_BUDGET_MB` makes the engine
run a hash join whose build side would exceed that many MB in several partition
passes instead (slower, bounded memory). `ZIG_PATH_PREFIX_FROM`/`ZIG_PATH_PREFIX_TO` rewrite a
leading path prefix, for when a plan's embedded absolute paths differ from where
the server sees the same data. C++ tests, including a Flight round-trip over
every dumped TPC-H plan: `ctest --test-dir zig-server/build`. See
`docs/superpowers/specs/2026-09-09-zig-engine-substrait-executor-design.md`.

### Running the e2e suites against the engines
```bash
cd spark-translator
mvn test                                   # duckdb (:33333) + datafusion (:33334) + velox (:33335) + zig (:33336)
mvn -Doffload.engines=velox test           # velox only
mvn -Doffload.engines=duckdb,datafusion test
```
Each round-trip suite asserts the offloaded result equals Spark for every selected engine.

| Round-trip      | DuckDB | DataFusion | Velox | Zig |
|-----------------|--------|------------|-------|-----|
| scan            | ✅     | ✅ | ✅ | ✅ |
| filter+project  | ✅     | ✅ | ✅ | ✅ |
| aggregate       | ✅     | ✅ | ✅ | ✅ |
| join            | ✅     | ✅ | ✅ | ✅ |
| TPC-H (22 queries, SF1) | **22/22** | **22/22** | **22/22** | **22/22** (see below) |
| TPC-H offload at SF10 | **22/22** | **22/22** | **22/22** | **22/22** under a 20 GB cap (see below) |

The Zig engine offloads all 22 at SF1, each matching Spark row for row and
seven of them faster than Spark's own execution, under a 26 GB memory cap
(`ZIG_ENGINE_MEMORY_LIMIT_MB`; a query that outgrows it fails cleanly and the
server continues). All 22 run correctly at SF0.05. At SF10, under a 20 GB cap
so Spark's JVM fits beside it and with a 2 GB join build budget (large build
sides run in key-hash partition passes), all 22 offload and match Spark, and
summed over the 22 queries the engine runs them in about half Spark's time. The
per-query tables, what the engine fixes changed, and the remaining causes are
in `docs/superpowers/coverage.md`.

Latest SF10 speed comparison: `docs/superpowers/benchmark-report.md`. TPC-H per-engine details and
earlier SF10 timing tables: `docs/superpowers/coverage.md`. Benchmark runner:
`TPCH_DIR=../bench/data/sf1 mvn test -Doffload.engines=velox -Dsuites=offload.bench.TpchBenchmarkIT`
