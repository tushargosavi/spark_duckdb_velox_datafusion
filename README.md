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
- `spark-translator/` — Scala Flight client + Spark→Substrait translator.
- `third_party/duckdb143/` — DuckDB 1.4.3 C lib + substrait extension (gitignored; see below).

## Versions
See `VERSIONS.md`. Key reality checks:
- DuckDB pinned to **1.4.3**; the `substrait` extension is **built from source**
  (no prebuilt exists past 1.2.2) and vendored under `third_party/duckdb143/`.
  This upgrade fixed an aggregate `from_substrait` segfault present on 1.2.2.
- DuckDB driven via its **C API** (modern Arrow interface on 1.4.x).
- Arrow **C++ 24** (system) server interoperates with Arrow **Java 19** client.
- Scala/Spark build runs under **Temurin 17** (JDK 25 is the machine default).

## Prerequisites
- CMake ≥ 3.25, a C++20 compiler, system Arrow 19+ with Flight
  (`find_package(Arrow)` + `find_package(ArrowFlight)`).
- Temurin 17 + Maven for the Scala side.

### One-time: vendor DuckDB 1.4.3 + the substrait extension
Build `substrait-io/duckdb-substrait-extension` from source (its `duckdb`
submodule pins v1.4.3): `GEN=ninja make release`. Then copy three artifacts into
`third_party/duckdb143/`:
```bash
mkdir -p third_party/duckdb143
cp <ext-repo>/duckdb/src/include/duckdb.h                                  third_party/duckdb143/
cp <ext-repo>/build/release/src/libduckdb.so                              third_party/duckdb143/
cp <ext-repo>/build/release/extension/substrait/substrait.duckdb_extension third_party/duckdb143/
```
The extension is unsigned; the server loads it with `allow_unsigned_extensions`
(override the path via `$SUBSTRAIT_EXTENSION_PATH`).

## Build & test

### C++ server (+ DuckDB substrait unit test)
```bash
cd duckdb-server
cmake -B build -DCMAKE_EXPORT_COMPILE_COMMANDS=ON   # DUCKDB_DIR defaults to ../third_party/duckdb143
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

### Running the e2e suites against both engines
```bash
cd spark-translator
mvn test                                   # both duckdb (:33333) and datafusion (:33334)
mvn -Doffload.engines=datafusion test      # datafusion only
mvn -Doffload.engines=duckdb test          # duckdb only
```
Each round-trip suite asserts the offloaded result equals Spark for every selected engine.

| Round-trip      | DuckDB | DataFusion |
|-----------------|--------|------------|
| scan            | ✅     | ✅ |
| filter+project  | ✅     | ✅ |
| aggregate       | ✅     | ✅ |
| join            | ✅     | ✅ |
