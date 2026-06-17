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
- `spark-translator/` — Scala Flight client + Spark→Substrait translator.
- `third_party/libduckdb/` — prebuilt DuckDB 1.2.2 C library (gitignored; see below).

## Versions
See `VERSIONS.md`. Key reality checks discovered during Phase 1:
- DuckDB pinned to **1.2.2** — the only line with a `substrait` community-extension build.
- DuckDB driven via its **C API** (the prebuilt `.so` exports only that).
- Arrow **C++ 24** (system) server interoperates with Arrow **Java 19** client.
- Scala/Spark build runs under **Temurin 17** (JDK 25 is the machine default).

## Prerequisites
- CMake ≥ 3.25, a C++20 compiler, system Arrow 19+ with Flight
  (`find_package(Arrow)` + `find_package(ArrowFlight)`).
- Network access (DuckDB installs the `substrait` community extension on first run).
- Temurin 17 + Maven for the Scala side.

### One-time: fetch libduckdb 1.2.2
```bash
mkdir -p third_party/libduckdb && cd third_party/libduckdb
curl -sL -o d.zip https://github.com/duckdb/duckdb/releases/download/v1.2.2/libduckdb-linux-amd64.zip
unzip -oq d.zip && rm d.zip   # -> duckdb.h, libduckdb.so, ...
```

## Build & test

### C++ server (+ DuckDB substrait unit test)
```bash
cd duckdb-server
cmake -B build -DCMAKE_EXPORT_COMPILE_COMMANDS=ON   # DUCKDB_DIR defaults to ../third_party/libduckdb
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
