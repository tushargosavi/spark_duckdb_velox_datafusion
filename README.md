# spark_duckdb — Spark→Substrait→DuckDB offload POC + benchmark

Spark plans a query, we lift its optimized logical plan to Substrait, ship the
IR to a standalone C++ DuckDB Flight server, DuckDB executes it against Parquet,
and Arrow results stream back. See `docs/superpowers/specs/` for the design and
`docs/superpowers/plans/` for the implementation plan.

## Layout
- `duckdb-server/` — C++ Arrow Flight server embedding DuckDB (C API).
- `spark-translator/` — Scala Flight client + Spark→Substrait translator.

## Versions
See `VERSIONS.md`.

## Build (Phase 1)
- Server: `cd duckdb-server && cmake -B build -DDUCKDB_DIR=<libduckdb dir> && cmake --build build`
- Translator: `cd spark-translator && mvn test`
