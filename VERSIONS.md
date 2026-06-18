# Pinned versions (single source of truth)

| Component | Version | Notes |
|---|---|---|
| DuckDB | **1.4.3** | C API only; vendored under `third_party/duckdb143/` (built from source) |
| substrait DuckDB extension | built from source (`v1.2.2-16-g29518b2`) against DuckDB 1.4.3 | unsigned; `LOAD '<path>'` with `allow_unsigned_extensions=true` |
| Arrow C++ | system (24.0.0 on this host) | built with Flight; see note below |
| Arrow Java flight-core | matched to a version that interops with the C++ server | + `arrow-memory-netty` at runtime |
| Scala | 2.12.20 | substrait-spark spark35 variant is Scala 2.12 only |
| Spark | 3.5.4 | matches `spark35_2.12`; requires a JDK Spark 3.5 supports (8/11/17) |
| io.substrait:spark35_2.12 | 0.93.0 | `ToSubstraitRel`, `PlanProtoConverter` |
| io.substrait:core | 0.93.0 | must match the spark variant version |

## Environment notes (this host, recorded during execution)
- Arrow C++ **24.0.0** (and 23.0.0) is installed system-wide with Flight
  (`/usr/lib/x86_64-linux-gnu`), not 19.0.0. We build against the system Arrow
  and choose a Java `flight-core` version that interoperates over the stable
  Arrow IPC/Flight wire format (verified by the round-trip test).
- Arrow C++ and Arrow Java release independently; exact-match is not required for
  Flight wire interop, but the round-trip test (Task 7) is the gate.
- JDK / Spark: Spark 3.5.4 officially supports Java 8/11/17. We use Temurin 17
  (SDKMAN: `17.0.19-tem`) for the Scala/Spark build via `JAVA_HOME`, leaving the
  machine default (JDK 25) untouched.
- **DuckDB pin = 1.4.3 (upgraded from 1.2.2).** No prebuilt `substrait` extension
  exists for DuckDB > 1.2.2 (community or core). The extension was **built from
  source** (`substrait-io/duckdb-substrait-extension`, `duckdb` submodule v1.4.3)
  and is vendored, with its matching `libduckdb.so`, under `third_party/duckdb143/`.
  This upgrade fixed the aggregate `from_substrait` segfault seen on 1.2.2 — see
  `docs/superpowers/coverage.md`.
- **Loading the extension:** it is unsigned, so the server opens DuckDB with
  `allow_unsigned_extensions=true` (`duckdb_open_ext` + `duckdb_config`) and
  `LOAD '<path>'`. Path overridable via `$SUBSTRAIT_EXTENSION_PATH`.
- **DuckDB C API only.** The prebuilt/source `libduckdb.so` exports just the C API.
  On 1.4.3 we use the **modern** Arrow C API (`duckdb_to_arrow_schema` +
  `duckdb_fetch_chunk` + `duckdb_data_chunk_to_arrow`) — real C-Data structs, no
  opaque-handle workaround (which 1.2.2 had required).
