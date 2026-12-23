# Pinned versions (single source of truth)

| Component | Version | Notes |
|---|---|---|
| DuckDB | **1.5.6** | C API only; `/opt/duckdb` in the build image, else `third_party/duckdb156/` |
| substrait DuckDB extension | prebuilt community extension for 1.5.6 (`2bed96f`) | must match the DuckDB version; unsigned `LOAD '<path>'` |
| Velox | `636ca126` (2026-12-23) | pinned in `third_party/velox.commit`; the Folly/FBThrift versions in the build image follow it |
| Arrow C++ | system (27.0.0 in the build image) | built with Flight; see note below |
| Arrow Java flight-core | 20.0.0; matched to a version that interops with the C++ server | + `arrow-memory-netty` at runtime |
| Scala | 2.12.21 | substrait-spark spark35 variant is Scala 2.12 only |
| Spark | 3.5.10 | matches `spark35_2.12`; requires a JDK Spark 3.5 supports (8/11/17) |
| io.substrait:spark35_2.12 | **0.110.0** | `ToSubstraitRel`, `PlanProtoConverter`; tied to DuckDB, see note below |
| io.substrait:core | 0.110.0 | must match the spark variant version |
| DataFusion / datafusion-substrait | 56.0.0 | needs Rust >= 1.95 |
| arrow-flight (Rust) | 60 | must match the Arrow major DataFusion uses |
| tpchgen-cli | 4.x | `bench/gen_tpch.sh` uses the `parquet` subcommand |
| Zig | **0.16.0** | builds `sql_engine_zig`'s `libsqlengine.a` (`zig build lib`) |
| sql_engine_zig | sibling checkout | not vendored; `SQL_ENGINE_ZIG_DIR` overrides the default `../sql_engine_zig` |

## Environment notes (this host, recorded during execution)
- **substrait-java and DuckDB move together.** From 0.97.0 substrait-java emits
  `LIMIT` as `FetchRel.count_expr`; before that, as `count`. The DuckDB 1.5.x
  extension reads only `count_expr` and the 1.4.3 one only `count`, so mixing
  them makes `LIMIT` silently wrong. DataFusion 56 and `velox-server` read both.
  The Zig engine has not been checked.
- **Velox geospatial support is off.** Nothing here uses it, and its s2geometry
  needs a newer Abseil than Ubuntu 24.04 ships.
- **protoc must match libprotobuf.** This host has protoc 29.3 in `~/.local`
  ahead of the system protobuf 3.21.12 that Arrow links, and generated sources
  include runtime headers that only exist in their own generation. `zig-server`
  therefore picks a protoc matching the library CMake found (falling back to
  `/usr/bin/protoc`) rather than whichever is first on `PATH`.
- **Linking the Zig static library.** It is built with `bundle_compiler_rt`,
  without which an external linker fails on `__zig_probe_stack`, pulled in by
  Zig std's debug and sort paths. Link with libc and pthread.
- Arrow C++ **24.0.0** (and 23.0.0) is installed system-wide with Flight
  (`/usr/lib/x86_64-linux-gnu`), not 19.0.0. We build against the system Arrow
  and choose a Java `flight-core` version that interoperates over the stable
  Arrow IPC/Flight wire format (verified by the round-trip test).
- Arrow C++ and Arrow Java release independently; exact-match is not required for
  Flight wire interop, but the round-trip test (Task 7) is the gate.
- JDK / Spark: Spark 3.5.x officially supports Java 8/11/17. We use Temurin 17
  (SDKMAN: `17.0.19-tem`) for the Scala/Spark build via `JAVA_HOME`, leaving the
  machine default (JDK 25) untouched.
- **DuckDB pin = 1.5.6 (upgraded from 1.4.3).** The community repository has
  prebuilt `substrait` extensions for 1.5.x, so building from source is no longer
  needed. DuckDB 2.0 is out, but the extension's main branch still targets 1.5.6.
- **Loading the extension:** it is unsigned, so the server opens DuckDB with
  `allow_unsigned_extensions=true` (`duckdb_open_ext` + `duckdb_config`) and
  `LOAD '<path>'`. Path overridable via `$SUBSTRAIT_EXTENSION_PATH`.
- **DuckDB C API only.** The prebuilt/source `libduckdb.so` exports just the C API.
  Since 1.4.3 we use the **modern** Arrow C API (`duckdb_to_arrow_schema` +
  `duckdb_fetch_chunk` + `duckdb_data_chunk_to_arrow`) — real C-Data structs, no
  opaque-handle workaround (which 1.2.2 had required).
