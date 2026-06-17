# Pinned versions (single source of truth)

| Component | Version | Notes |
|---|---|---|
| DuckDB | **1.2.2** | C API only (`duckdb.h` / `libduckdb.so`); see note |
| substrait DuckDB extension | community build for v1.2.2 | `INSTALL substrait FROM community; LOAD substrait;` |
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
- **DuckDB pin = 1.2.2 (not 1.4 LTS).** The `substrait` community extension is
  only built for DuckDB 1.2.0–1.2.2; there is no build for 1.3/1.4/1.5. 1.2.2 is
  the newest DuckDB that can run Substrait.
- **DuckDB C API only.** The prebuilt `libduckdb.so` exports just the C API; the
  C++ API symbols are hidden, and the prebuilt `libduckdb_static.a` is not
  self-contained (needs separate bundled archives like `duckdb_mbedtls`). We
  drive DuckDB through `duckdb.h` and extract Arrow via the C Arrow interface.
