# Pinned versions (single source of truth)

| Component | Version | Notes |
|---|---|---|
| DuckDB | 1.4 LTS | C API (`duckdb.h` / `libduckdb`) |
| substrait DuckDB extension | community build for the DuckDB pin | `INSTALL substrait FROM community; LOAD substrait;` |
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
- JDK / Spark: Spark 3.5.4 officially supports Java 8/11/17. The chosen JDK is
  recorded here once finalized.
