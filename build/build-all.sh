#!/usr/bin/env bash
# Build components; run inside the image (see build/docker.sh).
# Usage: build/build-all.sh [duckdb|datafusion|spark|velox|zig ...]
# Default: all, with zig skipped when no sql_engine_zig checkout is mounted.
# The first velox build compiles all of Velox. JOBS limits parallelism.
set -euo pipefail
cd "$(dirname "$0")/.."
JOBS="${JOBS:-$(nproc)}"
ZIG_ENGINE="${SQL_ENGINE_ZIG_DIR:-$PWD/../sql_engine_zig}"
if [ "$#" -eq 0 ]; then
  set -- duckdb datafusion spark velox
  if [ -f "$ZIG_ENGINE/build.zig" ]; then set -- "$@" zig
  else echo "== zig skipped: no sql_engine_zig checkout"; fi
fi

for component in "$@"; do
  echo "== $component"
  case "$component" in
    duckdb)
      cmake -S duckdb-server -B duckdb-server/build -G Ninja -DCMAKE_BUILD_TYPE=Release
      cmake --build duckdb-server/build -j "$JOBS" ;;
    datafusion)
      (cd datafusion-server && cargo build --release --locked) ;;
    spark)
      (cd spark-translator && mvn -B -q test-compile) ;;
    velox)
      bin/build-velox.sh
      cmake -S velox-server -B velox-server/build -G Ninja -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_POLICY_VERSION_MINIMUM=3.5 -DVELOX_GFLAGS_TYPE=static \
        -Dabsl_SOURCE=SYSTEM -Dre2_SOURCE=SYSTEM
      cmake --build velox-server/build -j "$JOBS" ;;
    zig)
      (cd "$ZIG_ENGINE" && zig build lib -Doptimize=ReleaseFast)
      cmake -S zig-server -B zig-server/build -G Ninja -DCMAKE_BUILD_TYPE=Release \
        -DSQL_ENGINE_ZIG_DIR="$ZIG_ENGINE"
      cmake --build zig-server/build -j "$JOBS" ;;
    *) echo "unknown component: $component" >&2; exit 1 ;;
  esac
done
