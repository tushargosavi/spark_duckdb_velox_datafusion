#!/usr/bin/env bash
# Build (if needed) and run the Zig SQL engine's Substrait Flight server on
# :33336. Override the port with ZIG_FLIGHT_PORT.
#
# The engine lives in a sibling checkout; point at it with SQL_ENGINE_ZIG_DIR
# if it is somewhere else. Its static library is rebuilt here so the server
# always links the current engine.
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT="$(pwd)"
ENGINE_DIR="${SQL_ENGINE_ZIG_DIR:-$ROOT/../sql_engine_zig}"

if [ ! -f "$ENGINE_DIR/build.zig" ]; then
  echo "sql_engine_zig not found at $ENGINE_DIR; set SQL_ENGINE_ZIG_DIR" >&2
  exit 1
fi
ENGINE_DIR="$(cd "$ENGINE_DIR" && pwd)"

echo "building libsqlengine.a in $ENGINE_DIR ..."
(cd "$ENGINE_DIR" && zig build lib -Doptimize=ReleaseFast)

cd "$ROOT/zig-server"
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
  -DSQL_ENGINE_ZIG_DIR="$ENGINE_DIR" >/dev/null
cmake --build build -j "$(nproc)" --target zig_server >/dev/null
exec ./build/zig_server
