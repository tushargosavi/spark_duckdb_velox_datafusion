#!/usr/bin/env bash
# Boot zig_server on a scratch port, send every dumped TPC-H plan through it
# over Arrow Flight, then shut it down. Registered with ctest as `flight`.
#
# Needs a TPC-H dataset. Prefers this repo's bench/data/sf1; otherwise falls
# back to the small dataset in the engine checkout and rewrites the plans'
# embedded paths to match. Skips (exit 0) when neither is present.
set -uo pipefail

BUILD_DIR="${1:-$(dirname "$0")/../build}"
REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
ENGINE_DIR="${SQL_ENGINE_ZIG_DIR:-$REPO_ROOT/../sql_engine_zig}"
PORT="${ZIG_FLIGHT_TEST_PORT:-33346}"

DUMP_PREFIX="/home/tushar/devel/spark_duckdb/bench/data/sf1"
if [ -f "$REPO_ROOT/bench/data/sf1/lineitem.parquet" ]; then
  DATA_DIR="$REPO_ROOT/bench/data/sf1"
elif [ -f "$ENGINE_DIR/data/tpch/sf0.05/lineitem.parquet" ]; then
  DATA_DIR="$(cd "$ENGINE_DIR/data/tpch/sf0.05" && pwd)"
else
  echo "no TPC-H dataset found; skipping the Flight round-trip"
  exit 0
fi

export ZIG_FLIGHT_PORT="$PORT"
export ZIG_PATH_PREFIX_FROM="$DUMP_PREFIX"
export ZIG_PATH_PREFIX_TO="$DATA_DIR"

"$BUILD_DIR/zig_server" >/tmp/zig_server_test.$$.log 2>&1 &
SERVER_PID=$!
trap 'kill "$SERVER_PID" 2>/dev/null; wait "$SERVER_PID" 2>/dev/null' EXIT

# Wait for the port to accept connections.
for _ in $(seq 1 60); do
  if ! kill -0 "$SERVER_PID" 2>/dev/null; then
    echo "server exited during startup:"; cat /tmp/zig_server_test.$$.log; exit 1
  fi
  if (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then exec 3<&-; break; fi
  sleep 0.5
done

"$BUILD_DIR/flight_client" "$PORT" "$REPO_ROOT"/bench/tpch/plans/q*.substrait.json
STATUS=$?
rm -f /tmp/zig_server_test.$$.log
exit $STATUS
