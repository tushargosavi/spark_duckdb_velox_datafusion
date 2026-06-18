#!/usr/bin/env bash
# Run a single TPC-H query offloaded to DuckDB and print the result.
# Usage: bin/tpch-query.sh <query-number 1-22> [scale-factor] [host] [port]
#   e.g. bin/tpch-query.sh 7          # Q7 on SF1
#        bin/tpch-query.sh 1 10       # Q1 on SF10
# The DuckDB Flight server must be running (see QUICKSTART.md).
set -euo pipefail
if [ "$#" -lt 1 ]; then
  echo "usage: bin/tpch-query.sh <query-number 1-22> [scale-factor] [host] [port]" >&2
  exit 1
fi
N="$1"; SF="${2:-1}"; HOST="${3:-127.0.0.1}"; PORT="${4:-33333}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
QF="$(printf '%s/bench/tpch/q%02d.sql' "$ROOT" "$N")"
DATA="$ROOT/bench/data/sf${SF}"
[ -f "$QF" ] || { echo "no query file: $QF (valid: 1..22)" >&2; exit 1; }
[ -d "$DATA" ] || { echo "no data dir: $DATA — run 'bench/gen_tpch.sh $SF'" >&2; exit 1; }
echo ">>> TPC-H Q$N on SF$SF" >&2
echo "----- query -----" >&2
cat "$QF" >&2
echo "-----------------" >&2
exec "$ROOT/bin/offload-query.sh" "$DATA" "$(cat "$QF")" "$HOST" "$PORT"
