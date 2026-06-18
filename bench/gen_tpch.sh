#!/usr/bin/env bash
# Generate TPC-H Parquet with tpchgen-cli. Usage: bench/gen_tpch.sh [scale_factor]
set -euo pipefail
SF="${1:-1}"
OUT="$(cd "$(dirname "$0")" && pwd)/data/sf${SF}"
mkdir -p "$OUT"
echo "Generating TPC-H SF${SF} parquet into $OUT ..."
tpchgen-cli -s "$SF" --format=parquet --output-dir="$OUT"
echo "Done. Tables:"
ls -1 "$OUT"/*.parquet
