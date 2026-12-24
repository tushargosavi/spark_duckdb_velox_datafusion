#!/usr/bin/env bash
# Replay one optimizer's plans on Velox, DuckDB and DataFusion and compare
# their operators. Runs bench/plan_bench.py in the build image.
#   bin/plan-bench.sh all --sf 10                      everything
#   bin/plan-bench.sh dump --source duckdb             export plans only
#   bin/plan-bench.sh run --engine velox --only q03    one engine, one query
# Build first: build/docker.sh build/build-all.sh duckdb datafusion spark velox
set -euo pipefail
exec "$(dirname "$0")/../build/docker.sh" python3 bench/plan_bench.py "$@"
