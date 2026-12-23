#!/usr/bin/env bash
# Build the image and run a command in it with this repo mounted.
#   build/docker.sh                                interactive shell
#   build/docker.sh build/build-all.sh [component...]   build components
# Env: IMAGE, SQL_ENGINE_ZIG_DIR (mounted if it exists).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(dirname "$HERE")"
IMAGE="${IMAGE:-substrait-offload-build}"
ZIG_ENGINE="${SQL_ENGINE_ZIG_DIR:-$ROOT/../sql_engine_zig}"

docker build -t "$IMAGE" \
  --build-arg UID="$(id -u)" --build-arg GID="$(id -g)" \
  --build-arg VELOX_COMMIT="$(cat "$ROOT/third_party/velox.commit")" "$HERE"

# Mounted at its host path: plans embed absolute Parquet paths, so the same
# path has to work inside and outside. --init reaps the servers tests start.
args=(--rm --init -v "$ROOT:$ROOT" -w "$ROOT"
  -v "$IMAGE-cargo:/home/builder/.cargo"
  -v "$IMAGE-m2:/home/builder/.m2"
  -v "$IMAGE-cache:/home/builder/.cache")
if [ -d "$ZIG_ENGINE" ]; then
  ZIG_ENGINE="$(cd "$ZIG_ENGINE" && pwd)"
  args+=(-v "$ZIG_ENGINE:$ZIG_ENGINE" -e "SQL_ENGINE_ZIG_DIR=$ZIG_ENGINE")
fi
[ -t 0 ] && [ -t 1 ] && args+=(-it)
exec docker run "${args[@]}" "$IMAGE" "$@"
