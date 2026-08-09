#!/usr/bin/env bash
# Clone Velox at the commit pinned in third_party/velox.commit (idempotent).
# The actual compile happens inside velox-server's CMake via add_subdirectory.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PIN="$(cat "$ROOT/third_party/velox.commit")"
DEST="$ROOT/third_party/velox"

if [ ! -d "$DEST/.git" ]; then
  git clone https://github.com/facebookincubator/velox.git "$DEST"
fi
cd "$DEST"
git fetch origin "$PIN" 2>/dev/null || git fetch origin
git checkout --detach "$PIN"
git submodule update --init --recursive
echo "velox pinned at $(git rev-parse HEAD)"
