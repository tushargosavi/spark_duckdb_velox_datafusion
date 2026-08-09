#!/usr/bin/env bash
# Build (if needed) and run the Velox Substrait Flight server on :33335.
# Override the port with VELOX_FLIGHT_PORT. First build compiles all of
# Velox (~30-60 min); see bin/build-velox.sh for the pinned checkout.
set -euo pipefail
cd "$(dirname "$0")/../velox-server"
export PATH="$HOME/.local/bin:$PATH"
if [ ! -d ../third_party/velox ]; then ../bin/build-velox.sh; fi
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_POLICY_VERSION_MINIMUM=3.5 -DCMAKE_PREFIX_PATH="$HOME/.local" \
  -DVELOX_GFLAGS_TYPE=static -Dabsl_SOURCE=SYSTEM -Dre2_SOURCE=SYSTEM >/dev/null
cmake --build build -j 12 --target velox_server
exec ./build/velox_server
