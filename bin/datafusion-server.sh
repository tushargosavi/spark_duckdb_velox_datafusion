#!/usr/bin/env bash
# Build (if needed) and run the DataFusion Substrait Flight server on :33334.
# Override the port with DATAFUSION_FLIGHT_PORT.
set -euo pipefail
cd "$(dirname "$0")/../datafusion-server"
cargo build --release
exec ./target/release/datafusion-server
