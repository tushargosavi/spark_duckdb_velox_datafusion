#!/usr/bin/env bash
# Run one Spark SQL query offloaded to the DuckDB Flight server.
# Usage: bin/offload-query.sh <parquet-path> <sql> [host] [port]
#   <parquet-path>: a dir of <name>.parquet files (each becomes a temp view
#                   <name>), or a single parquet file/dir (temp view "data").
# The DuckDB Flight server must already be running (see QUICKSTART.md).
set -euo pipefail
if [ "$#" -lt 2 ]; then
  echo "usage: bin/offload-query.sh <parquet-path> <sql> [host] [port]" >&2
  exit 1
fi
DIR="$1"; SQL="$2"; HOST="${3:-127.0.0.1}"; PORT="${4:-33333}"
# Resolve the data path to absolute (relative to the caller's cwd) before we cd.
if [ ! -e "$DIR" ]; then echo "parquet path not found: $DIR" >&2; exit 1; fi
DIR="$(realpath "$DIR")"

# Spark 3.5 needs a JDK it supports (8/11/17). Default to the Temurin 17 we use.
export JAVA_HOME="${JAVA_HOME:-$HOME/.sdkman/candidates/java/17.0.19-tem}"
export PATH="$JAVA_HOME/bin:$PATH"
# JDK17 module-access flags Spark requires (exec:java runs in the Maven JVM).
export MAVEN_OPTS="--add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.base/jdk.internal.ref=ALL-UNNAMED"

cd "$(dirname "$0")/../spark-translator"
exec mvn -q -B compile exec:java -Dexec.mainClass=offload.OffloadQuery \
  -Doffload.dir="$DIR" -Doffload.sql="$SQL" -Doffload.host="$HOST" -Doffload.port="$PORT"
