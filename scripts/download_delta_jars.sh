#!/usr/bin/env bash
# Download the Delta Lake jars for local runs.
#
# Why this exists: `delta-spark` resolves its jars from Maven Central at
# Spark startup (Ivy). On networks where the JVM cannot reach Maven (e.g.
# a TLS-intercepting egress proxy whose CA the JVM does not trust), that
# resolution fails with an SSL error. Pre-downloading the jars with curl
# and pointing Spark at them avoids the problem entirely.
#
# Usage:
#   bash scripts/download_delta_jars.sh [dest-dir]
#   export HPT_DELTA_JARS="$dest-dir/delta-spark_2.12-3.2.1.jar,$dest-dir/delta-storage-3.2.1.jar"
#   python main.py
#
# Default dest-dir: ~/.cache/hpt-delta-jars (outside the repo; jars are not
# committed). CI on GitHub runners does not need this script — Maven Central
# is reachable there, so the delta-spark Ivy path is used instead.
set -euo pipefail

DEST="${1:-$HOME/.cache/hpt-delta-jars}"
mkdir -p "$DEST"

BASE="https://repo1.maven.org/maven2"
download() {
  local url="$1" out="$2"
  if [ -s "$out" ]; then echo "exists: $out"; return; fi
  echo "downloading $url"
  curl -fL --retry 3 -o "$out" "$url"
}

download "$BASE/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar" \
  "$DEST/delta-spark_2.12-3.2.1.jar"
download "$BASE/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar" \
  "$DEST/delta-storage-3.2.1.jar"
download "$BASE/org/antlr/antlr4-runtime/4.9.3/antlr4-runtime-4.9.3.jar" \
  "$DEST/antlr4-runtime-4.9.3.jar"

echo "jars in $DEST:"
ls -la "$DEST"
echo "export HPT_DELTA_JARS=\"$DEST/delta-spark_2.12-3.2.1.jar,$DEST/delta-storage-3.2.1.jar,$DEST/antlr4-runtime-4.9.3.jar\""
