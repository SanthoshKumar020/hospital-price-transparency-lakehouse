#!/usr/bin/env bash
# Run the test suite with the same Java + Delta-jar setup as run_local.sh.
# (Plain `pytest` works on a machine with Java 17 on PATH and Maven
# reachable — this wrapper exists for sandboxes/offline machines where the
# Temurin JDK and pre-downloaded jars live under the home directory.)
set -euo pipefail
cd "$(dirname "$0")"

for jdk in "$HOME"/workspace/.build-cache/jdk-*/bin/java; do
  if [ -x "$jdk" ]; then
    export JAVA_HOME="$(dirname "$(dirname "$jdk")")"
    export PATH="$JAVA_HOME/bin:$PATH"
    break
  fi
done

JARS_DIR="$HOME/.cache/hpt-delta-jars"
if [ -d "$JARS_DIR" ] && [ -z "${HPT_DELTA_JARS:-}" ]; then
  export HPT_DELTA_JARS="$JARS_DIR/delta-spark_2.12-3.2.1.jar,$JARS_DIR/delta-storage-3.2.1.jar,$JARS_DIR/antlr4-runtime-4.9.3.jar"
fi

export TMPDIR="${TMPDIR:-$HOME/workspace/.build-cache/tmp}"
mkdir -p "$TMPDIR"
export SPARK_LOCAL_HOSTNAME="${SPARK_LOCAL_HOSTNAME:-127.0.0.1}"

exec .venv/bin/python -m pytest "$@"
