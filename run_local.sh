#!/usr/bin/env bash
# One-command local run: ./run_local.sh [--snapshot-date YYYY-MM-DD]
#
# Sets up Java 17 + Delta jars if they were installed by the sandbox setup
# (a Temurin JDK under ~/.build-cache and jars under ~/.cache/hpt-delta-jars);
# on a normal machine with Java 17 on PATH and Maven reachable, those
# overrides are skipped and delta-spark resolves its own jars.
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

# Loopback for all Spark components (see src/hpt_lakehouse/spark.py).
export SPARK_LOCAL_HOSTNAME="${SPARK_LOCAL_HOSTNAME:-127.0.0.1}"

exec .venv/bin/python main.py "$@"
