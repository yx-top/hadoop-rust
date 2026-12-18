#!/usr/bin/env bash
# Offline/non-root entry point. Needs prebuilt yarn, JDK17+, Python3 and pinned jars.
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
exec python3 "$root/tools/yarn-reference/run.py" --bins "${DIR:-$root/target/debug}" \
  --jars "${YARN_REFERENCE_JARS:-$root/target/reference/jars}" --java-home "${JAVA_HOME:?select a JDK 17 or 21}" "$@"
