#!/usr/bin/env bash
# Harbor verifier entrypoint. Everything it needs lives under /tests.
# Harbor mounts tests/ at /tests and writes verifier results under /logs/verifier/.
set -u
export GOPROXY=off GOSUMDB=off GOFLAGS=-mod=vendor GOWORK=off CGO_ENABLED=0 GOMAXPROCS=4
export PYTHONDONTWRITEBYTECODE=1
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT_DIR="${VERIFIER_OUT_DIR:-/logs/verifier}"
mkdir -p "$OUT_DIR" 2>/dev/null || OUT_DIR="/tmp/verifier-$$"
mkdir -p "$OUT_DIR"
echo "0" > "$OUT_DIR/reward.txt"
export BELFRY_CHILD_AS_LIMIT_MIB="${BELFRY_CHILD_AS_LIMIT_MIB:-5500}"
WS="${WORKSPACE:-/workspace}"
if [ ! -d "$WS/feed" ] && [ -d "$WS/environment/workspace/feed" ]; then WS="$WS/environment/workspace"; fi
python3 "$HERE/grade_from_tests.py" --workspace "$WS" --out "$OUT_DIR"
rc=$?
if [ ! -f "$OUT_DIR/reward.txt" ]; then
  echo "0" > "$OUT_DIR/reward.txt"
  rc=1
fi
echo "[test.sh] reward=$(cat "$OUT_DIR/reward.txt") exit=$rc"
exit "$rc"
