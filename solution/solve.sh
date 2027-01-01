#!/usr/bin/env bash
# Reference solution entrypoint. Harbor runs this inside the task container
# with the task's solution directory mounted at /solution.
set -euo pipefail
export GOPROXY=off GOSUMDB=off GOFLAGS=-mod=vendor GOWORK=off CGO_ENABLED=0 GOMAXPROCS=4
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PATCH_FILE="$HERE/reference.patch"
if [ ! -f "$PATCH_FILE" ] && [ -f /solution/reference.patch ]; then PATCH_FILE=/solution/reference.patch; fi
WS="${WORKSPACE:-/workspace}"
if [ ! -d "$WS/feed" ] && [ -d /workspace/feed ]; then WS=/workspace; fi
if [ ! -d "$WS/feed" ] && [ -d "$PWD/environment/workspace/feed" ]; then WS="$PWD/environment/workspace"; fi
cd "$WS"
git -c core.autocrlf=false apply --ignore-whitespace --whitespace=nowarn "$PATCH_FILE"
echo "Applied reference.patch to $WS"
