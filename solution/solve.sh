#!/usr/bin/env bash
# Reference solution entry point (Harbor convention): apply reference.patch onto the workspace.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT/environment/workspace"
git apply --ignore-whitespace "$ROOT/solution/reference.patch"
echo "Applied reference.patch to $ROOT/environment/workspace"
