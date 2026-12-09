#!/usr/bin/env bash
# Build the static demo: the frontend in demo mode, replaying the recorded run in
# frontend/src/demo/fixtures, with asset paths under /weather-ready-ai/.
#
# Usage: scripts/demo/build_demo.sh [OUT_DIR]     (default: frontend/dist-demo)
# Refresh the recording first with scripts/demo/export_demo_fixtures.py.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="$(realpath -m "${1:-$ROOT/frontend/dist-demo}")"
BASE_PATH="${DEMO_BASE_PATH:-/weather-ready-ai/}"

cd "$ROOT/frontend"
npx tsc --noEmit -p tsconfig.json
VITE_DEMO=1 npx vite build --base "$BASE_PATH" --outDir "$OUT" --emptyOutDir
echo "Demo built in $OUT (served at $BASE_PATH)"
