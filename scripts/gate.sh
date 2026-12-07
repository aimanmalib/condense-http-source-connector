#!/usr/bin/env bash
# Gerbang satu arahan untuk uba (merge_auto PR deps). Dijana uba-daftar.sh dari skrip package.json; cermin CI.
set -euo pipefail
cd "$(dirname "$0")/.."
for d in $(ls -1d "$HOME"/.nvm/versions/node/v22* 2>/dev/null | sort -V | tail -1); do PATH="$d/bin:$PATH"; done   # cron PATH = node v18
echo; echo "▸ npm test"; npm test
echo; echo "✓ gate lulus"
