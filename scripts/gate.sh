#!/usr/bin/env bash
# One-command check used before merging dependency updates. Mirrors CI unit tests.
set -euo pipefail
cd "$(dirname "$0")/.."
for d in $(ls -1d "$HOME"/.nvm/versions/node/v22* 2>/dev/null | sort -V | tail -1); do PATH="$d/bin:$PATH"; done
echo; echo "▸ npm test"; npm test
echo; echo "✓ gate passed"
