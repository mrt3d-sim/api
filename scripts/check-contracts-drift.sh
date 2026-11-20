#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/gen-contracts.sh
drift="$(git status --porcelain --untracked-files=all internal/contracts)"
if [ -n "$drift" ]; then
  echo "contract drift in internal/contracts:" >&2
  echo "$drift" >&2
  exit 1
fi
