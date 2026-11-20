#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/gen-contracts.sh
git diff --exit-code internal/contracts
