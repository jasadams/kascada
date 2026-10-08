#!/usr/bin/env bash
# Single native-package lint gate; no Kyomi-specific wasm or feature passes.
set -euo pipefail
# This repository has one package; canonical narrowing selects the same gate.
if [[ $# -eq 2 && "$1" == '-p' && "$2" == 'kascada' ]]; then
  shift 2
fi
if [[ $# -gt 0 ]]; then
  if [[ $# -eq 1 && ( "$1" == '--help' || "$1" == '-h' ) ]]; then
    echo 'Usage: scripts/preflight-clippy.sh [-p kascada]'
    echo 'Runs cargo clippy --locked --all-targets -- -D warnings from the repository root.'
    exit 0
  fi
  echo 'Usage: scripts/preflight-clippy.sh [-p kascada]' >&2
  exit 2
fi
project_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd -- "$project_dir"
exec "$project_dir/scripts/dev-build" cargo clippy --locked --all-targets -- -D warnings
