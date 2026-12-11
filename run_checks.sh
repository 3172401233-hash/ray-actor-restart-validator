#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"
mkdir -p artifacts

{
  echo "== compile =="
  python3 -m compileall -q ray_actor_restart validate.py

  echo "== unit tests =="
  python3 -m unittest discover -s tests -v

  echo "== acceptance =="
  python3 validate.py "$@"
} 2>&1 | tee artifacts/run-checks.log
