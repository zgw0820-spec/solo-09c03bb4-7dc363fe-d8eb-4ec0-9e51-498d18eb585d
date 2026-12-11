#!/usr/bin/env bash
# Host-side verification without Docker:
#   1) pure engine unit tests (merge / split / cross-segment / replay)
#   2) full six-process topology E2E with the mandated concurrent scenario
#
# Usage: ./verify.sh [ops]   (default ops=200, workers=8)
set -euo pipefail
cd "$(dirname "$0")"

OPS="${1:-200}"
WORKERS="${E2E_WORKERS:-8}"

echo "==> [1/3] engine self-test"
python3 scripts/selftest_engine.py

echo "==> [2/3] WAL crash-restart recovery check (torn frame / uncommitted moves)"
python3 -I scripts/recovery_check.py

echo "==> [3/3] six-process local E2E (ops=${OPS}, workers=${WORKERS})"
E2E_OPS="$OPS" E2E_WORKERS="$WORKERS" python3 scripts/local_e2e.py

echo
echo "ALL HOST VERIFICATION PASSED. Latest report: /tmp/gsb_last_e2e_report.json"
