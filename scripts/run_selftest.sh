#!/usr/bin/env bash
# Wait for the gateway and run the stdlib end-to-end self-test.
#
# Usage:
#   scripts/run_selftest.sh
#
# Override endpoints when running against a native (non-compose) stack:
#   GATEWAY=http://127.0.0.1:18000 \
#   UPSTREAM_A=http://127.0.0.1:18081 \
#   UPSTREAM_B=http://127.0.0.1:18082 \
#   scripts/run_selftest.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
GATEWAY="${GATEWAY:-http://127.0.0.1:8000}"
UPSTREAM_A="${UPSTREAM_A:-http://127.0.0.1:8081}"
UPSTREAM_B="${UPSTREAM_B:-http://127.0.0.1:8082}"
PYTHON="${PYTHON:-python3}"

echo "waiting for gateway ${GATEWAY}/healthz ..."
for _ in $(seq 1 90); do
  if "$PYTHON" - "$GATEWAY/healthz" <<'PY'
import sys, urllib.request
try:
    with urllib.request.urlopen(sys.argv[1], timeout=3) as r:
        raise SystemExit(0 if r.status == 200 else 1)
except Exception:
    raise SystemExit(1)
PY
  then
    break
  fi
  sleep 1
done

exec "$PYTHON" "$SCRIPT_DIR/selftest.py" \
  --gateway "$GATEWAY" \
  --upstream-a "$UPSTREAM_A" \
  --upstream-b "$UPSTREAM_B" \
  "$@"
