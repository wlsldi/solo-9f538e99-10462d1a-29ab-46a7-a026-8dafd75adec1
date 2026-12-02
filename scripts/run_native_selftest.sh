#!/usr/bin/env bash
# Native (non-Docker) verification path for environments without Docker.
# Creates .venv if needed, runs topology/scheduler unit tests, starts uvicorn
# on 127.0.0.1:8010 with a 250ms start-gate delay (deterministic cancel race),
# and runs scripts/selftest.py against it.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PORT="${PORT:-8010}"
BASE_URL="${BASE_URL:-http://127.0.0.1:${PORT}}"

if [[ ! -x .venv/bin/python ]]; then
  python3 -m venv --without-pip .venv
  mkdir -p /tmp/getpip-dl
  if [[ ! -s /tmp/getpip-dl/get-pip.py ]]; then
    curl -fsSL https://bootstrap.pypa.io/get-pip.py -o /tmp/getpip-dl/get-pip.py
  fi
  .venv/bin/python -I /tmp/getpip-dl/get-pip.py -q
fi
.venv/bin/python -m pip install -q -r requirements.txt

echo "== unit tests =="
.venv/bin/python -m unittest discover -s tests -v

echo "== starting uvicorn on ${BASE_URL} (JOB_STARTUP_GATE_DELAY_MS=250) =="
JOB_STARTUP_GATE_DELAY_MS=250 \
  .venv/bin/uvicorn app.main:app --host 127.0.0.1 --port "${PORT}" \
  > /tmp/cpu-sched-uvicorn.log 2>&1 &
SRV_PID=$!
cleanup() {
  kill "${SRV_PID}" 2>/dev/null || true
  wait "${SRV_PID}" 2>/dev/null || true
}
trap cleanup EXIT

for i in $(seq 1 60); do
  if .venv/bin/python -c "import urllib.request;urllib.request.urlopen('${BASE_URL}/health',timeout=2)" 2>/dev/null; then
    break
  fi
  sleep 0.5
done

.venv/bin/python scripts/selftest.py --base-url "${BASE_URL}" \
  --cancel-iterations 3 --report /tmp/cpu-sched-selftest-report.json
