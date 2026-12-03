#!/usr/bin/env bash
# API demo against a running verifier (default http://localhost:8080).
# Usage: ./scripts/demo.sh [base_url]
set -euo pipefail

BASE="${1:-http://localhost:8080}"
if command -v jq >/dev/null 2>&1; then PP="jq ."; else PP="python3 -m json.tool"; fi

note() { echo; echo "# $*"; }

req() {  # req <title> <method> <path> [json-body]
  echo
  echo "=== $1"
  shift
  local method="$1" path="$2" body="${3:-}"
  echo "\$ curl -s -X $method $BASE$path ${body:+-d '$body'}"
  if [ -n "$body" ]; then
    curl -s -X "$method" -H 'Content-Type: application/json' -d "$body" "$BASE$path" | eval "$PP"
  else
    curl -s -X "$method" "$BASE$path" | eval "$PP"
  fi
}

echo "Waiting for $BASE to come up..."
for i in $(seq 1 30); do
  if curl -sf "$BASE/healthz" >/dev/null 2>&1; then break; fi
  sleep 1
done
curl -s "$BASE/healthz" | eval "$PP"

req "Loaded catalog: verified base backups, fork records, both archives" \
    GET /v1/catalog

note "Scenario 1: target TLI3 @ 0/B80000. Expect: reachable via bb-2026-12-02 (TLI2),"
note "segments in replay order from BOTH archives; archive_a's copy of"
note "000000020000000000000007 is corrupt -> sha256_mismatch, archive_b's copy used."
req "1) reachable, cross-fork, bad-replica fallback" \
    POST /v1/recovery-check '{"target_timeline": 3, "target_lsn": "0/B80000"}'

note "Scenario 2: target TLI2 @ 0/650000 is below bb-2026-12-02's replay start, so the"
note "older bb-2026-11-30 (TLI1) is used and the walk crosses the mid-segment fork"
note "0/500A00 from timeline 1 into timeline 2."
req "2) reachable from older backup, crossing TLI1 -> TLI2" \
    POST /v1/recovery-check '{"target_timeline": 2, "target_lsn": "0/650000"}'

note "Scenario 3: target TLI3 @ 0/C80000. The segment covering 0/C00000..0/D00000 is"
note "absent from BOTH archives -> unreachable, break point at TLI3 0/C00000."
req "3) unreachable: missing segment" \
    POST /v1/recovery-check '{"target_timeline": 3, "target_lsn": "0/C80000"}'

note "Scenario 4: target TLI1 @ 0/150000 predates every verified backup's replay"
note "start -> unreachable, reason no_base_backup."
req "4) unreachable: no usable base backup" \
    POST /v1/recovery-check '{"target_timeline": 1, "target_lsn": "0/150000"}'

note "Scenario 5: timeline 9 is not in the fork history records -> HTTP 404."
req "5) unknown timeline" \
    POST /v1/recovery-check '{"target_timeline": 9, "target_lsn": "0/100000"}'
