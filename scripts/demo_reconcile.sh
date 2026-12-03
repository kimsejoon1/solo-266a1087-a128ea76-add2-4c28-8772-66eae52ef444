#!/usr/bin/env bash
# Commit-reconciliation demo against a running API (default http://localhost:8080).
#
# Covers the two tricky cases the on-call engineer needs:
#   * cross-fork classification — ancestor commits ending past a fork point and
#     side-branch (TLI4) commits are handed to the business side; target-branch
#     commits stay pending until replay reaches their commit-end LSN
#   * late progress reports — equal/backward positions are refused, and a query
#     pinned to an old progress_version is rejected until it uses the new one
# Plus idempotent re-registration, position conflicts, target retarget, and
# pagination. Restart persistence is verified by pytest (state file reload).
#
# Usage: ./scripts/demo_reconcile.sh [base_url]
set -euo pipefail

BASE="${1:-http://localhost:8080}"
if command -v jq >/dev/null 2>&1; then PP="jq ."; else PP="python3 -m json.tool"; fi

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

note() { echo; echo "# $*"; }

echo "Waiting for $BASE to come up..."
for i in $(seq 1 30); do
  if curl -sf "$BASE/healthz" >/dev/null 2>&1; then break; fi
  sleep 1
done
curl -s "$BASE/healthz" | eval "$PP"

note "Fork history used below: TLI1 --0/500A00--> TLI2 --0/A00800--> TLI3;"
note "TLI4 is a split-brain side branch forking off TLI1 at 0/600000."

# --------------------------------------------------------------------------
# 1. Open recovery round 1: target TLI3, replay starts on TLI2 at 0/700100.
#    The fork records present at open time are snapshotted into the round.
# --------------------------------------------------------------------------
note "1) Open recovery round: target timeline 3, initial replay TLI2 0/700100."
note "   Response carries the snapshot of fork records and progress_version 0."
req "open round 1 (target TLI3)" POST /v1/recovery-rounds \
    '{"target_timeline": 3, "initial": {"timeline": 2, "lsn": "0/700100"}}'

note "1b) Initial position off the target's ancestor path is refused (HTTP 400)."
req "reject initial position past the TLI2->TLI3 fork" POST /v1/recovery-rounds \
    '{"target_timeline": 3, "initial": {"timeline": 2, "lsn": "0/B00000"}}'

# --------------------------------------------------------------------------
# 2. Batch-register confirmed orders, one per branch/fork situation.
# --------------------------------------------------------------------------
note "2) Register six confirmed orders spanning every branch situation:"
note "   ORD-1001 TLI1 0/400000  ancestor, fork already crossed by replay -> recovered"
note "   ORD-1002 TLI1 0/500A00  ancestor, ends AT fork point-> business review"
note "   ORD-1003 TLI2 0/900000  kept, ahead of replay (0/700100) -> pending"
note "   ORD-1004 TLI2 0/B00000  ancestor, ends after fork  -> business review"
note "   ORD-1005 TLI3 0/B50000  target branch, ahead of replay-> pending"
note "   ORD-1006 TLI4 0/700000  side branch (split brain)  -> business review"
req "batch register six commits" POST /v1/reconciliation/commits/register \
    '{"commits": [
       {"serial": "ORD-1001", "timeline": 1, "commit_end_lsn": "0/400000"},
       {"serial": "ORD-1002", "timeline": 1, "commit_end_lsn": "0/500A00"},
       {"serial": "ORD-1003", "timeline": 2, "commit_end_lsn": "0/900000"},
       {"serial": "ORD-1004", "timeline": 2, "commit_end_lsn": "0/B00000"},
       {"serial": "ORD-1005", "timeline": 3, "commit_end_lsn": "0/B50000"},
       {"serial": "ORD-1006", "timeline": 4, "commit_end_lsn": "0/700000"}
     ]}'

note "2b) Re-report ORD-1003 at the SAME position: idempotent, recorded once (duplicate)."
req "idempotent duplicate registration" POST /v1/reconciliation/commits/register \
    '{"commits": [{"serial": "ORD-1003", "timeline": 2, "commit_end_lsn": "0/900000"}]}'

note "2c) Re-report ORD-1003 at a DIFFERENT position: conflict, refused (HTTP 409),"
note "    and the original receipt is kept."
req "conflicting position refused" POST /v1/reconciliation/commits/register \
    '{"commits": [{"serial": "ORD-1003", "timeline": 2, "commit_end_lsn": "0/900001"}]}'

# --------------------------------------------------------------------------
# 3. Query conclusions: every page annotates round id and replay position.
# --------------------------------------------------------------------------
note "3) First page of conclusions (round 1, progress_version 0, replay TLI2 0/700100)."
req "all conclusions, page size 3" GET \
    "/v1/reconciliation/commits?limit=3&offset=0"

note "3b) Next page keeps the same round/position annotation."
req "all conclusions, second page" GET \
    "/v1/reconciliation/commits?limit=3&offset=3"

note "3c) Only the orders handed to the business side (two distinct reasons)."
req "business_review filter" GET \
    "/v1/reconciliation/commits?conclusion=business_review"

note "3d) ORD-1005 is kept on the target branch but replay has not reached it yet."
req "single target-branch commit, still pending" GET \
    "/v1/reconciliation/commits/ORD-1005"

# --------------------------------------------------------------------------
# 4. Progress reporting and the late-report guard.
# --------------------------------------------------------------------------
note "4) Recovery program advances replay: TLI2 0/900000 (forward, on target path)."
req "accept forward progress (version 1)" POST /v1/recovery-rounds/1/progress \
    '{"timeline": 2, "lsn": "0/900000"}'

note "4a) ORD-1003 was pending while replay was behind it; reaching its commit-end"
note "    LSN 0/900000 now marks it recovered."
req "ORD-1003 recovered after reaching its commit end" GET \
    "/v1/reconciliation/commits/ORD-1003"

note "4b) LATE report: the same position re-sent does not advance -> refused (409)."
req "late/equal progress refused" POST /v1/recovery-rounds/1/progress \
    '{"timeline": 2, "lsn": "0/900000"}'

note "4c) Backward progress refused as well."
req "backward progress refused" POST /v1/recovery-rounds/1/progress \
    '{"timeline": 2, "lsn": "0/8FFFFF"}'

note "4d) A query pinned to the old progress_version is now stale -> 409, the"
note "    error body carries the current version/position; re-query with the new one."
req "stale query refused" GET \
    "/v1/reconciliation/commits?progress_version=0"
req "fresh query at progress_version 1" GET \
    "/v1/reconciliation/commits?progress_version=1&limit=2"

note "4e) Cross the TLI2->TLI3 fork and replay up to ORD-1005's commit-end LSN."
req "advance onto TLI3 to 0/B50000 (version 2)" POST /v1/recovery-rounds/1/progress \
    '{"timeline": 3, "lsn": "0/B50000"}'

note "4f) ORD-1005 only counts as recovered once replay REACHES its commit end."
req "ORD-1005 now recovered" GET /v1/reconciliation/commits/ORD-1005

note "4g) A position past the fork on an ancestor timeline is off the target branch."
req "off-target-branch progress refused" POST /v1/recovery-rounds/1/progress \
    '{"timeline": 2, "lsn": "0/A00800"}'

# --------------------------------------------------------------------------
# 5. Retarget: open round 2 against TLI2; old receipts are re-judged.
# --------------------------------------------------------------------------
note "5) Retarget onto timeline 2: open round 2 (its own snapshot + progress)."
req "open round 2 (target TLI2)" POST /v1/recovery-rounds \
    '{"target_timeline": 2, "initial": {"timeline": 2, "lsn": "0/700100"}}'

note "5b) ORD-1004 was business_review under the TLI3 target; on the TLI2 target it"
note "    is a target-branch commit, currently pending replay."
req "old receipt re-judged under round 2" GET /v1/reconciliation/commits/ORD-1004

note "5c) Progress for the now-inactive round 1 is refused; round 2 accepts its own."
req "progress on inactive round refused" POST /v1/recovery-rounds/1/progress \
    '{"timeline": 3, "lsn": "0/C00000"}'
req "progress accepted on active round 2" POST /v1/recovery-rounds/2/progress \
    '{"timeline": 2, "lsn": "0/B00000"}'

note "5d) Rounds list marks only the latest one active."
req "list rounds" GET /v1/recovery-rounds
req "active round detail" GET /v1/recovery-rounds/active

echo
echo "Demo complete. State (receipts, rounds, progress) is durable in the state"
echo "file and survives an API restart; see tests/test_reconcile_api.py::"
echo "test_state_survives_application_restart."
