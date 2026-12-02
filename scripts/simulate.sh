#!/usr/bin/env bash
set -euo pipefail

# End-to-end simulation script exercising all functional, concurrency, failure,
# messaging, DLQ, and restart-persistence scenarios against the Docker Compose stack,
# saving the complete transcript and PASS/FAIL summary to an output file.

OUTPUT_FILE="${1:-simulation_report.log}"
API_URL="${API_URL:-http://localhost:8080}"
RUN_ID="$(date -u +%Y%m%d%H%M%S)"
PASS_COUNT=0
FAIL_COUNT=0

# Mirror all output to both terminal and OUTPUT_FILE.
mkdir -p "$(dirname "$OUTPUT_FILE")"
: > "$OUTPUT_FILE"
exec > >(tee -a "$OUTPUT_FILE") 2>&1

log_section() {
  printf '\n================================================================================\n'
  printf '[%s] %s\n' "$(date -u +"%Y-%m-%dT%H:%M:%SZ")" "$1"
  printf '================================================================================\n'
}

assert_eq() {
  local label="$1"
  local actual="$2"
  local expected="$3"
  if [ "$actual" = "$expected" ]; then
    echo "PASS: $label ($actual)"
    PASS_COUNT=$((PASS_COUNT + 1))
  else
    echo "FAIL: $label (expected='$expected', actual='$actual')"
    FAIL_COUNT=$((FAIL_COUNT + 1))
  fi
}

json_field() {
  local json="$1"
  local expr="$2"
  python3 -c "import json, sys; d = json.load(sys.stdin); print($expr)" <<< "$json"
}

wait_tenant_status() {
  local tenant_id="$1"
  local want="$2"
  local max_wait_iters="${3:-50}"
  local i resp st
  for ((i = 1; i <= max_wait_iters; i++)); do
    resp=$(curl -sf "$API_URL/api/v1/tenants/$tenant_id")
    st=$(json_field "$resp" 'd["status"]')
    if [ "$st" = "$want" ]; then
      printf '%s' "$resp"
      return 0
    fi
    sleep 0.2
  done
  echo "TIMEOUT waiting for tenant $tenant_id to reach status=$want (last=$st)" >&2
  return 1
}

http_call() {
  local method="$1"
  local path="$2"
  local body="${3:-}"
  local tmp
  tmp=$(mktemp)
  local code
  if [ -n "$body" ]; then
    code=$(curl -s -o "$tmp" -w '%{http_code}' -X "$method" "$API_URL$path" \
      -H 'Content-Type: application/json' -d "$body")
  else
    code=$(curl -s -o "$tmp" -w '%{http_code}' -X "$method" "$API_URL$path")
  fi
  local resp
  resp=$(cat "$tmp")
  rm -f "$tmp"
  printf '%s\n%s' "$code" "$resp"
}

echo "Tenvoy Full Scenario Simulation"
echo "Run ID      : $RUN_ID"
echo "API URL     : $API_URL"
echo "Output File : $OUTPUT_FILE"

log_section "1. Boot Stack & Verify /healthz"
docker compose up -d --build --wait
HEALTH=$(curl -sf "$API_URL/healthz")
echo "GET /healthz -> $HEALTH"
assert_eq "healthz status" "$(json_field "$HEALTH" 'd["status"]')" "ok"

log_section "2. Happy Path: Create -> Active -> Update -> Active -> Destroy -> Destroyed"
SLUG1="sim-happy-$RUN_ID"
CREATE_OUT=$(http_call POST /api/v1/tenants "{\"slug\":\"$SLUG1\",\"name\":\"Sim Happy\"}")
CREATE_CODE=$(head -n1 <<< "$CREATE_OUT")
CREATE_BODY=$(tail -n +2 <<< "$CREATE_OUT")
echo "POST /api/v1/tenants ($CREATE_CODE) -> $CREATE_BODY"
assert_eq "create status code" "$CREATE_CODE" "201"
T1_ID=$(json_field "$CREATE_BODY" 'd["tenant"]["id"]')
TASK1_ID=$(json_field "$CREATE_BODY" 'd["task"]["id"]')
assert_eq "initial tenant status" "$(json_field "$CREATE_BODY" 'd["tenant"]["status"]')" "provisioning"
assert_eq "initial tenant version" "$(json_field "$CREATE_BODY" 'd["tenant"]["version"]')" "1"
assert_eq "initial task status" "$(json_field "$CREATE_BODY" 'd["task"]["status"]')" "accepted"

ACTIVE1=$(wait_tenant_status "$T1_ID" "active")
echo "GET /api/v1/tenants/$T1_ID -> $ACTIVE1"
assert_eq "deploy completed version" "$(json_field "$ACTIVE1" 'd["version"]')" "2"

TASK1_DETAIL=$(curl -sf "$API_URL/api/v1/tasks/$TASK1_ID")
echo "GET /api/v1/tasks/$TASK1_ID -> $TASK1_DETAIL"
assert_eq "deploy task final status" "$(json_field "$TASK1_DETAIL" 'd["status"]')" "done"

PATCH_OUT=$(http_call PATCH "/api/v1/tenants/$T1_ID" '{"name":"Sim Updated","version":2}')
PATCH_CODE=$(head -n1 <<< "$PATCH_OUT")
PATCH_BODY=$(tail -n +2 <<< "$PATCH_OUT")
echo "PATCH /api/v1/tenants/$T1_ID ($PATCH_CODE) -> $PATCH_BODY"
assert_eq "patch status code" "$PATCH_CODE" "202"
assert_eq "updating tenant status" "$(json_field "$PATCH_BODY" 'd["tenant"]["status"]')" "updating"
assert_eq "updating tenant version" "$(json_field "$PATCH_BODY" 'd["tenant"]["version"]')" "3"

ACTIVE2=$(wait_tenant_status "$T1_ID" "active")
echo "GET /api/v1/tenants/$T1_ID -> $ACTIVE2"
assert_eq "update completed version" "$(json_field "$ACTIVE2" 'd["version"]')" "4"
assert_eq "update completed name" "$(json_field "$ACTIVE2" 'd["name"]')" "Sim Updated"

DEL_OUT=$(http_call DELETE "/api/v1/tenants/$T1_ID")
DEL_CODE=$(head -n1 <<< "$DEL_OUT")
DEL_BODY=$(tail -n +2 <<< "$DEL_OUT")
echo "DELETE /api/v1/tenants/$T1_ID ($DEL_CODE) -> $DEL_BODY"
assert_eq "delete status code" "$DEL_CODE" "202"
assert_eq "destroying tenant status" "$(json_field "$DEL_BODY" 'd["tenant"]["status"]')" "destroying"

DESTROYED=$(wait_tenant_status "$T1_ID" "destroyed")
echo "GET /api/v1/tenants/$T1_ID -> $DESTROYED"
assert_eq "destroy completed version" "$(json_field "$DESTROYED" 'd["version"]')" "6"

log_section "3. Validation, State Guards & Error Contracts"
DUP_DESTROYED=$(http_call POST /api/v1/tenants "{\"slug\":\"$SLUG1\",\"name\":\"Reuse Destroyed\"}")
DUP_CODE=$(head -n1 <<< "$DUP_DESTROYED")
DUP_BODY=$(tail -n +2 <<< "$DUP_DESTROYED")
echo "POST duplicate slug against destroyed ($DUP_CODE) -> $DUP_BODY"
assert_eq "duplicate slug status" "$DUP_CODE" "409"
assert_eq "duplicate slug error code" "$(json_field "$DUP_BODY" 'd["error"]["code"]')" "tenant_already_exists"

BAD_SLUG=$(http_call POST /api/v1/tenants '{"slug":"BAD_SLUG","name":"Invalid"}')
BAD_CODE=$(head -n1 <<< "$BAD_SLUG")
BAD_BODY=$(tail -n +2 <<< "$BAD_SLUG")
echo "POST invalid slug ($BAD_CODE) -> $BAD_BODY"
assert_eq "invalid slug status" "$BAD_CODE" "400"
assert_eq "invalid slug error code" "$(json_field "$BAD_BODY" 'd["error"]["code"]')" "invalid_request"

NF_TENANT=$(http_call GET /api/v1/tenants/00000000-0000-0000-0000-000000000001)
assert_eq "missing tenant status" "$(head -n1 <<< "$NF_TENANT")" "404"
assert_eq "missing tenant error code" "$(json_field "$(tail -n +2 <<< "$NF_TENANT")" 'd["error"]["code"]')" "tenant_not_found"

NF_TASK=$(http_call GET /api/v1/tasks/00000000-0000-0000-0000-000000000001)
assert_eq "missing task status" "$(head -n1 <<< "$NF_TASK")" "404"
assert_eq "missing task error code" "$(json_field "$(tail -n +2 <<< "$NF_TASK")" 'd["error"]["code"]')" "task_not_found"

PATCH_DESTROYED=$(http_call PATCH "/api/v1/tenants/$T1_ID" '{"name":"Nope","version":6}')
assert_eq "patch destroyed status" "$(head -n1 <<< "$PATCH_DESTROYED")" "409"
assert_eq "patch destroyed error code" "$(json_field "$(tail -n +2 <<< "$PATCH_DESTROYED")" 'd["error"]["code"]')" "tenant_update_not_allowed"

log_section "4. Concurrency Races: Simultaneous POST Slug & Simultaneous PATCH Version"
RACE_SLUG="sim-race-$RUN_ID"
RACE_DIR=$(mktemp -d)
PIDS=()
for i in $(seq 1 10); do
  (
    curl -s -o "$RACE_DIR/post_$i.body" -w '%{http_code}' -X POST "$API_URL/api/v1/tenants" \
      -H 'Content-Type: application/json' \
      -d "{\"slug\":\"$RACE_SLUG\",\"name\":\"Race $i\"}" > "$RACE_DIR/post_$i.code"
  ) &
  PIDS+=($!)
done
wait "${PIDS[@]}"

POST_201=0
POST_409=0
for i in $(seq 1 10); do
  c=$(cat "$RACE_DIR/post_$i.code")
  if [ "$c" = "201" ]; then
    POST_201=$((POST_201 + 1))
    RACE_TID=$(json_field "$(cat "$RACE_DIR/post_$i.body")" 'd["tenant"]["id"]')
  elif [ "$c" = "409" ]; then
    POST_409=$((POST_409 + 1))
  fi
done
echo "Simultaneous POST results: 201=$POST_201, 409=$POST_409"
assert_eq "concurrent POST winners" "$POST_201" "1"
assert_eq "concurrent POST losers" "$POST_409" "9"

RACE_ACTIVE=$(wait_tenant_status "$RACE_TID" "active")
RACE_VER=$(json_field "$RACE_ACTIVE" 'd["version"]')
PIDS=()
for i in $(seq 1 10); do
  (
    curl -s -o "$RACE_DIR/patch_$i.body" -w '%{http_code}' -X PATCH "$API_URL/api/v1/tenants/$RACE_TID" \
      -H 'Content-Type: application/json' \
      -d "{\"name\":\"Race Patch $i\",\"version\":$RACE_VER}" > "$RACE_DIR/patch_$i.code"
  ) &
  PIDS+=($!)
done
wait "${PIDS[@]}"

PATCH_202=0
PATCH_409_VER=0
for i in $(seq 1 10); do
  c=$(cat "$RACE_DIR/patch_$i.code")
  if [ "$c" = "202" ]; then
    PATCH_202=$((PATCH_202 + 1))
  elif [ "$c" = "409" ]; then
    err_code=$(json_field "$(cat "$RACE_DIR/patch_$i.body")" 'd["error"]["code"]')
    if [ "$err_code" = "tenant_version_conflict" ]; then
      PATCH_409_VER=$((PATCH_409_VER + 1))
    fi
  fi
done
rm -rf "$RACE_DIR"
echo "Simultaneous PATCH results: 202=$PATCH_202, 409(tenant_version_conflict)=$PATCH_409_VER"
assert_eq "concurrent PATCH winners" "$PATCH_202" "1"
assert_eq "concurrent PATCH version conflicts" "$PATCH_409_VER" "9"
wait_tenant_status "$RACE_TID" "active" >/dev/null

log_section "5. Worker Failure Injection (--fail-rate=1.0) & Failed -> Destroy Recovery"
WORKER_FAIL_RATE=1.0 WORKER_MIN_DELAY_MS=100 WORKER_MAX_DELAY_MS=150 docker compose up -d --wait worker
FAIL_SLUG="sim-fail-$RUN_ID"
FAIL_CREATE=$(http_call POST /api/v1/tenants "{\"slug\":\"$FAIL_SLUG\",\"name\":\"Sim Fail\"}")
FAIL_TID=$(json_field "$(tail -n +2 <<< "$FAIL_CREATE")" 'd["tenant"]["id"]')
FAILED_T=$(wait_tenant_status "$FAIL_TID" "failed")
echo "Failed tenant -> $FAILED_T"
assert_eq "failed tenant status" "$(json_field "$FAILED_T" 'd["status"]')" "failed"
assert_eq "failed tenant version" "$(json_field "$FAILED_T" 'd["version"]')" "2"

PATCH_FAILED=$(http_call PATCH "/api/v1/tenants/$FAIL_TID" '{"name":"Retry","version":2}')
assert_eq "patch failed tenant blocked" "$(json_field "$(tail -n +2 <<< "$PATCH_FAILED")" 'd["error"]["code"]')" "tenant_update_not_allowed"

echo "Restoring worker fail-rate=0.0 and deleting failed tenant..."
WORKER_FAIL_RATE=0.0 WORKER_MIN_DELAY_MS=100 WORKER_MAX_DELAY_MS=200 docker compose up -d --wait worker
DEL_FAILED=$(http_call DELETE "/api/v1/tenants/$FAIL_TID")
assert_eq "delete failed tenant accepted" "$(head -n1 <<< "$DEL_FAILED")" "202"
RECOVERED=$(wait_tenant_status "$FAIL_TID" "destroyed")
assert_eq "failed tenant destroyed version" "$(json_field "$RECOVERED" 'd["version"]')" "4"

log_section "6. Broker Messaging: Duplicate, Out-of-Order & Poison DLQ"
./scripts/publish_event.sh duplicate "$TASK1_ID" done
./scripts/publish_event.sh out-of-order "$TASK1_ID"
./scripts/publish_event.sh poison
sleep 0.6

AFTER_T1=$(curl -sf "$API_URL/api/v1/tenants/$T1_ID")
assert_eq "duplicate/out-of-order did not regress destroyed tenant" "$(json_field "$AFTER_T1" 'd["status"]')" "destroyed"
assert_eq "duplicate/out-of-order did not mutate version" "$(json_field "$AFTER_T1" 'd["version"]')" "6"

DLQ_OUT=$(./scripts/publish_event.sh dlq 5)
echo "DLQ contents:"
echo "$DLQ_OUT"
if grep -q "not-valid-json" <<< "$DLQ_OUT"; then
  echo "PASS: poison message routed to tasks.inbound.dlq"
  PASS_COUNT=$((PASS_COUNT + 1))
else
  echo "FAIL: poison message not found in tasks.inbound.dlq"
  FAIL_COUNT=$((FAIL_COUNT + 1))
fi

AFTER_HEALTH=$(curl -sf "$API_URL/healthz")
assert_eq "consumer survived poison message" "$(json_field "$AFTER_HEALTH" 'd["status"]')" "ok"

log_section "7. Persistence Across Control-Plane Restart"
docker compose restart controlplane
# Wait for /healthz after restart
for _ in $(seq 1 30); do
  if curl -sf "$API_URL/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.3
done
PERSISTED=$(curl -sf "$API_URL/api/v1/tenants/$T1_ID")
assert_eq "tenant survived controlplane restart" "$(json_field "$PERSISTED" 'd["status"]')" "destroyed"
assert_eq "tenant version preserved across restart" "$(json_field "$PERSISTED" 'd["version"]')" "6"

# Restore default worker settings
WORKER_FAIL_RATE=0.0 WORKER_MIN_DELAY_MS=300 WORKER_MAX_DELAY_MS=800 docker compose up -d --wait worker

log_section "Simulation Summary"
echo "Passed : $PASS_COUNT"
echo "Failed : $FAIL_COUNT"
echo "Report : $OUTPUT_FILE"

if [ "$FAIL_COUNT" -ne 0 ]; then
  exit 1
fi
