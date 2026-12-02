#!/usr/bin/env bash
set -euo pipefail

# Publishes events directly to RabbitMQ using rabbitmqadmin inside the running
# docker compose rabbitmq container. Supports zero-arg negative scenarios
# (auto-resolving the latest task from the control-plane API, or creating one
# if none exist) as well as explicit task IDs and raw payloads.

API_URL="${API_URL:-http://localhost:8080}"
RABBIT_USER="${RABBITMQ_USER:-guest}"
RABBIT_PASS="${RABBITMQ_PASS:-guest}"
INBOUND_QUEUE="${INBOUND_QUEUE:-tasks.inbound}"
DLQ_QUEUE="${INBOUND_DLQ:-tasks.inbound.dlq}"

usage() {
  cat <<'EOF'
Usage:
  ./scripts/publish_event.sh duplicate [TASK_ID] [in_progress|done|failed]
      Publishes the exact same event_id twice to verify consumer idempotency.
      If TASK_ID is omitted, uses the latest task from GET /api/v1/tasks (or creates one).

  ./scripts/publish_event.sh out-of-order [TASK_ID]
      Publishes 'done' followed by a stale 'in_progress' (new event_id) to verify order tolerance.

  ./scripts/publish_event.sh fail [TASK_ID] [error_message]
      Publishes a 'failed' progress event for TASK_ID (or the latest task).

  ./scripts/publish_event.sh poison
      Publishes malformed JSON to verify routing to tasks.inbound.dlq without crashing the consumer.

  ./scripts/publish_event.sh dlq [count]
      Fetches and displays messages from tasks.inbound.dlq (default count: 5).

  ./scripts/publish_event.sh raw PAYLOAD [routing_key]
  ./scripts/publish_event.sh PAYLOAD [routing_key]
      Publishes a raw payload directly to the given queue (default: tasks.inbound).
EOF
}

now_iso() {
  date -u +"%Y-%m-%dT%H:%M:%S.000Z"
}

new_uuid() {
  if command -v uuidgen >/dev/null 2>&1; then
    uuidgen | tr '[:upper:]' '[:lower:]'
  elif [ -r /proc/sys/kernel/random/uuid ]; then
    cat /proc/sys/kernel/random/uuid
  else
    python3 -c 'import uuid; print(uuid.uuid4())'
  fi
}

extract_first_id() {
  local json="$1"
  if command -v jq >/dev/null 2>&1; then
    printf '%s' "$json" | jq -r '.items[0].id // .task.id // empty'
  elif command -v python3 >/dev/null 2>&1; then
    printf '%s' "$json" | python3 -c '
import json, sys
d = json.load(sys.stdin)
items = d.get("items") or []
if items:
    print(items[0]["id"])
elif isinstance(d.get("task"), dict):
    print(d["task"]["id"])
'
  else
    printf '%s' "$json" | grep -oE '"id":"[0-9a-f-]{36}"' | head -n1 | cut -d'"' -f4 || true
  fi
}

resolve_task_id() {
  local provided="${1:-}"
  if [ -n "$provided" ]; then
    printf '%s' "$provided"
    return
  fi

  local tasks_json task_id
  if ! tasks_json=$(curl -sf "$API_URL/api/v1/tasks?limit=1"); then
    echo "Error: control-plane API is not reachable at $API_URL (is 'make up' running?)" >&2
    return 1
  fi
  task_id=$(extract_first_id "$tasks_json")

  if [ -z "$task_id" ]; then
    local slug create_json
    slug="neg-test-$(date -u +%s)"
    if ! create_json=$(curl -sf -X POST "$API_URL/api/v1/tenants" \
      -H 'Content-Type: application/json' \
      -d "{\"slug\":\"$slug\",\"name\":\"Negative Test\"}"); then
      echo "Error: failed to create demo tenant via $API_URL/api/v1/tenants" >&2
      return 1
    fi
    task_id=$(extract_first_id "$create_json")
    if [ -z "$task_id" ]; then
      echo "Error: created tenant $slug but could not parse task ID from response" >&2
      return 1
    fi
    echo "Created tenant $slug with task $task_id" >&2
  else
    echo "Using latest task $task_id from $API_URL/api/v1/tasks" >&2
  fi
  printf '%s' "$task_id"
}

publish_msg() {
  local routing_key="$1"
  local payload="$2"
  printf '%s' "$payload" | docker compose exec -T rabbitmq rabbitmqadmin \
    -u "$RABBIT_USER" \
    -p "$RABBIT_PASS" \
    publish \
    exchange=amq.default \
    routing_key="$routing_key"
}

if [ "$#" -lt 1 ]; then
  usage
  exit 1
fi

CMD="$1"
case "$CMD" in
  -h|--help|help)
    usage
    exit 0
    ;;
  duplicate)
    TASK_ID="$(resolve_task_id "${2:-}")"
    STATUS="${3:-done}"
    case "$STATUS" in
      in_progress|done|failed) ;;
      *)
        echo "Error: status must be one of: in_progress, done, failed" >&2
        exit 1
        ;;
    esac
    EVENT_ID="$(new_uuid)"
    TS="$(now_iso)"
    PAYLOAD=$(printf '{"event_id":"%s","task_id":"%s","status":"%s","occurred_at":"%s"}' \
      "$EVENT_ID" "$TASK_ID" "$STATUS" "$TS")
    echo "Publishing duplicate event_id=$EVENT_ID twice for task=$TASK_ID status=$STATUS"
    publish_msg "$INBOUND_QUEUE" "$PAYLOAD"
    publish_msg "$INBOUND_QUEUE" "$PAYLOAD"
    ;;
  out-of-order)
    TASK_ID="$(resolve_task_id "${2:-}")"
    TS="$(now_iso)"
    DONE_EVT="$(new_uuid)"
    STALE_EVT="$(new_uuid)"
    DONE_PAYLOAD=$(printf '{"event_id":"%s","task_id":"%s","status":"done","occurred_at":"%s"}' \
      "$DONE_EVT" "$TASK_ID" "$TS")
    STALE_PAYLOAD=$(printf '{"event_id":"%s","task_id":"%s","status":"in_progress","occurred_at":"%s"}' \
      "$STALE_EVT" "$TASK_ID" "$TS")
    echo "Publishing 'done' ($DONE_EVT) followed by stale 'in_progress' ($STALE_EVT) for task=$TASK_ID"
    publish_msg "$INBOUND_QUEUE" "$DONE_PAYLOAD"
    publish_msg "$INBOUND_QUEUE" "$STALE_PAYLOAD"
    ;;
  fail)
    TASK_ID="$(resolve_task_id "${2:-}")"
    ERR_MSG="${3:-manual broker failure injection}"
    ERR_MSG="${ERR_MSG//\\/\\\\}"
    ERR_MSG="${ERR_MSG//\"/\\\"}"
    EVENT_ID="$(new_uuid)"
    TS="$(now_iso)"
    PAYLOAD=$(printf '{"event_id":"%s","task_id":"%s","status":"failed","error":"%s","occurred_at":"%s"}' \
      "$EVENT_ID" "$TASK_ID" "$ERR_MSG" "$TS")
    echo "Publishing 'failed' ($EVENT_ID) for task=$TASK_ID"
    publish_msg "$INBOUND_QUEUE" "$PAYLOAD"
    ;;
  poison)
    echo "Publishing malformed JSON to $INBOUND_QUEUE (expected to route to $DLQ_QUEUE)"
    publish_msg "$INBOUND_QUEUE" "{not-valid-json"
    ;;
  dlq)
    COUNT="${2:-5}"
    docker compose exec -T rabbitmq rabbitmqadmin \
      -u "$RABBIT_USER" \
      -p "$RABBIT_PASS" \
      get queue="$DLQ_QUEUE" count="$COUNT"
    ;;
  raw)
    if [ "$#" -lt 2 ]; then
      echo "Error: raw requires a payload argument" >&2
      exit 1
    fi
    ROUTING_KEY="${3:-$INBOUND_QUEUE}"
    publish_msg "$ROUTING_KEY" "$2"
    ;;
  *)
    ROUTING_KEY="${2:-$INBOUND_QUEUE}"
    publish_msg "$ROUTING_KEY" "$1"
    ;;
esac
