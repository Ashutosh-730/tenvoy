# Tenvoy — Tenant Provisioning Control Plane

A Go + Gin control-plane service and worker simulator for asynchronous multi-tenant provisioning, backed by PostgreSQL and RabbitMQ.

## Architecture Overview

See [docs/architecture.md](docs/architecture.md) (or open [docs/architecture.html](docs/architecture.html) directly in a browser) for the network topology and end-to-end sequence diagrams.

### 1. System & Network Flow

All runtime components run inside the Docker Compose network (`tenvoy_default`) with host port mappings for API access, database inspection, and RabbitMQ management.

```mermaid
flowchart LR
    Client["External Client - curl or tests"] -->|"HTTP 8080"| API["controlplane - Gin HTTP API :8080"]
    Admin["Operator or Script"] -.->|"HTTP 15672"| MQMgmt["rabbitmq - Management UI :15672"]

    subgraph DockerNet["Docker Network: tenvoy_default"]
        subgraph CP["Container: controlplane"]
            API
            Relay["Outbox Relay"]
            Consumer["Inbound Progress Consumer"]
        end

        DB[("Container: postgres :5432")]

        subgraph MQ["Container: rabbitmq :5672 AMQP"]
            OutQ["Queue: tasks.outbound"]
            InQ["Queue: tasks.inbound"]
            DLQ["DLX: tasks.dlx to tasks.inbound.dlq"]
        end

        Worker["Container: worker simulator"]

        API -->|"TCP 5432 ACID Tx: Tenant + Task + Outbox"| DB
        Relay -->|"TCP 5432 Poll SKIP LOCKED"| DB
        Relay -->|"AMQP 5672 Publish with Confirms"| OutQ

        OutQ -->|"AMQP 5672 Consume TaskEvent"| Worker
        Worker -->|"AMQP 5672 Publish ProgressEvent"| InQ

        InQ -->|"AMQP 5672 Consume and Ack"| Consumer
        InQ -.->|"Nack requeue=false on poison"| DLQ
        Consumer -->|"TCP 5432 Idempotent Tx"| DB
    end
```

### 2. End-to-End Request & Event Sequence

```mermaid
sequenceDiagram
    autonumber
    participant C as HTTP Client
    participant API as Control Plane Gin
    participant DB as PostgreSQL 5432
    participant Relay as Outbox Relay
    participant MQ as RabbitMQ 5672
    participant W as Worker Simulator
    participant Con as Inbound Consumer

    C->>API: POST /api/v1/tenants with slug and name
    API->>DB: BEGIN Tx - INSERT tenant v1, task accepted, outbox - COMMIT
    API-->>C: 201 Created with tenant and task

    Relay->>DB: SELECT unpublished outbox FOR UPDATE SKIP LOCKED
    Relay->>MQ: Publish TaskEvent to tasks.outbound with confirm
    Relay->>DB: UPDATE outbox_events SET published_at = NOW

    MQ->>W: Deliver TaskEvent
    W->>MQ: Publish ProgressEvent in_progress with event_id_1
    MQ->>Con: Deliver event_id_1
    Con->>DB: Tx - INSERT processed_events, Task accepted to in_progress

    W->>MQ: Publish ProgressEvent done with event_id_2
    MQ->>Con: Deliver event_id_2
    Con->>DB: Tx - INSERT processed_events, Task to done, Tenant to active v2

    Note over Con,DB: Duplicate event_id or late in_progress is a no-op, malformed payloads go to tasks.inbound.dlq
```

### State Machines

**Tenant**:
- `POST /api/v1/tenants` → `provisioning` (`v1`) + `deploy` task (`accepted`)
- `PATCH /api/v1/tenants/:id` (only `active`, matching `version`) → `updating` (`v+1`) + `update` task (`accepted`)
- `DELETE /api/v1/tenants/:id` (only `active` or `failed`) → `destroying` (`v+1`) + `destroy` task (`accepted`)
- Terminal task outcomes:
  - `deploy done` → `active` (`v+1`)
  - `update done` → `active` (`v+1`)
  - `destroy done` → `destroyed` (`v+1`)
  - any `failed` → `failed` (`v+1`)

**Task**:
- `accepted` → `in_progress` → `done` | `failed`
- At most one open task (`accepted` or `in_progress`) exists per tenant at any time, enforced by tenant status guards and reinforced by a PostgreSQL partial unique index (`idx_tasks_one_open_per_tenant`).

---

## Quick Start (Cold Boot & Verification)

Prerequisites: **Docker** (with Docker Compose v2) and **Go** (1.27+) + **Make**.

```bash
git clone <your-repo> && cd <your-repo>
make up     # builds and boots Postgres, RabbitMQ, Control Plane (:8080), and Worker Simulator
make test   # runs unit tests + live integration & concurrency suite against Postgres & RabbitMQ
```

Additional commands:
- `make check` — runs formatting (`gofmt`), static analysis & security checks (`golangci-lint` with `gosec`), vulnerability scanning (`govulncheck`), and `make test`.
- `make simulate` — runs `./scripts/simulate.sh` end-to-end across all scenarios (lifecycle, errors, concurrency races, worker failures, duplicates, out-of-order, poison/DLQ, and restart persistence) and saves the full log to `simulation_report.log`.
- `make vuln` — runs `govulncheck ./...`.
- `make logs` — tails container logs.
- `make down` — stops and removes containers and volumes.

---

## Design Decisions & Trade-Offs

1. **Transactional Outbox (`outbox_events`) over direct broker publish**
   - Publishing directly inside an HTTP handler risks emitting events before commit or after a failed commit, or losing events if the broker is briefly unreachable after DB commit.
   - Instead, each tenant mutation writes `tenants`, `tasks`, and `outbox_events` in a single ACID transaction. A background relay (`internal/relay`) polls unpublished rows (`FOR UPDATE SKIP LOCKED`) and marks each row published only after receiving a RabbitMQ publisher confirm.
   - *Trade-off*: Adds a small relay poll interval (`100ms` default) in exchange for crash-safe publish-after-commit guarantees.

2. **Optimistic Locking & Concurrency Ordering**
   - `tenants.slug` has a database `UNIQUE` constraint covering all rows including `destroyed` tenants; concurrent `POST` requests with the same slug produce one `201 Created` and `tenant_already_exists` (`409`) for losers.
   - `PATCH /api/v1/tenants/:id` locks the tenant row (`FOR UPDATE`) and validates `version` **before** checking `status == active`. If two concurrent `PATCH` requests race with `version: 1`, the winner bumps the tenant to `updating` (`v2`) and the loser reliably receives `tenant_version_conflict` (`409`) instead of `tenant_update_not_allowed`.

3. **Idempotent, Order-Tolerant & Resilient Consumer**
   - **Idempotency**: Inbound progress events carry a stable `event_id`. The consumer inserts `(event_id)` into `processed_events` (`ON CONFLICT DO NOTHING`) inside the same transaction as the state update; duplicates exit cleanly as no-ops.
   - **Order-tolerance**: `domain.TransitionTask` ignores stale updates (`in_progress` arriving after `done`/`failed`, or any update on a terminal task) and allows direct `accepted -> done/failed` if `in_progress` was delayed/reordered.
   - **Resilience & Poison Handling**: Transient DB/broker failures trigger exponential backoff and requeue; malformed JSON, missing fields, invalid UUIDs, or unknown `task_id` values return `domain.ErrPoisonMessage` and are `Nack(requeue=false)`'d to the dead-letter queue (`tasks.inbound.dlq`).

4. **Layered Clean Architecture**
   - `internal/domain`: Pure entities, state machines, slug/name validation, and typed errors (no DB/HTTP framework imports).
   - `internal/store`: `pgxpool` persistence, embedded SQL migrations (`migrations/`), and transaction boundaries.
   - `internal/broker`: `amqp091-go` topology, publisher confirms, reconnect loops, and DLQ routing.
   - `internal/api`: Thin Gin HTTP layer mapping domain errors to consistent JSON responses.

---

## HTTP API Reference

Base URL: `http://localhost:8080`

### Health
- `GET /healthz` → `200 OK` (or `503 Service Unavailable` if Postgres/RabbitMQ is unreachable)

### Tenants
- `POST /api/v1/tenants` → `201 Created`
  ```json
  { "slug": "acme-prod", "name": "Acme Production" }
  ```
  Returns `{ "tenant": { ... }, "task": { ... } }`.

- `GET /api/v1/tenants?status=active&slug=acme-prod&limit=20&offset=0` → `200 OK`
  Returns `{ "items": [...], "total": 1, "limit": 20, "offset": 0 }`.

- `GET /api/v1/tenants/:id` → `200 OK`
  Returns the tenant object.

- `PATCH /api/v1/tenants/:id` → `202 Accepted`
  ```json
  { "name": "Acme Global", "version": 2 }
  ```
  Returns `{ "tenant": { ... }, "task": { ... } }`.

- `DELETE /api/v1/tenants/:id` → `202 Accepted`
  Allowed only when tenant status is `active` or `failed`. Returns `{ "tenant": { ... }, "task": { ... } }`.

### Tasks (Read-Only)
- `GET /api/v1/tasks?tenant_id=<uuid>&status=done&type=deploy&limit=20&offset=0` → `200 OK`
- `GET /api/v1/tasks/:id` → `200 OK`

### Error Envelope & Codes

All errors return structured JSON:
```json
{
  "error": {
    "code": "tenant_version_conflict",
    "message": "tenant version conflict"
  }
}
```

| Error Code | HTTP Status | Trigger |
| --- | --- | --- |
| `invalid_request` | `400` | Malformed JSON, invalid slug/name/UUID, missing `version` |
| `tenant_not_found` | `404` | Tenant ID does not exist |
| `task_not_found` | `404` | Task ID does not exist |
| `tenant_already_exists` | `409` | Duplicate `slug` (including `destroyed` tenants) |
| `tenant_version_conflict` | `409` | Stale `version` on `PATCH` |
| `tenant_update_not_allowed` | `409` | State guard violation (`PATCH` when not `active`, `DELETE` when not `active`/`failed`) |
| `internal_error` | `500` | Unexpected server failure |

---

## Usage & Negative-Scenario Reproduction

### 1. Happy Path (End-to-End Lifecycle)

```bash
# Create a tenant
CREATE_RESP=$(curl -s -X POST http://localhost:8080/api/v1/tenants \
  -H 'Content-Type: application/json' \
  -d '{"slug":"acme-demo","name":"Acme Demo"}')
echo "$CREATE_RESP"

TENANT_ID=$(echo "$CREATE_RESP" | jq -r '.tenant.id')

# Poll tenant and tasks until worker finishes deploy -> active (version 2)
sleep 1.5
curl -s "http://localhost:8080/api/v1/tenants/$TENANT_ID" | jq
curl -s "http://localhost:8080/api/v1/tasks?tenant_id=$TENANT_ID" | jq

# Update tenant (optimistic lock version=2)
curl -s -X PATCH "http://localhost:8080/api/v1/tenants/$TENANT_ID" \
  -H 'Content-Type: application/json' \
  -d '{"name":"Acme Renamed","version":2}' | jq

# Delete tenant once active (version=4)
sleep 1.5
curl -s -X DELETE "http://localhost:8080/api/v1/tenants/$TENANT_ID" | jq
```

### 2. Trigger Provisioning Failures via Worker Flags

Restart the worker with `--fail-rate=1` (via env var `WORKER_FAIL_RATE`):

```bash
WORKER_FAIL_RATE=1.0 WORKER_MIN_DELAY_MS=100 WORKER_MAX_DELAY_MS=200 docker compose up -d worker

# Create a tenant -> worker fails deploy -> tenant moves to "failed"
curl -s -X POST http://localhost:8080/api/v1/tenants \
  -H 'Content-Type: application/json' \
  -d '{"slug":"fail-demo","name":"Fail Demo"}' | jq

# Restore normal worker behavior
WORKER_FAIL_RATE=0.0 docker compose up -d worker
```

### 3. Inject Duplicate, Out-of-Order, Failure, and Poison Messages

Use `./scripts/publish_event.sh` (which publishes via RabbitMQ's `rabbitmqadmin` inside the running `rabbitmq` container; when `TASK_ID` is omitted it automatically targets the latest task from `GET /api/v1/tasks` or creates a demo tenant):

```bash
# Duplicate delivery (publishes the same event_id twice -> second is an idempotent no-op)
./scripts/publish_event.sh duplicate

# Out-of-order delivery (publishes 'done' followed by stale 'in_progress' -> state does not regress)
./scripts/publish_event.sh out-of-order

# Direct failure injection (for an explicit task ID or the latest task)
./scripts/publish_event.sh fail

# Poison message (malformed JSON -> consumer stays healthy and routes payload to tasks.inbound.dlq)
./scripts/publish_event.sh poison

# Custom raw payload (e.g. targeting a specific task ID)
TASK_ID=$(curl -sf "http://localhost:8080/api/v1/tasks?limit=1" | jq -r '.items[0].id')
./scripts/publish_event.sh raw "{\"event_id\":\"11111111-1111-1111-1111-111111111111\",\"task_id\":\"$TASK_ID\",\"status\":\"done\",\"occurred_at\":\"2026-12-02T16:00:00.000Z\"}"
```

Inspect dead-lettered messages in RabbitMQ Management UI (`http://localhost:15672`, `guest`/`guest`) or via CLI:
```bash
./scripts/publish_event.sh dlq 5
```
