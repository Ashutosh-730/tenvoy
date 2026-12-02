# Architecture & Network Flow

This document describes the code architecture, container network topology, and end-to-end message flow for **Tenvoy**.

## 1. Network Flow & Container Topology

All runtime services run inside the Docker Compose bridge network (`tenvoy_default`) with explicit host port mappings for the HTTP API (`8080`), PostgreSQL (`5432`), AMQP (`5672`), and RabbitMQ Management (`15672`).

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

### Network Ports & Queues

| Component | Internal Address | Host Port | Protocol / Purpose |
| --- | --- | --- | --- |
| `controlplane` | `controlplane:8080` | `8080` | HTTP REST API (`/api/v1/*`, `/healthz`) |
| `postgres` | `postgres:5432` | `5432` | PostgreSQL 16 (`tenants`, `tasks`, `outbox_events`, `processed_events`) |
| `rabbitmq` (AMQP) | `rabbitmq:5672` | `5672` | Durable queues (`tasks.outbound`, `tasks.inbound`, `tasks.inbound.dlq`) |
| `rabbitmq` (UI) | `rabbitmq:15672` | `15672` | Management console & `rabbitmqadmin` HTTP API |

---

## 2. End-to-End Request & Event Sequence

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
