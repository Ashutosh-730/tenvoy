CREATE TABLE IF NOT EXISTS tenants (
    id         UUID PRIMARY KEY,
    slug       TEXT NOT NULL UNIQUE,
    name       TEXT NOT NULL,
    status     TEXT NOT NULL CHECK (status IN ('provisioning', 'active', 'updating', 'destroying', 'destroyed', 'failed')),
    version    BIGINT NOT NULL DEFAULT 1 CHECK (version >= 1),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tenants_status_created ON tenants (status, created_at DESC);

CREATE TABLE IF NOT EXISTS tasks (
    id            UUID PRIMARY KEY,
    type          TEXT NOT NULL CHECK (type IN ('deploy', 'update', 'destroy')),
    tenant_id     UUID NOT NULL REFERENCES tenants(id),
    status        TEXT NOT NULL CHECK (status IN ('accepted', 'in_progress', 'done', 'failed')),
    error_message TEXT NULL,
    created_at    TIMESTAMPTZ NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL
);

-- Belt-and-suspenders DB invariant enforcing at most one open task per tenant.
CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_one_open_per_tenant
    ON tasks (tenant_id)
    WHERE status IN ('accepted', 'in_progress');

CREATE INDEX IF NOT EXISTS idx_tasks_tenant_created ON tasks (tenant_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_tasks_status_created ON tasks (status, created_at DESC);

CREATE TABLE IF NOT EXISTS outbox_events (
    id           UUID PRIMARY KEY,
    routing_key  TEXT NOT NULL,
    payload      JSONB NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ NULL,
    attempts     INT NOT NULL DEFAULT 0,
    last_error   TEXT NULL
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox_events (created_at ASC)
    WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS processed_events (
    event_id     TEXT PRIMARY KEY,
    task_id      UUID NOT NULL,
    status       TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
