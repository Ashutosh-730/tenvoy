//go:build integration

// Package tests provides live integration and concurrency tests against Postgres and RabbitMQ.
package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/Ashutosh-730/tenvoy/internal/api"
	"github.com/Ashutosh-730/tenvoy/internal/broker"
	"github.com/Ashutosh-730/tenvoy/internal/consumer"
	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/Ashutosh-730/tenvoy/internal/relay"
	"github.com/Ashutosh-730/tenvoy/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

type testEnv struct {
	pool          *pgxpool.Pool
	store         *store.Store
	broker        *broker.Client
	server        *httptest.Server
	outboundQueue string
	inboundQueue  string
	inboundDLQ    string
	amqpURL       string
}

func setupTestEnv(t *testing.T) *testEnv {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	adminURL := envOr("TEST_DB_ADMIN_URL", "postgres://tenvoy:tenvoy@localhost:5432/postgres?sslmode=disable")
	dbURL := envOr("TEST_DB_URL", "postgres://tenvoy:tenvoy@localhost:5432/tenvoy_test?sslmode=disable")
	amqpURL := envOr("TEST_AMQP_URL", "amqp://guest:guest@localhost:5672/")

	adminPool, err := store.NewPool(ctx, adminURL)
	if err != nil {
		t.Fatalf("connect admin db: %v", err)
	}
	var exists bool
	if err := adminPool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = 'tenvoy_test')`).Scan(&exists); err != nil {
		adminPool.Close()
		t.Fatalf("check test db exists: %v", err)
	}
	if !exists {
		if _, err := adminPool.Exec(ctx, `CREATE DATABASE tenvoy_test`); err != nil {
			adminPool.Close()
			t.Fatalf("create test db: %v", err)
		}
	}
	adminPool.Close()

	pool, err := store.NewPool(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect test db: %v", err)
	}
	if err := store.Migrate(ctx, pool); err != nil {
		pool.Close()
		t.Fatalf("migrate test db: %v", err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE processed_events, outbox_events, tasks, tenants`); err != nil {
		pool.Close()
		t.Fatalf("truncate test db: %v", err)
	}

	suffix := uuid.NewString()[:8]
	topo := broker.Topology{
		OutboundQueue: "test.tasks.outbound." + suffix,
		InboundQueue:  "test.tasks.inbound." + suffix,
		InboundDLQ:    "test.tasks.inbound." + suffix + ".dlq",
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	mq, err := broker.Dial(ctx, amqpURL, topo, logger)
	if err != nil {
		pool.Close()
		t.Fatalf("dial rabbitmq: %v", err)
	}

	st := store.New(pool, topo.OutboundQueue)
	outboxRelay := relay.NewOutboxRelay(st, mq, 25*time.Millisecond, 50, logger)
	progressConsumer := consumer.NewProgressConsumer(st, mq, topo.InboundQueue, logger)

	runCtx, runCancel := context.WithCancel(context.Background())
	go func() { _ = outboxRelay.Run(runCtx) }()
	go func() { _ = progressConsumer.Run(runCtx) }()

	router := api.NewRouter(st, st, api.HealthDeps{
		PingDB:     st.Ping,
		PingBroker: mq.Ping,
	}, logger)
	srv := httptest.NewServer(router)

	t.Cleanup(func() {
		runCancel()
		srv.Close()
		_ = mq.Close()
		cleanupQueues(amqpURL, topo)
		pool.Close()
	})

	return &testEnv{
		pool:          pool,
		store:         st,
		broker:        mq,
		server:        srv,
		outboundQueue: topo.OutboundQueue,
		inboundQueue:  topo.InboundQueue,
		inboundDLQ:    topo.InboundDLQ,
		amqpURL:       amqpURL,
	}
}

func cleanupQueues(amqpURL string, topo broker.Topology) {
	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		return
	}
	defer func() { _ = conn.Close() }()
	ch, err := conn.Channel()
	if err != nil {
		return
	}
	defer func() { _ = ch.Close() }()
	_, _ = ch.QueueDelete(topo.OutboundQueue, false, false, false)
	_, _ = ch.QueueDelete(topo.InboundQueue, false, false, false)
	_, _ = ch.QueueDelete(topo.InboundDLQ, false, false, false)
}

func (e *testEnv) doJSON(t *testing.T, method, path string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, e.server.URL+path, reader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http %s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp.StatusCode, respBytes
}

func (e *testEnv) popOne(t *testing.T, queueName string, timeout time.Duration) []byte {
	t.Helper()
	conn, err := amqp.Dial(e.amqpURL)
	if err != nil {
		t.Fatalf("dial amqp: %v", err)
	}
	defer func() { _ = conn.Close() }()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatalf("open amqp channel: %v", err)
	}
	defer func() { _ = ch.Close() }()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		msg, ok, err := ch.Get(queueName, true)
		if err != nil {
			t.Fatalf("get from %s: %v", queueName, err)
		}
		if ok {
			return msg.Body
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for message on queue %s", queueName)
	return nil
}

func (e *testEnv) publishRaw(t *testing.T, queueName string, body []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := e.broker.Publish(ctx, queueName, body); err != nil {
		t.Fatalf("publish to %s: %v", queueName, err)
	}
}

func (e *testEnv) publishProgress(t *testing.T, ev domain.ProgressEvent) {
	t.Helper()
	raw, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal progress event: %v", err)
	}
	e.publishRaw(t, e.inboundQueue, raw)
}

func (e *testEnv) waitTenantStatus(t *testing.T, id string, want domain.TenantStatus) domain.Tenant {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		code, raw := e.doJSON(t, http.MethodGet, "/api/v1/tenants/"+id, nil)
		if code == http.StatusOK {
			var tenant domain.Tenant
			if err := json.Unmarshal(raw, &tenant); err == nil && tenant.Status == want {
				return tenant
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for tenant %s to reach %s", id, want)
	return domain.Tenant{}
}

func (e *testEnv) waitTaskStatus(t *testing.T, id string, want domain.TaskStatus) domain.Task {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		code, raw := e.doJSON(t, http.MethodGet, "/api/v1/tasks/"+id, nil)
		if code == http.StatusOK {
			var task domain.Task
			if err := json.Unmarshal(raw, &task); err == nil && task.Status == want {
				return task
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for task %s to reach %s", id, want)
	return domain.Task{}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
