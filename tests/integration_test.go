//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/Ashutosh-730/tenvoy/internal/api"
	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/google/uuid"
)

type mutationResp struct {
	Tenant domain.Tenant `json:"tenant"`
	Task   domain.Task   `json:"task"`
}

func TestFullTenantLifecycleAndStateGuards(t *testing.T) {
	env := setupTestEnv(t)

	// 1. Create tenant -> provisioning + deploy task accepted + outbound event published.
	code, raw := env.doJSON(t, http.MethodPost, "/api/v1/tenants", map[string]string{
		"slug": "acme-prod",
		"name": "Acme Production",
	})
	if code != http.StatusCreated {
		t.Fatalf("create status = %d, want 201; body=%s", code, raw)
	}
	var created mutationResp
	if err := json.Unmarshal(raw, &created); err != nil {
		t.Fatalf("unmarshal create resp: %v", err)
	}
	if created.Tenant.Status != domain.TenantStatusProvisioning || created.Tenant.Version != 1 {
		t.Fatalf("unexpected initial tenant: %+v", created.Tenant)
	}
	if created.Task.Type != domain.TaskTypeDeploy || created.Task.Status != domain.TaskStatusAccepted {
		t.Fatalf("unexpected initial task: %+v", created.Task)
	}

	// Outbound event must recover id, type, tenant_id, status.
	outRaw := env.popOne(t, env.outboundQueue, 3*time.Second)
	var outEvent domain.TaskEvent
	if err := json.Unmarshal(outRaw, &outEvent); err != nil {
		t.Fatalf("unmarshal outbound event: %v", err)
	}
	if outEvent.ID != created.Task.ID || outEvent.Type != domain.TaskTypeDeploy || outEvent.TenantID != created.Tenant.ID {
		t.Fatalf("outbound event mismatch: %+v", outEvent)
	}

	// PATCH & DELETE must be rejected while provisioning.
	code, errRaw := env.doJSON(t, http.MethodPatch, "/api/v1/tenants/"+created.Tenant.ID, map[string]any{
		"name":    "Nope",
		"version": 1,
	})
	assertErrorCode(t, code, errRaw, http.StatusConflict, domain.CodeTenantUpdateNotAllowed)

	code, errRaw = env.doJSON(t, http.MethodDelete, "/api/v1/tenants/"+created.Tenant.ID, nil)
	assertErrorCode(t, code, errRaw, http.StatusConflict, domain.CodeTenantUpdateNotAllowed)

	// 2. Worker reports in_progress -> done.
	now := domain.Timestamp(time.Now().UTC().Truncate(time.Millisecond))
	env.publishProgress(t, domain.ProgressEvent{
		EventID: uuid.NewString(), TaskID: created.Task.ID, Status: domain.TaskStatusInProgress, OccurredAt: now,
	})
	env.waitTaskStatus(t, created.Task.ID, domain.TaskStatusInProgress)

	env.publishProgress(t, domain.ProgressEvent{
		EventID: uuid.NewString(), TaskID: created.Task.ID, Status: domain.TaskStatusDone, OccurredAt: now,
	})
	activeTenant := env.waitTenantStatus(t, created.Tenant.ID, domain.TenantStatusActive)
	if activeTenant.Version != 2 {
		t.Fatalf("expected version 2 after deploy done, got %d", activeTenant.Version)
	}

	// 3. PATCH active tenant -> updating (v3) + update task.
	code, raw = env.doJSON(t, http.MethodPatch, "/api/v1/tenants/"+activeTenant.ID, map[string]any{
		"name":    "Acme Global",
		"version": activeTenant.Version,
	})
	if code != http.StatusAccepted {
		t.Fatalf("patch status = %d, want 202; body=%s", code, raw)
	}
	var updated mutationResp
	if err := json.Unmarshal(raw, &updated); err != nil {
		t.Fatalf("unmarshal patch resp: %v", err)
	}
	if updated.Tenant.Status != domain.TenantStatusUpdating || updated.Tenant.Version != 3 {
		t.Fatalf("unexpected updating tenant: %+v", updated.Tenant)
	}
	_ = env.popOne(t, env.outboundQueue, 3*time.Second)

	// Worker completes update -> active (v4).
	env.publishProgress(t, domain.ProgressEvent{
		EventID: uuid.NewString(), TaskID: updated.Task.ID, Status: domain.TaskStatusInProgress, OccurredAt: now,
	})
	env.publishProgress(t, domain.ProgressEvent{
		EventID: uuid.NewString(), TaskID: updated.Task.ID, Status: domain.TaskStatusDone, OccurredAt: now,
	})
	activeAfterUpdate := env.waitTenantStatus(t, created.Tenant.ID, domain.TenantStatusActive)
	if activeAfterUpdate.Version != 4 || activeAfterUpdate.Name != "Acme Global" {
		t.Fatalf("unexpected active tenant after update: %+v", activeAfterUpdate)
	}

	// 4. DELETE active tenant -> destroying (v5) -> fail -> failed (v6) -> retry DELETE -> destroyed (v8).
	code, raw = env.doJSON(t, http.MethodDelete, "/api/v1/tenants/"+created.Tenant.ID, nil)
	if code != http.StatusAccepted {
		t.Fatalf("delete status = %d, want 202; body=%s", code, raw)
	}
	var destroy1 mutationResp
	_ = json.Unmarshal(raw, &destroy1)
	_ = env.popOne(t, env.outboundQueue, 3*time.Second)

	env.publishProgress(t, domain.ProgressEvent{
		EventID: uuid.NewString(), TaskID: destroy1.Task.ID, Status: domain.TaskStatusFailed, Error: "boom", OccurredAt: now,
	})
	failedTenant := env.waitTenantStatus(t, created.Tenant.ID, domain.TenantStatusFailed)
	if failedTenant.Version != 6 {
		t.Fatalf("expected version 6 after failed destroy, got %d", failedTenant.Version)
	}

	// Failed tenant cannot be PATCHed, but can be DELETEd.
	code, errRaw = env.doJSON(t, http.MethodPatch, "/api/v1/tenants/"+created.Tenant.ID, map[string]any{
		"name":    "Retry",
		"version": failedTenant.Version,
	})
	assertErrorCode(t, code, errRaw, http.StatusConflict, domain.CodeTenantUpdateNotAllowed)

	code, raw = env.doJSON(t, http.MethodDelete, "/api/v1/tenants/"+created.Tenant.ID, nil)
	if code != http.StatusAccepted {
		t.Fatalf("retry delete status = %d, want 202; body=%s", code, raw)
	}
	var destroy2 mutationResp
	_ = json.Unmarshal(raw, &destroy2)
	_ = env.popOne(t, env.outboundQueue, 3*time.Second)

	env.publishProgress(t, domain.ProgressEvent{
		EventID: uuid.NewString(), TaskID: destroy2.Task.ID, Status: domain.TaskStatusDone, OccurredAt: now,
	})
	destroyed := env.waitTenantStatus(t, created.Tenant.ID, domain.TenantStatusDestroyed)
	if destroyed.Version != 8 {
		t.Fatalf("expected version 8 after destroyed, got %d", destroyed.Version)
	}

	// Slug remains unique even against destroyed tenants.
	code, errRaw = env.doJSON(t, http.MethodPost, "/api/v1/tenants", map[string]string{
		"slug": "acme-prod",
		"name": "Reuse Attempt",
	})
	assertErrorCode(t, code, errRaw, http.StatusConflict, domain.CodeTenantAlreadyExists)
}

func TestMessagingIdempotencyOutOfOrderAndPoisonDLQ(t *testing.T) {
	env := setupTestEnv(t)

	code, raw := env.doJSON(t, http.MethodPost, "/api/v1/tenants", map[string]string{
		"slug": "msg-test",
		"name": "Messaging Tenant",
	})
	if code != http.StatusCreated {
		t.Fatalf("create status = %d; body=%s", code, raw)
	}
	var created mutationResp
	_ = json.Unmarshal(raw, &created)
	_ = env.popOne(t, env.outboundQueue, 3*time.Second)

	now := domain.Timestamp(time.Now().UTC().Truncate(time.Millisecond))
	doneEventID := uuid.NewString()

	// Out-of-order: `done` arrives BEFORE `in_progress`.
	doneEv := domain.ProgressEvent{
		EventID: doneEventID, TaskID: created.Task.ID, Status: domain.TaskStatusDone, OccurredAt: now,
	}
	env.publishProgress(t, doneEv)
	active := env.waitTenantStatus(t, created.Tenant.ID, domain.TenantStatusActive)
	if active.Version != 2 {
		t.Fatalf("expected version 2, got %d", active.Version)
	}

	// Exact duplicate of doneEv must be idempotent (version remains 2).
	env.publishProgress(t, doneEv)

	// Late/stale `in_progress` with a new event_id arriving AFTER `done` must not regress state.
	env.publishProgress(t, domain.ProgressEvent{
		EventID: uuid.NewString(), TaskID: created.Task.ID, Status: domain.TaskStatusInProgress, OccurredAt: now,
	})

	// Poison messages: malformed JSON and unknown task_id must go to DLQ without killing consumer.
	env.publishRaw(t, env.inboundQueue, []byte("{malformed-json"))
	dlqMsg1 := env.popOne(t, env.inboundDLQ, 3*time.Second)
	if string(dlqMsg1) != "{malformed-json" {
		t.Fatalf("unexpected dlq payload: %s", dlqMsg1)
	}

	unknownTaskEv := domain.ProgressEvent{
		EventID: uuid.NewString(), TaskID: uuid.NewString(), Status: domain.TaskStatusDone, OccurredAt: now,
	}
	env.publishProgress(t, unknownTaskEv)
	_ = env.popOne(t, env.inboundDLQ, 3*time.Second)

	// Verify consumer is still alive and state never regressed.
	time.Sleep(150 * time.Millisecond)
	taskAfter := env.waitTaskStatus(t, created.Task.ID, domain.TaskStatusDone)
	if taskAfter.Status != domain.TaskStatusDone {
		t.Fatalf("task regressed to %s", taskAfter.Status)
	}
	tenantAfter := env.waitTenantStatus(t, created.Tenant.ID, domain.TenantStatusActive)
	if tenantAfter.Version != 2 {
		t.Fatalf("tenant version changed unexpectedly to %d", tenantAfter.Version)
	}

	// Verify consumer still handles valid subsequent work.
	code, raw = env.doJSON(t, http.MethodPatch, "/api/v1/tenants/"+created.Tenant.ID, map[string]any{
		"name": "Still Alive", "version": 2,
	})
	if code != http.StatusAccepted {
		t.Fatalf("patch status = %d; body=%s", code, raw)
	}
	var upd mutationResp
	_ = json.Unmarshal(raw, &upd)
	_ = env.popOne(t, env.outboundQueue, 3*time.Second)
	env.publishProgress(t, domain.ProgressEvent{
		EventID: uuid.NewString(), TaskID: upd.Task.ID, Status: domain.TaskStatusDone, OccurredAt: now,
	})
	finalTenant := env.waitTenantStatus(t, created.Tenant.ID, domain.TenantStatusActive)
	if finalTenant.Version != 4 {
		t.Fatalf("expected version 4, got %d", finalTenant.Version)
	}
}

func TestOutboxNotWrittenOnValidationFailure(t *testing.T) {
	env := setupTestEnv(t)

	code, _ := env.doJSON(t, http.MethodPost, "/api/v1/tenants", map[string]string{
		"slug": "INVALID_SLUG",
		"name": "Bad",
	})
	if code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", code)
	}

	var count int
	if err := env.pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM outbox_events`).Scan(&count); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected 0 outbox events on failed create, got %d", count)
	}
}

func assertErrorCode(t *testing.T, status int, body []byte, wantStatus int, wantCode domain.ErrorCode) {
	t.Helper()
	if status != wantStatus {
		t.Fatalf("status = %d, want %d; body=%s", status, wantStatus, body)
	}
	var errResp api.ErrorResponse
	if err := json.Unmarshal(body, &errResp); err != nil {
		t.Fatalf("unmarshal error body: %v", err)
	}
	if errResp.Error.Code != wantCode {
		t.Fatalf("error code = %q, want %q", errResp.Error.Code, wantCode)
	}
}
