//go:build integration

package tests

import (
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/Ashutosh-730/tenvoy/internal/api"
	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/google/uuid"
)

func TestConcurrentCreateSameSlug(t *testing.T) {
	env := setupTestEnv(t)

	const workers = 20
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)

	type result struct {
		status int
		code   domain.ErrorCode
	}
	results := make(chan result, workers)

	for range workers {
		go func() {
			defer wg.Done()
			<-start
			status, body := env.doJSON(t, http.MethodPost, "/api/v1/tenants", map[string]string{
				"slug": "race-slug",
				"name": "Race Tenant",
			})
			var errCode domain.ErrorCode
			if status != http.StatusCreated {
				var errResp api.ErrorResponse
				_ = json.Unmarshal(body, &errResp)
				errCode = errResp.Error.Code
			}
			results <- result{status: status, code: errCode}
		}()
	}

	close(start)
	wg.Wait()
	close(results)

	created := 0
	conflicts := 0
	for res := range results {
		switch res.status {
		case http.StatusCreated:
			created++
		case http.StatusConflict:
			if res.code != domain.CodeTenantAlreadyExists {
				t.Fatalf("unexpected conflict code: %q", res.code)
			}
			conflicts++
		default:
			t.Fatalf("unexpected HTTP status: %d", res.status)
		}
	}

	if created != 1 || conflicts != workers-1 {
		t.Fatalf("expected 1 created and %d conflicts, got created=%d conflicts=%d", workers-1, created, conflicts)
	}
}

func TestConcurrentPatchSameVersion(t *testing.T) {
	env := setupTestEnv(t)

	code, raw := env.doJSON(t, http.MethodPost, "/api/v1/tenants", map[string]string{
		"slug": "patch-race",
		"name": "Initial",
	})
	if code != http.StatusCreated {
		t.Fatalf("create status = %d; body=%s", code, raw)
	}
	var created mutationResp
	_ = json.Unmarshal(raw, &created)
	_ = env.popOne(t, env.outboundQueue, 3*time.Second)

	env.publishProgress(t, domain.ProgressEvent{
		EventID:    uuid.NewString(),
		TaskID:     created.Task.ID,
		Status:     domain.TaskStatusDone,
		OccurredAt: domain.Timestamp(time.Now().UTC().Truncate(time.Millisecond)),
	})
	active := env.waitTenantStatus(t, created.Tenant.ID, domain.TenantStatusActive)

	const workers = 20
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)

	type result struct {
		status int
		code   domain.ErrorCode
	}
	results := make(chan result, workers)

	for range workers {
		go func() {
			defer wg.Done()
			<-start
			status, body := env.doJSON(t, http.MethodPatch, "/api/v1/tenants/"+active.ID, map[string]any{
				"name":    "Updated Name",
				"version": active.Version,
			})
			var errCode domain.ErrorCode
			if status != http.StatusAccepted {
				var errResp api.ErrorResponse
				_ = json.Unmarshal(body, &errResp)
				errCode = errResp.Error.Code
			}
			results <- result{status: status, code: errCode}
		}()
	}

	close(start)
	wg.Wait()
	close(results)

	accepted := 0
	conflicts := 0
	for res := range results {
		switch res.status {
		case http.StatusAccepted:
			accepted++
		case http.StatusConflict:
			if res.code != domain.CodeTenantVersionConflict {
				t.Fatalf("expected %s, got %q", domain.CodeTenantVersionConflict, res.code)
			}
			conflicts++
		default:
			t.Fatalf("unexpected HTTP status: %d", res.status)
		}
	}

	if accepted != 1 || conflicts != workers-1 {
		t.Fatalf("expected 1 accepted and %d version conflicts, got accepted=%d conflicts=%d", workers-1, accepted, conflicts)
	}
}
