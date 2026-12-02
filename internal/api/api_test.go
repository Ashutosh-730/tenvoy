package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/Ashutosh-730/tenvoy/internal/store"
)

type fakeStore struct {
	createFn func(ctx context.Context, slug, name string) (domain.Tenant, domain.Task, error)
	updateFn func(ctx context.Context, id string, version int64, name *string) (domain.Tenant, domain.Task, error)
	deleteFn func(ctx context.Context, id string) (domain.Tenant, domain.Task, error)
	getFn    func(ctx context.Context, id string) (domain.Tenant, error)
	listFn   func(ctx context.Context, f store.TenantFilter) ([]domain.Tenant, int, error)
	getTskFn func(ctx context.Context, id string) (domain.Task, error)
	lstTskFn func(ctx context.Context, f store.TaskFilter) ([]domain.Task, int, error)
}

func (f *fakeStore) CreateTenant(ctx context.Context, slug, name string) (domain.Tenant, domain.Task, error) {
	return f.createFn(ctx, slug, name)
}
func (f *fakeStore) UpdateTenant(ctx context.Context, id string, version int64, name *string) (domain.Tenant, domain.Task, error) {
	return f.updateFn(ctx, id, version, name)
}
func (f *fakeStore) DeleteTenant(ctx context.Context, id string) (domain.Tenant, domain.Task, error) {
	return f.deleteFn(ctx, id)
}
func (f *fakeStore) GetTenant(ctx context.Context, id string) (domain.Tenant, error) {
	return f.getFn(ctx, id)
}
func (f *fakeStore) ListTenants(ctx context.Context, filter store.TenantFilter) ([]domain.Tenant, int, error) {
	return f.listFn(ctx, filter)
}
func (f *fakeStore) GetTask(ctx context.Context, id string) (domain.Task, error) {
	return f.getTskFn(ctx, id)
}
func (f *fakeStore) ListTasks(ctx context.Context, filter store.TaskFilter) ([]domain.Task, int, error) {
	return f.lstTskFn(ctx, filter)
}

func TestAPIErrorMappingAndContracts(t *testing.T) {
	now := domain.Timestamp(time.Date(2026, 12, 2, 16, 0, 0, 0, time.UTC))
	st := &fakeStore{
		createFn: func(_ context.Context, slug, name string) (domain.Tenant, domain.Task, error) {
			if slug == "dup-slug" {
				return domain.Tenant{}, domain.Task{}, domain.ErrTenantAlreadyExists
			}
			return domain.Tenant{
				ID: "11111111-1111-1111-1111-111111111111", Slug: slug, Name: name,
				Status: domain.TenantStatusProvisioning, Version: 1, CreatedAt: now, UpdatedAt: now,
			}, domain.Task{
				ID: "22222222-2222-2222-2222-222222222222", Type: domain.TaskTypeDeploy,
				TenantID: "11111111-1111-1111-1111-111111111111", Status: domain.TaskStatusAccepted,
				CreatedAt: now, UpdatedAt: now,
			}, nil
		},
		getFn: func(_ context.Context, _ string) (domain.Tenant, error) {
			return domain.Tenant{}, domain.ErrTenantNotFound
		},
		updateFn: func(_ context.Context, _ string, version int64, _ *string) (domain.Tenant, domain.Task, error) {
			if version == 99 {
				return domain.Tenant{}, domain.Task{}, domain.ErrTenantVersionConflict
			}
			return domain.Tenant{}, domain.Task{}, domain.ErrTenantUpdateNotAllowed
		},
		deleteFn: func(_ context.Context, _ string) (domain.Tenant, domain.Task, error) {
			return domain.Tenant{}, domain.Task{}, domain.ErrTenantUpdateNotAllowed
		},
		getTskFn: func(_ context.Context, _ string) (domain.Task, error) {
			return domain.Task{}, domain.ErrTaskNotFound
		},
	}

	router := NewRouter(st, st, HealthDeps{
		PingDB:     func(context.Context) error { return nil },
		PingBroker: func() error { return nil },
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	cases := []struct {
		name       string
		method     string
		path       string
		body       string
		wantStatus int
		wantCode   domain.ErrorCode
	}{
		{"create ok", http.MethodPost, "/api/v1/tenants", `{"slug":"acme-1","name":"Acme"}`, http.StatusCreated, ""},
		{"create duplicate", http.MethodPost, "/api/v1/tenants", `{"slug":"dup-slug","name":"Acme"}`, http.StatusConflict, domain.CodeTenantAlreadyExists},
		{"create unknown field", http.MethodPost, "/api/v1/tenants", `{"slug":"acme-1","name":"Acme","extra":1}`, http.StatusBadRequest, domain.CodeInvalidRequest},
		{"get tenant not found", http.MethodGet, "/api/v1/tenants/11111111-1111-1111-1111-111111111111", "", http.StatusNotFound, domain.CodeTenantNotFound},
		{"patch missing version", http.MethodPatch, "/api/v1/tenants/11111111-1111-1111-1111-111111111111", `{"name":"X"}`, http.StatusBadRequest, domain.CodeInvalidRequest},
		{"patch version conflict", http.MethodPatch, "/api/v1/tenants/11111111-1111-1111-1111-111111111111", `{"name":"X","version":99}`, http.StatusConflict, domain.CodeTenantVersionConflict},
		{"patch update not allowed", http.MethodPatch, "/api/v1/tenants/11111111-1111-1111-1111-111111111111", `{"name":"X","version":1}`, http.StatusConflict, domain.CodeTenantUpdateNotAllowed},
		{"delete not allowed", http.MethodDelete, "/api/v1/tenants/11111111-1111-1111-1111-111111111111", "", http.StatusConflict, domain.CodeTenantUpdateNotAllowed},
		{"get task not found", http.MethodGet, "/api/v1/tasks/22222222-2222-2222-2222-222222222222", "", http.StatusNotFound, domain.CodeTaskNotFound},
		{"health ok", http.MethodGet, "/healthz", "", http.StatusOK, ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var bodyReader io.Reader
			if tc.body != "" {
				bodyReader = bytes.NewBufferString(tc.body)
			}
			req := httptest.NewRequest(tc.method, tc.path, bodyReader)
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantCode != "" {
				var errResp ErrorResponse
				if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
					t.Fatalf("unmarshal error response: %v", err)
				}
				if errResp.Error.Code != tc.wantCode {
					t.Fatalf("error code = %q, want %q", errResp.Error.Code, tc.wantCode)
				}
			}
		})
	}
}

func TestHealthDegraded(t *testing.T) {
	st := &fakeStore{}
	router := NewRouter(st, st, HealthDeps{
		PingDB:     func(context.Context) error { return errors.New("down") },
		PingBroker: func() error { return nil },
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))

	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec.Code)
	}
}
