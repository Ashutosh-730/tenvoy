package api

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/Ashutosh-730/tenvoy/internal/store"
	"github.com/gin-gonic/gin"
)

type tenantHandler struct {
	store  TenantStore
	logger *slog.Logger
}

func newTenantHandler(st TenantStore, logger *slog.Logger) *tenantHandler {
	return &tenantHandler{store: st, logger: logger}
}

type createTenantRequest struct {
	Slug string `json:"slug"`
	Name string `json:"name"`
}

type updateTenantRequest struct {
	Name    *string `json:"name"`
	Version *int64  `json:"version"`
}

type tenantMutationResponse struct {
	Tenant domain.Tenant `json:"tenant"`
	Task   domain.Task   `json:"task"`
}

type listTenantsResponse struct {
	Items  []domain.Tenant `json:"items"`
	Total  int             `json:"total"`
	Limit  int             `json:"limit"`
	Offset int             `json:"offset"`
}

func (h *tenantHandler) Create(c *gin.Context) {
	var req createTenantRequest
	if err := decodeStrictJSON(c.Request.Body, &req); err != nil {
		writeError(c, h.logger, err)
		return
	}

	tenant, task, err := h.store.CreateTenant(c.Request.Context(), req.Slug, req.Name)
	if err != nil {
		writeError(c, h.logger, err)
		return
	}
	c.JSON(http.StatusCreated, tenantMutationResponse{Tenant: tenant, Task: task})
}

func (h *tenantHandler) List(c *gin.Context) {
	filter, err := parseTenantFilter(c)
	if err != nil {
		writeError(c, h.logger, err)
		return
	}

	items, total, err := h.store.ListTenants(c.Request.Context(), filter)
	if err != nil {
		writeError(c, h.logger, err)
		return
	}
	c.JSON(http.StatusOK, listTenantsResponse{
		Items:  items,
		Total:  total,
		Limit:  filter.Limit,
		Offset: filter.Offset,
	})
}

func (h *tenantHandler) Get(c *gin.Context) {
	tenant, err := h.store.GetTenant(c.Request.Context(), c.Param("id"))
	if err != nil {
		writeError(c, h.logger, err)
		return
	}
	c.JSON(http.StatusOK, tenant)
}

func (h *tenantHandler) Update(c *gin.Context) {
	var req updateTenantRequest
	if err := decodeStrictJSON(c.Request.Body, &req); err != nil {
		writeError(c, h.logger, err)
		return
	}
	if req.Version == nil || *req.Version < 1 {
		writeError(c, h.logger, &domain.ValidationError{
			Field:   "version",
			Message: "version is required and must be >= 1",
		})
		return
	}

	tenant, task, err := h.store.UpdateTenant(c.Request.Context(), c.Param("id"), *req.Version, req.Name)
	if err != nil {
		writeError(c, h.logger, err)
		return
	}
	c.JSON(http.StatusAccepted, tenantMutationResponse{Tenant: tenant, Task: task})
}

func (h *tenantHandler) Delete(c *gin.Context) {
	tenant, task, err := h.store.DeleteTenant(c.Request.Context(), c.Param("id"))
	if err != nil {
		writeError(c, h.logger, err)
		return
	}
	c.JSON(http.StatusAccepted, tenantMutationResponse{Tenant: tenant, Task: task})
}

func parseTenantFilter(c *gin.Context) (store.TenantFilter, error) {
	limit, offset, err := parsePagination(c)
	if err != nil {
		return store.TenantFilter{}, err
	}
	filter := store.TenantFilter{
		Limit:  limit,
		Offset: offset,
	}
	if rawStatus := c.Query("status"); rawStatus != "" {
		st := domain.TenantStatus(rawStatus)
		switch st {
		case domain.TenantStatusProvisioning, domain.TenantStatusActive, domain.TenantStatusUpdating,
			domain.TenantStatusDestroying, domain.TenantStatusDestroyed, domain.TenantStatusFailed:
			filter.Status = &st
		default:
			return store.TenantFilter{}, &domain.ValidationError{Field: "status", Message: "unsupported tenant status"}
		}
	}
	if rawSlug := c.Query("slug"); rawSlug != "" {
		filter.Slug = &rawSlug
	}
	return filter, nil
}

func parsePagination(c *gin.Context) (int, int, error) {
	limit := 20
	if rawLimit := c.Query("limit"); rawLimit != "" {
		n, err := strconv.Atoi(rawLimit)
		if err != nil || n < 1 || n > 100 {
			return 0, 0, &domain.ValidationError{Field: "limit", Message: "limit must be between 1 and 100"}
		}
		limit = n
	}
	offset := 0
	if rawOffset := c.Query("offset"); rawOffset != "" {
		n, err := strconv.Atoi(rawOffset)
		if err != nil || n < 0 {
			return 0, 0, &domain.ValidationError{Field: "offset", Message: "offset must be >= 0"}
		}
		offset = n
	}
	return limit, offset, nil
}

func decodeStrictJSON(body io.Reader, dst any) error {
	if body == nil {
		return &domain.ValidationError{Message: "request body is required"}
	}
	dec := json.NewDecoder(io.LimitReader(body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return &domain.ValidationError{Message: "invalid JSON payload"}
	}
	if dec.More() {
		return &domain.ValidationError{Message: "unexpected trailing JSON data"}
	}
	return nil
}
