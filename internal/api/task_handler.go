package api

import (
	"log/slog"
	"net/http"

	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/Ashutosh-730/tenvoy/internal/store"
	"github.com/gin-gonic/gin"
)

type taskHandler struct {
	store  TaskStore
	logger *slog.Logger
}

func newTaskHandler(st TaskStore, logger *slog.Logger) *taskHandler {
	return &taskHandler{store: st, logger: logger}
}

type listTasksResponse struct {
	Items  []domain.Task `json:"items"`
	Total  int           `json:"total"`
	Limit  int           `json:"limit"`
	Offset int           `json:"offset"`
}

func (h *taskHandler) List(c *gin.Context) {
	filter, err := parseTaskFilter(c)
	if err != nil {
		writeError(c, h.logger, err)
		return
	}

	items, total, err := h.store.ListTasks(c.Request.Context(), filter)
	if err != nil {
		writeError(c, h.logger, err)
		return
	}
	c.JSON(http.StatusOK, listTasksResponse{
		Items:  items,
		Total:  total,
		Limit:  filter.Limit,
		Offset: filter.Offset,
	})
}

func (h *taskHandler) Get(c *gin.Context) {
	task, err := h.store.GetTask(c.Request.Context(), c.Param("id"))
	if err != nil {
		writeError(c, h.logger, err)
		return
	}
	c.JSON(http.StatusOK, task)
}

func parseTaskFilter(c *gin.Context) (store.TaskFilter, error) {
	limit, offset, err := parsePagination(c)
	if err != nil {
		return store.TaskFilter{}, err
	}
	filter := store.TaskFilter{
		Limit:  limit,
		Offset: offset,
	}
	if rawTenantID := c.Query("tenant_id"); rawTenantID != "" {
		filter.TenantID = &rawTenantID
	}
	if rawStatus := c.Query("status"); rawStatus != "" {
		st := domain.TaskStatus(rawStatus)
		switch st {
		case domain.TaskStatusAccepted, domain.TaskStatusInProgress, domain.TaskStatusDone, domain.TaskStatusFailed:
			filter.Status = &st
		default:
			return store.TaskFilter{}, &domain.ValidationError{Field: "status", Message: "unsupported task status"}
		}
	}
	if rawType := c.Query("type"); rawType != "" {
		tt := domain.TaskType(rawType)
		if !tt.IsValid() {
			return store.TaskFilter{}, &domain.ValidationError{Field: "type", Message: "unsupported task type"}
		}
		filter.Type = &tt
	}
	return filter, nil
}
