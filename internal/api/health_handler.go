package api

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

type healthHandler struct {
	deps HealthDeps
}

func newHealthHandler(deps HealthDeps) *healthHandler {
	return &healthHandler{deps: deps}
}

func (h *healthHandler) Health(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()

	checks := map[string]string{
		"postgres": "ok",
		"rabbitmq": "ok",
	}
	healthy := true

	if h.deps.PingDB != nil {
		if err := h.deps.PingDB(ctx); err != nil {
			checks["postgres"] = "unavailable"
			healthy = false
		}
	}
	if h.deps.PingBroker != nil {
		if err := h.deps.PingBroker(); err != nil {
			checks["rabbitmq"] = "unavailable"
			healthy = false
		}
	}

	status := http.StatusOK
	overall := "ok"
	if !healthy {
		status = http.StatusServiceUnavailable
		overall = "degraded"
	}

	c.JSON(status, gin.H{
		"status": overall,
		"checks": checks,
	})
}
