// Package api provides the Gin HTTP router, handlers, and structured error mapping.
package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/Ashutosh-730/tenvoy/internal/store"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

const requestIDKey = "request_id"

// TenantStore defines the persistence operations required by tenant handlers.
type TenantStore interface {
	CreateTenant(ctx context.Context, slug, name string) (domain.Tenant, domain.Task, error)
	UpdateTenant(ctx context.Context, id string, expectedVersion int64, name *string) (domain.Tenant, domain.Task, error)
	DeleteTenant(ctx context.Context, id string) (domain.Tenant, domain.Task, error)
	GetTenant(ctx context.Context, id string) (domain.Tenant, error)
	ListTenants(ctx context.Context, filter store.TenantFilter) ([]domain.Tenant, int, error)
}

// TaskStore defines the read-only persistence operations required by task handlers.
type TaskStore interface {
	GetTask(ctx context.Context, id string) (domain.Task, error)
	ListTasks(ctx context.Context, filter store.TaskFilter) ([]domain.Task, int, error)
}

// HealthDeps captures dependency health checks for /healthz.
type HealthDeps struct {
	PingDB     func(ctx context.Context) error
	PingBroker func() error
}

// NewRouter constructs a configured Gin engine with all API routes and middleware.
func NewRouter(tenants TenantStore, tasks TaskStore, health HealthDeps, logger *slog.Logger) *gin.Engine {
	if logger == nil {
		logger = slog.Default()
	}

	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.HandleMethodNotAllowed = true

	r.Use(requestIDMiddleware())
	r.Use(structuredLoggerMiddleware(logger))
	r.Use(jsonRecoveryMiddleware(logger))

	r.NoRoute(func(c *gin.Context) {
		c.JSON(http.StatusNotFound, ErrorResponse{
			Error: ErrorDetail{
				Code:    domain.CodeInvalidRequest,
				Message: "route not found",
			},
		})
	})
	r.NoMethod(func(c *gin.Context) {
		c.JSON(http.StatusMethodNotAllowed, ErrorResponse{
			Error: ErrorDetail{
				Code:    domain.CodeInvalidRequest,
				Message: "method not allowed",
			},
		})
	})

	healthHandler := newHealthHandler(health)
	r.GET("/healthz", healthHandler.Health)

	th := newTenantHandler(tenants, logger)
	tkh := newTaskHandler(tasks, logger)

	v1 := r.Group("/api/v1")
	{
		v1.POST("/tenants", th.Create)
		v1.GET("/tenants", th.List)
		v1.GET("/tenants/:id", th.Get)
		v1.PATCH("/tenants/:id", th.Update)
		v1.DELETE("/tenants/:id", th.Delete)

		v1.GET("/tasks", tkh.List)
		v1.GET("/tasks/:id", tkh.Get)
	}

	return r
}

func requestIDMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		reqID := c.GetHeader("X-Request-ID")
		if reqID == "" {
			reqID = uuid.NewString()
		}
		c.Set(requestIDKey, reqID)
		c.Writer.Header().Set("X-Request-ID", reqID)
		c.Next()
	}
}

func structuredLoggerMiddleware(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		reqID, _ := c.Get(requestIDKey)
		logger.Info("http request",
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"status", c.Writer.Status(),
			"latency_ms", time.Since(start).Milliseconds(),
			"request_id", reqID,
		)
	}
}

func jsonRecoveryMiddleware(logger *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if rec := recover(); rec != nil {
				reqID, _ := c.Get(requestIDKey)
				logger.Error("panic recovered", "panic", rec, "request_id", reqID)
				c.AbortWithStatusJSON(http.StatusInternalServerError, ErrorResponse{
					Error: ErrorDetail{
						Code:    domain.CodeInternalError,
						Message: "internal server error",
					},
				})
			}
		}()
		c.Next()
	}
}
