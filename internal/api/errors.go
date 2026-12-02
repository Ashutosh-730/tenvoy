package api

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/gin-gonic/gin"
)

// ErrorResponse is the structured JSON error envelope returned by all endpoints.
type ErrorResponse struct {
	Error ErrorDetail `json:"error"`
}

// ErrorDetail carries a machine-readable code, human-readable message, and optional context.
type ErrorDetail struct {
	Code    domain.ErrorCode `json:"code"`
	Message string           `json:"message"`
	Details map[string]any   `json:"details,omitempty"`
}

func writeError(c *gin.Context, logger *slog.Logger, err error) {
	var valErr *domain.ValidationError
	if errors.As(err, &valErr) {
		var details map[string]any
		if valErr.Field != "" {
			details = map[string]any{"field": valErr.Field}
		}
		c.AbortWithStatusJSON(http.StatusBadRequest, ErrorResponse{
			Error: ErrorDetail{
				Code:    domain.CodeInvalidRequest,
				Message: valErr.Error(),
				Details: details,
			},
		})
		return
	}

	switch {
	case errors.Is(err, domain.ErrTenantNotFound):
		c.AbortWithStatusJSON(http.StatusNotFound, ErrorResponse{
			Error: ErrorDetail{
				Code:    domain.CodeTenantNotFound,
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrTaskNotFound):
		c.AbortWithStatusJSON(http.StatusNotFound, ErrorResponse{
			Error: ErrorDetail{
				Code:    domain.CodeTaskNotFound,
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrTenantAlreadyExists):
		c.AbortWithStatusJSON(http.StatusConflict, ErrorResponse{
			Error: ErrorDetail{
				Code:    domain.CodeTenantAlreadyExists,
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrTenantVersionConflict):
		c.AbortWithStatusJSON(http.StatusConflict, ErrorResponse{
			Error: ErrorDetail{
				Code:    domain.CodeTenantVersionConflict,
				Message: err.Error(),
			},
		})
	case errors.Is(err, domain.ErrTenantUpdateNotAllowed):
		c.AbortWithStatusJSON(http.StatusConflict, ErrorResponse{
			Error: ErrorDetail{
				Code:    domain.CodeTenantUpdateNotAllowed,
				Message: err.Error(),
			},
		})
	default:
		reqID, _ := c.Get(requestIDKey)
		logger.Error("unhandled request error",
			"error", err,
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"request_id", reqID,
		)
		c.AbortWithStatusJSON(http.StatusInternalServerError, ErrorResponse{
			Error: ErrorDetail{
				Code:    domain.CodeInternalError,
				Message: "internal server error",
			},
		})
	}
}
