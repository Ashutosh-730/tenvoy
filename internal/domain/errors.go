// Package domain defines core tenant/task models, state transitions, and domain errors.
package domain

import (
	"errors"
	"fmt"
)

// ErrorCode is the machine-readable error identifier returned by the HTTP API.
type ErrorCode string

// Machine-readable API error codes.
const (
	CodeInvalidRequest         ErrorCode = "invalid_request"
	CodeTenantNotFound         ErrorCode = "tenant_not_found"
	CodeTenantAlreadyExists    ErrorCode = "tenant_already_exists"
	CodeTenantUpdateNotAllowed ErrorCode = "tenant_update_not_allowed"
	CodeTenantVersionConflict  ErrorCode = "tenant_version_conflict"
	CodeTaskNotFound           ErrorCode = "task_not_found"
	CodeInternalError          ErrorCode = "internal_error"
)

// Sentinel domain errors mapped by the HTTP layer.
var (
	ErrTenantNotFound         = errors.New("tenant not found")
	ErrTenantAlreadyExists    = errors.New("tenant already exists")
	ErrTenantUpdateNotAllowed = errors.New("tenant update not allowed in current state")
	ErrTenantVersionConflict  = errors.New("tenant version conflict")
	ErrTaskNotFound           = errors.New("task not found")
	ErrInvalidSlug            = errors.New("slug must be 3-28 lowercase alphanumeric or hyphen chars, starting with a letter and ending with a letter or digit")
	ErrEmptyName              = errors.New("name must not be empty")
	ErrPoisonMessage          = errors.New("poison message")
)

// ValidationError represents a client input validation failure.
type ValidationError struct {
	Field   string
	Message string
}

func (e *ValidationError) Error() string {
	if e.Field == "" {
		return e.Message
	}
	return fmt.Sprintf("%s: %s", e.Field, e.Message)
}
