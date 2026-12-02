package domain

import (
	"encoding/json"
	"regexp"
	"strings"
	"time"
)

// TimestampFormat ensures ISO 8601 UTC output with millisecond precision and Z suffix.
const TimestampFormat = "2006-01-02T15:04:05.000Z"

// Timestamp wraps time.Time to serialize deterministically with millisecond precision and Z suffix.
type Timestamp time.Time

// MarshalJSON formats the timestamp as ISO 8601 UTC with milliseconds.
func (t Timestamp) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Time(t).UTC().Format(TimestampFormat))
}

// UnmarshalJSON parses an RFC3339/ISO 8601 timestamp string.
func (t *Timestamp) UnmarshalJSON(data []byte) error {
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return err
	}
	*t = Timestamp(parsed.UTC())
	return nil
}

// Time returns the underlying UTC time.Time.
func (t Timestamp) Time() time.Time {
	return time.Time(t).UTC()
}

// TenantStatus represents the lifecycle state of a Tenant.
type TenantStatus string

// Supported tenant lifecycle statuses.
const (
	TenantStatusProvisioning TenantStatus = "provisioning"
	TenantStatusActive       TenantStatus = "active"
	TenantStatusUpdating     TenantStatus = "updating"
	TenantStatusDestroying   TenantStatus = "destroying"
	TenantStatusDestroyed    TenantStatus = "destroyed"
	TenantStatusFailed       TenantStatus = "failed"
)

var slugRegex = regexp.MustCompile(`^[a-z][-a-z0-9]{1,26}[a-z0-9]$`)

// Tenant represents a provisioned customer environment.
type Tenant struct {
	ID        string       `json:"id"`
	Slug      string       `json:"slug"`
	Name      string       `json:"name"`
	Status    TenantStatus `json:"status"`
	Version   int64        `json:"version"`
	CreatedAt Timestamp    `json:"created_at"`
	UpdatedAt Timestamp    `json:"updated_at"`
}

// ValidateSlug checks that the slug conforms to the k8s-namespace compatible format (3-28 chars).
func ValidateSlug(slug string) error {
	if !slugRegex.MatchString(slug) {
		return &ValidationError{Field: "slug", Message: ErrInvalidSlug.Error()}
	}
	return nil
}

// ValidateName checks that the tenant name contains non-whitespace characters and returns the trimmed value.
func ValidateName(name string) (string, error) {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return "", &ValidationError{Field: "name", Message: ErrEmptyName.Error()}
	}
	return trimmed, nil
}

// CanUpdate returns true if a tenant in the given status accepts PATCH updates.
func (s TenantStatus) CanUpdate() bool {
	return s == TenantStatusActive
}

// CanDelete returns true if a tenant in the given status accepts DELETE requests.
func (s TenantStatus) CanDelete() bool {
	return s == TenantStatusActive || s == TenantStatusFailed
}

// NextTenantStatus computes the resulting tenant status when a task reaches a terminal state.
func NextTenantStatus(current TenantStatus, taskType TaskType, taskOutcome TaskStatus) (TenantStatus, bool) {
	switch taskOutcome {
	case TaskStatusDone:
		switch taskType {
		case TaskTypeDeploy:
			if current == TenantStatusProvisioning {
				return TenantStatusActive, true
			}
		case TaskTypeUpdate:
			if current == TenantStatusUpdating {
				return TenantStatusActive, true
			}
		case TaskTypeDestroy:
			if current == TenantStatusDestroying {
				return TenantStatusDestroyed, true
			}
		}
	case TaskStatusFailed:
		if current == TenantStatusProvisioning || current == TenantStatusUpdating || current == TenantStatusDestroying {
			return TenantStatusFailed, true
		}
	}
	return current, false
}
