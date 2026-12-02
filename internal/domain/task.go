package domain

import "fmt"

// TaskType represents the operation a task performs on a tenant.
type TaskType string

// Supported task operation types.
const (
	TaskTypeDeploy  TaskType = "deploy"
	TaskTypeUpdate  TaskType = "update"
	TaskTypeDestroy TaskType = "destroy"
)

// TaskStatus represents the lifecycle state of a Task.
type TaskStatus string

// Supported task lifecycle statuses.
const (
	TaskStatusAccepted   TaskStatus = "accepted"
	TaskStatusInProgress TaskStatus = "in_progress"
	TaskStatusDone       TaskStatus = "done"
	TaskStatusFailed     TaskStatus = "failed"
)

// IsTerminal reports whether the task status is final (done or failed).
func (s TaskStatus) IsTerminal() bool {
	return s == TaskStatusDone || s == TaskStatusFailed
}

// IsValidProgressUpdate reports whether a worker progress message can carry this status.
func (s TaskStatus) IsValidProgressUpdate() bool {
	return s == TaskStatusInProgress || s == TaskStatusDone || s == TaskStatusFailed
}

// IsValid reports whether the task type is recognized.
func (t TaskType) IsValid() bool {
	return t == TaskTypeDeploy || t == TaskTypeUpdate || t == TaskTypeDestroy
}

// Task represents an asynchronous provisioning operation on a tenant.
type Task struct {
	ID           string     `json:"id"`
	Type         TaskType   `json:"type"`
	TenantID     string     `json:"tenant_id"`
	Status       TaskStatus `json:"status"`
	ErrorMessage *string    `json:"error_message,omitempty"`
	CreatedAt    Timestamp  `json:"created_at"`
	UpdatedAt    Timestamp  `json:"updated_at"`
}

// TaskEvent is the outbound event schema published to the broker when a task is created.
// The task ID doubles as the event ID.
type TaskEvent struct {
	ID        string     `json:"id"`
	Type      TaskType   `json:"type"`
	TenantID  string     `json:"tenant_id"`
	Status    TaskStatus `json:"status"`
	CreatedAt Timestamp  `json:"created_at"`
}

// ProgressEvent is the inbound event schema published by workers back to the control plane.
type ProgressEvent struct {
	EventID    string     `json:"event_id"`
	TaskID     string     `json:"task_id"`
	Status     TaskStatus `json:"status"`
	Error      string     `json:"error,omitempty"`
	OccurredAt Timestamp  `json:"occurred_at"`
}

// Validate checks that the inbound ProgressEvent carries required fields and a valid progress status.
func (e ProgressEvent) Validate() error {
	if e.EventID == "" {
		return fmt.Errorf("%w: missing event_id", ErrPoisonMessage)
	}
	if e.TaskID == "" {
		return fmt.Errorf("%w: missing task_id", ErrPoisonMessage)
	}
	if !e.Status.IsValidProgressUpdate() {
		return fmt.Errorf("%w: invalid progress status %q", ErrPoisonMessage, e.Status)
	}
	return nil
}

// TransitionTask evaluates whether applying incoming status to current is a valid forward transition.
// It returns (nextStatus, changed):
//   - If the task is already terminal, or incoming is a stale backward step (e.g. in_progress after done),
//     changed is false so the consumer treats it as an order-tolerant no-op.
//   - Terminal statuses (done/failed) are allowed directly from accepted to tolerate out-of-order delivery
//     where done arrives before in_progress.
func TransitionTask(current, incoming TaskStatus) (TaskStatus, bool) {
	if current.IsTerminal() {
		return current, false
	}

	switch incoming {
	case TaskStatusInProgress:
		if current == TaskStatusAccepted {
			return TaskStatusInProgress, true
		}
		return current, false
	case TaskStatusDone, TaskStatusFailed:
		if current == TaskStatusAccepted || current == TaskStatusInProgress {
			return incoming, true
		}
		return current, false
	default:
		return current, false
	}
}
