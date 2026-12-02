package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ApplyProgressEvent idempotently and order-tolerantly applies a worker progress update
// to a task and (on terminal status) transitions the owning tenant and increments its version.
// It returns applied=true if state changed, or applied=false if the event was a duplicate or stale no-op.
func (s *Store) ApplyProgressEvent(ctx context.Context, ev domain.ProgressEvent) (bool, error) {
	if err := ev.Validate(); err != nil {
		return false, err
	}
	if _, err := uuid.Parse(ev.TaskID); err != nil {
		return false, fmt.Errorf("%w: invalid task_id uuid", domain.ErrPoisonMessage)
	}

	var applied bool
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			INSERT INTO processed_events (event_id, task_id, status)
			VALUES ($1, $2, $3)
			ON CONFLICT (event_id) DO NOTHING
		`, ev.EventID, ev.TaskID, string(ev.Status))
		if err != nil {
			return fmt.Errorf("record processed_event: %w", err)
		}
		if tag.RowsAffected() == 0 {
			// Exact duplicate delivery of an already-processed event_id.
			applied = false
			return nil
		}

		taskRow := tx.QueryRow(ctx, `
			SELECT id, type, tenant_id, status, error_message, created_at, updated_at
			FROM tasks
			WHERE id = $1
			FOR UPDATE
		`, ev.TaskID)
		task, err := scanTask(taskRow)
		if err != nil {
			if errors.Is(err, domain.ErrTaskNotFound) {
				return fmt.Errorf("%w: unknown task_id %s", domain.ErrPoisonMessage, ev.TaskID)
			}
			return err
		}

		nextTaskStatus, changed := domain.TransitionTask(task.Status, ev.Status)
		if !changed {
			// Order-tolerant no-op (e.g., stale in_progress after done, or duplicate terminal update with new event_id).
			applied = false
			return nil
		}

		now := time.Now().UTC().Truncate(time.Millisecond)
		var errMsg *string
		if nextTaskStatus == domain.TaskStatusFailed && ev.Error != "" {
			msg := ev.Error
			errMsg = &msg
		}

		if _, err := tx.Exec(ctx, `
			UPDATE tasks
			SET status = $1, error_message = COALESCE($2, error_message), updated_at = $3
			WHERE id = $4
		`, string(nextTaskStatus), errMsg, now, task.ID); err != nil {
			return fmt.Errorf("update task status: %w", err)
		}

		if nextTaskStatus.IsTerminal() {
			tenant, err := lockTenantByID(ctx, tx, task.TenantID)
			if err != nil {
				return err
			}
			nextTenantStatus, ok := domain.NextTenantStatus(tenant.Status, task.Type, nextTaskStatus)
			if ok {
				if _, err := tx.Exec(ctx, `
					UPDATE tenants
					SET status = $1, version = version + 1, updated_at = $2
					WHERE id = $3
				`, string(nextTenantStatus), now, tenant.ID); err != nil {
					return fmt.Errorf("update tenant on terminal task: %w", err)
				}
			}
		}

		applied = true
		return nil
	})
	return applied, err
}
