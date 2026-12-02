package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// TaskFilter specifies filtering and pagination options for listing tasks.
type TaskFilter struct {
	TenantID *string
	Status   *domain.TaskStatus
	Type     *domain.TaskType
	Limit    int
	Offset   int
}

// GetTask retrieves a single task by ID.
func (s *Store) GetTask(ctx context.Context, id string) (domain.Task, error) {
	if _, err := uuid.Parse(id); err != nil {
		return domain.Task{}, &domain.ValidationError{Field: "id", Message: "must be a valid UUID"}
	}

	row := s.pool.QueryRow(ctx, `
		SELECT id, type, tenant_id, status, error_message, created_at, updated_at
		FROM tasks
		WHERE id = $1
	`, id)
	return scanTask(row)
}

// ListTasks retrieves tasks matching the filter along with the total matching count.
func (s *Store) ListTasks(ctx context.Context, filter TaskFilter) ([]domain.Task, int, error) {
	var conditions []string
	var args []any

	if filter.TenantID != nil {
		if _, err := uuid.Parse(*filter.TenantID); err != nil {
			return nil, 0, &domain.ValidationError{Field: "tenant_id", Message: "must be a valid UUID"}
		}
		args = append(args, *filter.TenantID)
		conditions = append(conditions, fmt.Sprintf("tenant_id = $%d", len(args)))
	}
	if filter.Status != nil {
		args = append(args, string(*filter.Status))
		conditions = append(conditions, fmt.Sprintf("status = $%d", len(args)))
	}
	if filter.Type != nil {
		args = append(args, string(*filter.Type))
		conditions = append(conditions, fmt.Sprintf("type = $%d", len(args)))
	}

	whereClause := ""
	if len(conditions) > 0 {
		whereClause = "WHERE " + strings.Join(conditions, " AND ")
	}

	var total int
	countQuery := fmt.Sprintf("SELECT COUNT(*) FROM tasks %s", whereClause)
	if err := s.pool.QueryRow(ctx, countQuery, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count tasks: %w", err)
	}

	limit := filter.Limit
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	args = append(args, limit, offset)
	listQuery := fmt.Sprintf(`
		SELECT id, type, tenant_id, status, error_message, created_at, updated_at
		FROM tasks
		%s
		ORDER BY created_at DESC, id ASC
		LIMIT $%d OFFSET $%d
	`, whereClause, len(args)-1, len(args))

	rows, err := s.pool.Query(ctx, listQuery, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list tasks: %w", err)
	}
	defer rows.Close()

	tasks := make([]domain.Task, 0)
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, 0, err
		}
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate tasks: %w", err)
	}
	return tasks, total, nil
}

func scanTask(row rowScanner) (domain.Task, error) {
	var t domain.Task
	var taskType, status string
	var createdAt, updatedAt time.Time
	err := row.Scan(&t.ID, &taskType, &t.TenantID, &status, &t.ErrorMessage, &createdAt, &updatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Task{}, domain.ErrTaskNotFound
		}
		return domain.Task{}, fmt.Errorf("scan task: %w", err)
	}
	t.Type = domain.TaskType(taskType)
	t.Status = domain.TaskStatus(status)
	t.CreatedAt = domain.Timestamp(createdAt.UTC())
	t.UpdatedAt = domain.Timestamp(updatedAt.UTC())
	return t, nil
}
