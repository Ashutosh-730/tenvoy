package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TenantFilter specifies filtering and pagination options for listing tenants.
type TenantFilter struct {
	Status *domain.TenantStatus
	Slug   *string
	Limit  int
	Offset int
}

// CreateTenant inserts a new tenant in provisioning state, creates its deploy task, and writes the outbox event atomically.
func (s *Store) CreateTenant(ctx context.Context, slug, name string) (domain.Tenant, domain.Task, error) {
	if err := domain.ValidateSlug(slug); err != nil {
		return domain.Tenant{}, domain.Task{}, err
	}
	trimmedName, err := domain.ValidateName(name)
	if err != nil {
		return domain.Tenant{}, domain.Task{}, err
	}

	now := time.Now().UTC().Truncate(time.Millisecond)
	tenant := domain.Tenant{
		ID:        uuid.NewString(),
		Slug:      slug,
		Name:      trimmedName,
		Status:    domain.TenantStatusProvisioning,
		Version:   1,
		CreatedAt: domain.Timestamp(now),
		UpdatedAt: domain.Timestamp(now),
	}
	task := domain.Task{
		ID:        uuid.NewString(),
		Type:      domain.TaskTypeDeploy,
		TenantID:  tenant.ID,
		Status:    domain.TaskStatusAccepted,
		CreatedAt: domain.Timestamp(now),
		UpdatedAt: domain.Timestamp(now),
	}

	err = s.withTx(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO tenants (id, slug, name, status, version, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
		`, tenant.ID, tenant.Slug, tenant.Name, string(tenant.Status), tenant.Version, now, now)
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return domain.ErrTenantAlreadyExists
			}
			return fmt.Errorf("insert tenant: %w", err)
		}

		return s.insertTaskAndOutbox(ctx, tx, task)
	})
	if err != nil {
		return domain.Tenant{}, domain.Task{}, err
	}
	return tenant, task, nil
}

// UpdateTenant applies a partial update to an active tenant with optimistic locking on version.
func (s *Store) UpdateTenant(ctx context.Context, id string, expectedVersion int64, name *string) (domain.Tenant, domain.Task, error) {
	if _, err := uuid.Parse(id); err != nil {
		return domain.Tenant{}, domain.Task{}, &domain.ValidationError{Field: "id", Message: "must be a valid UUID"}
	}
	if name == nil {
		return domain.Tenant{}, domain.Task{}, &domain.ValidationError{Field: "name", Message: "at least one updatable field (name) is required"}
	}
	trimmedName, err := domain.ValidateName(*name)
	if err != nil {
		return domain.Tenant{}, domain.Task{}, err
	}

	var updatedTenant domain.Tenant
	var task domain.Task

	err = s.withTx(ctx, func(tx pgx.Tx) error {
		current, err := lockTenantByID(ctx, tx, id)
		if err != nil {
			return err
		}

		// Check version before status so concurrent PATCH losers receive tenant_version_conflict
		// rather than tenant_update_not_allowed after the winner moves the tenant to updating.
		if current.Version != expectedVersion {
			return domain.ErrTenantVersionConflict
		}
		if !current.Status.CanUpdate() {
			return domain.ErrTenantUpdateNotAllowed
		}

		now := time.Now().UTC().Truncate(time.Millisecond)
		updatedTenant = current
		updatedTenant.Name = trimmedName
		updatedTenant.Status = domain.TenantStatusUpdating
		updatedTenant.Version = current.Version + 1
		updatedTenant.UpdatedAt = domain.Timestamp(now)

		_, err = tx.Exec(ctx, `
			UPDATE tenants
			SET name = $1, status = $2, version = $3, updated_at = $4
			WHERE id = $5
		`, updatedTenant.Name, string(updatedTenant.Status), updatedTenant.Version, now, updatedTenant.ID)
		if err != nil {
			return fmt.Errorf("update tenant: %w", err)
		}

		task = domain.Task{
			ID:        uuid.NewString(),
			Type:      domain.TaskTypeUpdate,
			TenantID:  updatedTenant.ID,
			Status:    domain.TaskStatusAccepted,
			CreatedAt: domain.Timestamp(now),
			UpdatedAt: domain.Timestamp(now),
		}
		return s.insertTaskAndOutbox(ctx, tx, task)
	})
	if err != nil {
		return domain.Tenant{}, domain.Task{}, err
	}
	return updatedTenant, task, nil
}

// DeleteTenant transitions an active or failed tenant to destroying and enqueues a destroy task.
func (s *Store) DeleteTenant(ctx context.Context, id string) (domain.Tenant, domain.Task, error) {
	if _, err := uuid.Parse(id); err != nil {
		return domain.Tenant{}, domain.Task{}, &domain.ValidationError{Field: "id", Message: "must be a valid UUID"}
	}

	var updatedTenant domain.Tenant
	var task domain.Task

	err := s.withTx(ctx, func(tx pgx.Tx) error {
		current, err := lockTenantByID(ctx, tx, id)
		if err != nil {
			return err
		}
		if !current.Status.CanDelete() {
			return domain.ErrTenantUpdateNotAllowed
		}

		now := time.Now().UTC().Truncate(time.Millisecond)
		updatedTenant = current
		updatedTenant.Status = domain.TenantStatusDestroying
		updatedTenant.Version = current.Version + 1
		updatedTenant.UpdatedAt = domain.Timestamp(now)

		_, err = tx.Exec(ctx, `
			UPDATE tenants
			SET status = $1, version = $2, updated_at = $3
			WHERE id = $4
		`, string(updatedTenant.Status), updatedTenant.Version, now, updatedTenant.ID)
		if err != nil {
			return fmt.Errorf("mark tenant destroying: %w", err)
		}

		task = domain.Task{
			ID:        uuid.NewString(),
			Type:      domain.TaskTypeDestroy,
			TenantID:  updatedTenant.ID,
			Status:    domain.TaskStatusAccepted,
			CreatedAt: domain.Timestamp(now),
			UpdatedAt: domain.Timestamp(now),
		}
		return s.insertTaskAndOutbox(ctx, tx, task)
	})
	if err != nil {
		return domain.Tenant{}, domain.Task{}, err
	}
	return updatedTenant, task, nil
}

// GetTenant retrieves a single tenant by ID.
func (s *Store) GetTenant(ctx context.Context, id string) (domain.Tenant, error) {
	if _, err := uuid.Parse(id); err != nil {
		return domain.Tenant{}, &domain.ValidationError{Field: "id", Message: "must be a valid UUID"}
	}

	row := s.pool.QueryRow(ctx, `
		SELECT id, slug, name, status, version, created_at, updated_at
		FROM tenants
		WHERE id = $1
	`, id)
	return scanTenant(row)
}

// ListTenants retrieves tenants matching the filter along with the total matching count.
func (s *Store) ListTenants(ctx context.Context, filter TenantFilter) ([]domain.Tenant, int, error) {
	var conditions []string
	var args []any

	if filter.Status != nil {
		args = append(args, string(*filter.Status))
		conditions = append(conditions, fmt.Sprintf("status = $%d", len(args)))
	}
	if filter.Slug != nil {
		args = append(args, *filter.Slug)
		conditions = append(conditions, fmt.Sprintf("slug = $%d", len(args)))
	}

	whereClause := ""
	if len(conditions) > 0 {
		whereClause = "WHERE " + strings.Join(conditions, " AND ")
	}

	var total int
	countQuery := fmt.Sprintf("SELECT COUNT(*) FROM tenants %s", whereClause)
	if err := s.pool.QueryRow(ctx, countQuery, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count tenants: %w", err)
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
		SELECT id, slug, name, status, version, created_at, updated_at
		FROM tenants
		%s
		ORDER BY created_at DESC, id ASC
		LIMIT $%d OFFSET $%d
	`, whereClause, len(args)-1, len(args))

	rows, err := s.pool.Query(ctx, listQuery, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("list tenants: %w", err)
	}
	defer rows.Close()

	tenants := make([]domain.Tenant, 0)
	for rows.Next() {
		t, err := scanTenant(rows)
		if err != nil {
			return nil, 0, err
		}
		tenants = append(tenants, t)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate tenants: %w", err)
	}
	return tenants, total, nil
}

func (s *Store) insertTaskAndOutbox(ctx context.Context, tx pgx.Tx, task domain.Task) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO tasks (id, type, tenant_id, status, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, task.ID, string(task.Type), task.TenantID, string(task.Status), task.CreatedAt.Time(), task.UpdatedAt.Time())
	if err != nil {
		return fmt.Errorf("insert task: %w", err)
	}

	event := domain.TaskEvent{
		ID:        task.ID,
		Type:      task.Type,
		TenantID:  task.TenantID,
		Status:    task.Status,
		CreatedAt: task.CreatedAt,
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal task event: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO outbox_events (id, routing_key, payload, created_at)
		VALUES ($1, $2, $3, $4)
	`, task.ID, s.outboundRoutingKey, payload, task.CreatedAt.Time())
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

func lockTenantByID(ctx context.Context, tx pgx.Tx, id string) (domain.Tenant, error) {
	row := tx.QueryRow(ctx, `
		SELECT id, slug, name, status, version, created_at, updated_at
		FROM tenants
		WHERE id = $1
		FOR UPDATE
	`, id)
	return scanTenant(row)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanTenant(row rowScanner) (domain.Tenant, error) {
	var t domain.Tenant
	var status string
	var createdAt, updatedAt time.Time
	err := row.Scan(&t.ID, &t.Slug, &t.Name, &status, &t.Version, &createdAt, &updatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Tenant{}, domain.ErrTenantNotFound
		}
		return domain.Tenant{}, fmt.Errorf("scan tenant: %w", err)
	}
	t.Status = domain.TenantStatus(status)
	t.CreatedAt = domain.Timestamp(createdAt.UTC())
	t.UpdatedAt = domain.Timestamp(updatedAt.UTC())
	return t, nil
}
