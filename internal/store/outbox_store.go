package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// OutboxMessage represents a pending task event waiting to be published after DB commit.
type OutboxMessage struct {
	ID         string
	RoutingKey string
	Payload    []byte
}

// PublishOutboxBatch fetches pending outbox rows and publishes each one inside its own
// row-locked transaction so confirmed messages are never rolled back by a later failure.
func (s *Store) PublishOutboxBatch(ctx context.Context, batchSize int, publishFn func(ctx context.Context, msg OutboxMessage) error) (int, error) {
	if batchSize <= 0 {
		batchSize = 50
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id
		FROM outbox_events
		WHERE published_at IS NULL
		ORDER BY created_at ASC
		LIMIT $1
	`, batchSize)
	if err != nil {
		return 0, fmt.Errorf("list pending outbox ids: %w", err)
	}

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan outbox id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate outbox ids: %w", err)
	}
	rows.Close()

	publishedCount := 0
	for _, id := range ids {
		published, err := s.publishSingleOutbox(ctx, id, publishFn)
		if published {
			publishedCount++
		}
		if err != nil {
			return publishedCount, err
		}
	}
	return publishedCount, nil
}

func (s *Store) publishSingleOutbox(ctx context.Context, id string, publishFn func(ctx context.Context, msg OutboxMessage) error) (bool, error) {
	var published bool
	var publishErr error

	txErr := s.withTx(ctx, func(tx pgx.Tx) error {
		var msg OutboxMessage
		err := tx.QueryRow(ctx, `
			SELECT id, routing_key, payload
			FROM outbox_events
			WHERE id = $1 AND published_at IS NULL
			FOR UPDATE SKIP LOCKED
		`, id).Scan(&msg.ID, &msg.RoutingKey, &msg.Payload)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				// Already published or locked by another relay worker.
				return nil
			}
			return fmt.Errorf("lock outbox row %s: %w", id, err)
		}

		if err := publishFn(ctx, msg); err != nil {
			publishErr = err
			if _, updErr := tx.Exec(ctx, `
				UPDATE outbox_events
				SET attempts = attempts + 1, last_error = $1
				WHERE id = $2
			`, err.Error(), msg.ID); updErr != nil {
				return fmt.Errorf("record outbox failure: %w", updErr)
			}
			return nil
		}

		if _, err := tx.Exec(ctx, `
			UPDATE outbox_events
			SET published_at = NOW(), attempts = attempts + 1, last_error = NULL
			WHERE id = $1
		`, msg.ID); err != nil {
			return fmt.Errorf("mark outbox published: %w", err)
		}
		published = true
		return nil
	})
	if txErr != nil {
		return published, txErr
	}
	return published, publishErr
}
