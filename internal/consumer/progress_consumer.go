// Package consumer processes inbound worker progress events idempotently.
package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/Ashutosh-730/tenvoy/internal/broker"
	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/Ashutosh-730/tenvoy/internal/store"
)

// ProgressConsumer reads worker progress updates from RabbitMQ and applies them idempotently to the store.
type ProgressConsumer struct {
	store     *store.Store
	broker    *broker.Client
	queueName string
	prefetch  int
	logger    *slog.Logger
}

// NewProgressConsumer constructs a ProgressConsumer.
func NewProgressConsumer(st *store.Store, br *broker.Client, queueName string, logger *slog.Logger) *ProgressConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &ProgressConsumer{
		store:     st,
		broker:    br,
		queueName: queueName,
		prefetch:  8,
		logger:    logger,
	}
}

// Run starts consuming inbound task progress events until ctx is canceled.
func (c *ProgressConsumer) Run(ctx context.Context) error {
	return c.broker.Consume(ctx, c.queueName, c.prefetch, c.HandleMessage)
}

// HandleMessage decodes a raw JSON progress payload and applies it idempotently.
// Invalid JSON or invalid fields return domain.ErrPoisonMessage so the broker routes them to the DLQ.
func (c *ProgressConsumer) HandleMessage(ctx context.Context, body []byte) error {
	var ev domain.ProgressEvent
	if err := json.Unmarshal(body, &ev); err != nil {
		return fmt.Errorf("%w: malformed json: %v", domain.ErrPoisonMessage, err)
	}
	if err := ev.Validate(); err != nil {
		return err
	}

	applied, err := c.store.ApplyProgressEvent(ctx, ev)
	if err != nil {
		return err
	}
	c.logger.Debug("processed progress event",
		"event_id", ev.EventID,
		"task_id", ev.TaskID,
		"status", ev.Status,
		"applied", applied,
	)
	return nil
}
