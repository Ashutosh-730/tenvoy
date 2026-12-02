// Package relay polls committed outbox events and publishes them to RabbitMQ.
package relay

import (
	"context"
	"log/slog"
	"time"

	"github.com/Ashutosh-730/tenvoy/internal/broker"
	"github.com/Ashutosh-730/tenvoy/internal/store"
)

// OutboxRelay polls committed outbox events from PostgreSQL and publishes them to RabbitMQ.
type OutboxRelay struct {
	store        *store.Store
	broker       *broker.Client
	pollInterval time.Duration
	batchSize    int
	logger       *slog.Logger
}

// NewOutboxRelay constructs an OutboxRelay.
func NewOutboxRelay(st *store.Store, br *broker.Client, pollInterval time.Duration, batchSize int, logger *slog.Logger) *OutboxRelay {
	if pollInterval <= 0 {
		pollInterval = 100 * time.Millisecond
	}
	if batchSize <= 0 {
		batchSize = 50
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &OutboxRelay{
		store:        st,
		broker:       br,
		pollInterval: pollInterval,
		batchSize:    batchSize,
		logger:       logger,
	}
}

// Run starts the polling relay loop until ctx is canceled.
func (r *OutboxRelay) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	r.logger.Info("outbox relay started", "poll_interval", r.pollInterval, "batch_size", r.batchSize)

	for {
		r.drainOnce(ctx)
		select {
		case <-ctx.Done():
			r.logger.Info("outbox relay stopped")
			return nil
		case <-ticker.C:
		}
	}
}

func (r *OutboxRelay) drainOnce(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		count, err := r.store.PublishOutboxBatch(ctx, r.batchSize, func(pCtx context.Context, msg store.OutboxMessage) error {
			pubCtx, cancel := context.WithTimeout(pCtx, 5*time.Second)
			defer cancel()
			return r.broker.Publish(pubCtx, msg.RoutingKey, msg.Payload)
		})
		if err != nil {
			r.logger.Warn("outbox relay batch failed", "published", count, "error", err)
			return
		}
		if count < r.batchSize {
			return
		}
	}
}
