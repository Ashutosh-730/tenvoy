// Command worker simulates asynchronous tenant provisioning tasks over RabbitMQ.
package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Ashutosh-730/tenvoy/internal/broker"
	"github.com/Ashutosh-730/tenvoy/internal/config"
	"github.com/Ashutosh-730/tenvoy/internal/domain"
	"github.com/google/uuid"
)

func main() {
	cfg, err := config.LoadWorker(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid worker flags: %v\n", err)
		os.Exit(2)
	}
	logger := newLogger(cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	topo := broker.Topology{
		OutboundQueue: cfg.OutboundQueue,
		InboundQueue:  cfg.InboundQueue,
		InboundDLQ:    cfg.InboundQueue + ".dlq",
	}
	mq, err := broker.Dial(ctx, cfg.AMQPURL, topo, logger)
	if err != nil {
		logger.Error("worker failed to connect to rabbitmq", "error", err)
		os.Exit(1)
	}
	defer func() { _ = mq.Close() }()

	logger.Info("worker simulator started",
		"outbound_queue", cfg.OutboundQueue,
		"inbound_queue", cfg.InboundQueue,
		"fail_rate", cfg.FailRate,
		"min_delay_ms", cfg.MinDelay.Milliseconds(),
		"max_delay_ms", cfg.MaxDelay.Milliseconds(),
	)

	err = mq.Consume(ctx, cfg.OutboundQueue, cfg.Prefetch, func(msgCtx context.Context, body []byte) error {
		return processTask(msgCtx, mq, cfg, logger, body)
	})
	if err != nil {
		logger.Error("worker exited with error", "error", err)
		os.Exit(1)
	}
	logger.Info("worker simulator stopped cleanly")
}

func processTask(ctx context.Context, mq *broker.Client, cfg config.WorkerConfig, logger *slog.Logger, body []byte) error {
	var task domain.TaskEvent
	if err := json.Unmarshal(body, &task); err != nil {
		return fmt.Errorf("%w: invalid task json: %v", domain.ErrPoisonMessage, err)
	}
	if task.ID == "" || !task.Type.IsValid() || task.TenantID == "" {
		return fmt.Errorf("%w: incomplete task payload", domain.ErrPoisonMessage)
	}

	logger.Info("processing task",
		"task_id", task.ID,
		"task_type", task.Type,
		"tenant_id", task.TenantID,
	)

	if err := publishProgress(ctx, mq, cfg.InboundQueue, task.ID, domain.TaskStatusInProgress, ""); err != nil {
		return err
	}

	delay := randomDelay(cfg.MinDelay, cfg.MaxDelay)
	if delay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}

	outcome := domain.TaskStatusDone
	errMsg := ""
	if shouldFail(cfg.FailRate) {
		outcome = domain.TaskStatusFailed
		errMsg = fmt.Sprintf("simulated %s provisioning failure", task.Type)
	}

	if err := publishProgress(ctx, mq, cfg.InboundQueue, task.ID, outcome, errMsg); err != nil {
		return err
	}

	logger.Info("completed task",
		"task_id", task.ID,
		"task_type", task.Type,
		"tenant_id", task.TenantID,
		"outcome", outcome,
	)
	return nil
}

func publishProgress(ctx context.Context, mq *broker.Client, queue, taskID string, status domain.TaskStatus, errMsg string) error {
	ev := domain.ProgressEvent{
		EventID:    uuid.NewString(),
		TaskID:     taskID,
		Status:     status,
		Error:      errMsg,
		OccurredAt: domain.Timestamp(time.Now().UTC().Truncate(time.Millisecond)),
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("marshal progress event: %w", err)
	}
	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return mq.Publish(pubCtx, queue, payload)
}

func shouldFail(failRate float64) bool {
	if failRate <= 0 {
		return false
	}
	if failRate >= 1 {
		return true
	}
	return randomUnitFloat() < failRate
}

func randomDelay(minD, maxD time.Duration) time.Duration {
	if maxD <= minD {
		return minD
	}
	span := maxD - minD
	return minD + time.Duration(randomUnitFloat()*float64(span))
}

func randomUnitFloat() float64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0
	}
	// Map 53 random bits into [0.0, 1.0).
	v := binary.BigEndian.Uint64(b[:]) >> 11
	return float64(v) / float64(uint64(1)<<53)
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}
