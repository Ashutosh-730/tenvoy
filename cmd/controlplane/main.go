// Command controlplane runs the tenant provisioning HTTP API, outbox relay, and progress consumer.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Ashutosh-730/tenvoy/internal/api"
	"github.com/Ashutosh-730/tenvoy/internal/broker"
	"github.com/Ashutosh-730/tenvoy/internal/config"
	"github.com/Ashutosh-730/tenvoy/internal/consumer"
	"github.com/Ashutosh-730/tenvoy/internal/relay"
	"github.com/Ashutosh-730/tenvoy/internal/store"
)

func main() {
	cfg := config.LoadControlPlane()
	logger := newLogger(cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := store.NewPool(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("failed to connect to postgres", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := store.Migrate(ctx, pool); err != nil {
		logger.Error("failed to run migrations", "error", err)
		os.Exit(1)
	}
	logger.Info("database ready and migrations applied")

	topo := broker.Topology{
		OutboundQueue: cfg.OutboundQueue,
		InboundQueue:  cfg.InboundQueue,
		InboundDLQ:    cfg.InboundDLQ,
	}
	mq, err := broker.Dial(ctx, cfg.AMQPURL, topo, logger)
	if err != nil {
		logger.Error("failed to connect to rabbitmq", "error", err)
		os.Exit(1)
	}
	defer func() { _ = mq.Close() }()
	logger.Info("rabbitmq connected and topology declared")

	st := store.New(pool, cfg.OutboundQueue)
	outboxRelay := relay.NewOutboxRelay(st, mq, cfg.RelayPollInterval, cfg.RelayBatchSize, logger)
	progressConsumer := consumer.NewProgressConsumer(st, mq, cfg.InboundQueue, logger)

	router := api.NewRouter(st, st, api.HealthDeps{
		PingDB:     st.Ping,
		PingBroker: mq.Ping,
	}, logger)

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_ = outboxRelay.Run(ctx)
	}()
	go func() {
		defer wg.Done()
		_ = progressConsumer.Run(ctx)
	}()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("control-plane HTTP server listening", "addr", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		if err != nil {
			logger.Error("http server error", "error", err)
		}
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("http server shutdown error", "error", err)
	}
	wg.Wait()
	logger.Info("control-plane exited cleanly")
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
