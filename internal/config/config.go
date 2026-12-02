// Package config loads runtime configuration from environment variables and CLI flags.
package config

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"
)

// ControlPlaneConfig holds configuration for the control-plane HTTP API, relay, and consumer.
type ControlPlaneConfig struct {
	HTTPAddr          string
	DatabaseURL       string
	AMQPURL           string
	OutboundQueue     string
	InboundQueue      string
	InboundDLQ        string
	RelayPollInterval time.Duration
	RelayBatchSize    int
	LogLevel          string
}

// WorkerConfig holds configuration for the worker simulator process.
type WorkerConfig struct {
	AMQPURL       string
	OutboundQueue string
	InboundQueue  string
	FailRate      float64
	MinDelay      time.Duration
	MaxDelay      time.Duration
	Prefetch      int
	LogLevel      string
}

// LoadControlPlane reads ControlPlaneConfig from environment variables with safe local defaults.
func LoadControlPlane() ControlPlaneConfig {
	return ControlPlaneConfig{
		HTTPAddr:          getEnv("HTTP_ADDR", ":8080"),
		DatabaseURL:       getEnv("DATABASE_URL", "postgres://tenvoy:tenvoy@localhost:5432/tenvoy?sslmode=disable"),
		AMQPURL:           getEnv("AMQP_URL", "amqp://guest:guest@localhost:5672/"),
		OutboundQueue:     getEnv("OUTBOUND_QUEUE", "tasks.outbound"),
		InboundQueue:      getEnv("INBOUND_QUEUE", "tasks.inbound"),
		InboundDLQ:        getEnv("INBOUND_DLQ", "tasks.inbound.dlq"),
		RelayPollInterval: getEnvDuration("RELAY_POLL_INTERVAL", 100*time.Millisecond),
		RelayBatchSize:    getEnvInt("RELAY_BATCH_SIZE", 50),
		LogLevel:          getEnv("LOG_LEVEL", "info"),
	}
}

// LoadWorker parses WorkerConfig from CLI flags (falling back to environment variables and defaults).
func LoadWorker(args []string) (WorkerConfig, error) {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)

	amqpURL := fs.String("amqp-url", getEnv("AMQP_URL", "amqp://guest:guest@localhost:5672/"), "RabbitMQ AMQP URL")
	outbound := fs.String("outbound-queue", getEnv("OUTBOUND_QUEUE", "tasks.outbound"), "Queue to consume tasks from")
	inbound := fs.String("inbound-queue", getEnv("INBOUND_QUEUE", "tasks.inbound"), "Queue to publish progress updates to")
	failRate := fs.Float64("fail-rate", getEnvFloat("WORKER_FAIL_RATE", 0.0), "Probability [0.0, 1.0] that a task fails")
	minDelayMs := fs.Int("min-delay-ms", getEnvInt("WORKER_MIN_DELAY_MS", 300), "Minimum simulated processing delay in milliseconds")
	maxDelayMs := fs.Int("max-delay-ms", getEnvInt("WORKER_MAX_DELAY_MS", 800), "Maximum simulated processing delay in milliseconds")
	prefetch := fs.Int("prefetch", getEnvInt("WORKER_PREFETCH", 4), "AMQP consumer prefetch count")
	logLevel := fs.String("log-level", getEnv("LOG_LEVEL", "info"), "Log level (debug, info, warn, error)")

	if err := fs.Parse(args); err != nil {
		return WorkerConfig{}, err
	}
	if *failRate < 0 || *failRate > 1 {
		return WorkerConfig{}, fmt.Errorf("fail-rate must be between 0.0 and 1.0, got %v", *failRate)
	}
	if *minDelayMs < 0 || *maxDelayMs < *minDelayMs {
		return WorkerConfig{}, fmt.Errorf("invalid delay range: min=%dms max=%dms", *minDelayMs, *maxDelayMs)
	}

	return WorkerConfig{
		AMQPURL:       *amqpURL,
		OutboundQueue: *outbound,
		InboundQueue:  *inbound,
		FailRate:      *failRate,
		MinDelay:      time.Duration(*minDelayMs) * time.Millisecond,
		MaxDelay:      time.Duration(*maxDelayMs) * time.Millisecond,
		Prefetch:      *prefetch,
		LogLevel:      *logLevel,
	}, nil
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func getEnvFloat(key string, fallback float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return fallback
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}
