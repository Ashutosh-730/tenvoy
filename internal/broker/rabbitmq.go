// Package broker manages RabbitMQ topology, publisher confirms, and resilient message consumption.
package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Ashutosh-730/tenvoy/internal/domain"
	amqp "github.com/rabbitmq/amqp091-go"
)

const dlxExchange = "tasks.dlx"

// Topology defines the RabbitMQ queue names used by the control plane and worker.
type Topology struct {
	OutboundQueue string
	InboundQueue  string
	InboundDLQ    string
}

// Client manages RabbitMQ connections, topology declaration, publisher confirms, and resilient consumption.
type Client struct {
	url      string
	topology Topology
	logger   *slog.Logger

	mu     sync.Mutex
	conn   *amqp.Connection
	pubCh  *amqp.Channel
	confCh <-chan amqp.Confirmation
}

// Dial connects to RabbitMQ with bounded startup retries and declares the required queues and DLQ.
func Dial(ctx context.Context, url string, topology Topology, logger *slog.Logger) (*Client, error) {
	if logger == nil {
		logger = slog.Default()
	}
	c := &Client{
		url:      url,
		topology: topology,
		logger:   logger,
	}

	var lastErr error
	for attempt := 1; attempt <= 20; attempt++ {
		err := c.connect()
		if err == nil {
			return c, nil
		}
		lastErr = err
		delay := backoffDuration(attempt, 250*time.Millisecond, 5*time.Second)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}
	return nil, fmt.Errorf("connect to rabbitmq: %w", lastErr)
}

func (c *Client) connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn != nil && !c.conn.IsClosed() && c.pubCh != nil && !c.pubCh.IsClosed() {
		return nil
	}

	c.closeLocked()

	conn, err := amqp.Dial(c.url)
	if err != nil {
		return err
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return err
	}
	if err := declareTopology(ch, c.topology); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return err
	}
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("enable publisher confirms: %w", err)
	}

	c.conn = conn
	c.pubCh = ch
	c.confCh = ch.NotifyPublish(make(chan amqp.Confirmation, 64))
	return nil
}

func declareTopology(ch *amqp.Channel, topo Topology) error {
	if topo.InboundDLQ != "" {
		if err := ch.ExchangeDeclare(dlxExchange, "direct", true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare dlx exchange: %w", err)
		}
		if _, err := ch.QueueDeclare(topo.InboundDLQ, true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare inbound dlq: %w", err)
		}
		if err := ch.QueueBind(topo.InboundDLQ, topo.InboundDLQ, dlxExchange, false, nil); err != nil {
			return fmt.Errorf("bind inbound dlq: %w", err)
		}
	}

	if topo.OutboundQueue != "" {
		if _, err := ch.QueueDeclare(topo.OutboundQueue, true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare outbound queue: %w", err)
		}
	}

	if topo.InboundQueue != "" {
		var args amqp.Table
		if topo.InboundDLQ != "" {
			args = amqp.Table{
				"x-dead-letter-exchange":    dlxExchange,
				"x-dead-letter-routing-key": topo.InboundDLQ,
			}
		}
		if _, err := ch.QueueDeclare(topo.InboundQueue, true, false, false, false, args); err != nil {
			return fmt.Errorf("declare inbound queue: %w", err)
		}
	}
	return nil
}

// Ping verifies that the RabbitMQ connection is open, reconnecting if needed.
func (c *Client) Ping() error {
	c.mu.Lock()
	open := c.conn != nil && !c.conn.IsClosed()
	c.mu.Unlock()
	if open {
		return nil
	}
	return c.connect()
}

// Publish sends a persistent JSON message to the target queue and waits for broker confirmation.
func (c *Client) Publish(ctx context.Context, queueName string, body []byte) error {
	var lastErr error
	for attempt := 1; attempt <= 2; attempt++ {
		if err := c.publishOnce(ctx, queueName, body); err != nil {
			lastErr = err
			// Reset channel/connection before retry.
			c.mu.Lock()
			c.closeLocked()
			c.mu.Unlock()
			continue
		}
		return nil
	}
	return lastErr
}

func (c *Client) publishOnce(ctx context.Context, queueName string, body []byte) error {
	if err := c.connect(); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.pubCh == nil || c.pubCh.IsClosed() {
		return errors.New("publish channel is closed")
	}

	err := c.pubCh.PublishWithContext(
		ctx,
		"",
		queueName,
		false,
		false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Timestamp:    time.Now().UTC(),
			Body:         body,
		},
	)
	if err != nil {
		return fmt.Errorf("amqp publish: %w", err)
	}

	select {
	case confirm, ok := <-c.confCh:
		if !ok {
			return errors.New("broker confirmation channel closed")
		}
		if !confirm.Ack {
			return errors.New("broker nacked published message")
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// MessageHandler processes a single delivered message body.
// Returning an error wrapping domain.ErrPoisonMessage dead-letters the message without requeue.
// Any other non-nil error triggers backoff and requeue.
type MessageHandler func(ctx context.Context, body []byte) error

// Consume continuously consumes from queueName with automatic reconnect and exponential backoff.
func (c *Client) Consume(ctx context.Context, queueName string, prefetch int, handler MessageHandler) error {
	if prefetch <= 0 {
		prefetch = 4
	}
	reconnectAttempt := 0
	for {
		if ctx.Err() != nil {
			return nil
		}

		err := c.consumeSession(ctx, queueName, prefetch, handler)
		if ctx.Err() != nil {
			return nil
		}

		reconnectAttempt++
		delay := backoffDuration(reconnectAttempt, 250*time.Millisecond, 10*time.Second)
		c.logger.Warn("amqp consumer disconnected, retrying",
			"queue", queueName,
			"error", err,
			"retry_in", delay,
		)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
}

func (c *Client) consumeSession(ctx context.Context, queueName string, prefetch int, handler MessageHandler) error {
	conn, err := amqp.Dial(c.url)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer func() { _ = ch.Close() }()

	if err := declareTopology(ch, c.topology); err != nil {
		return err
	}
	if err := ch.Qos(prefetch, 0, false); err != nil {
		return fmt.Errorf("set qos: %w", err)
	}

	deliveries, err := ch.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("start consume: %w", err)
	}

	c.logger.Info("amqp consumer listening", "queue", queueName)

	transientFailures := 0
	for {
		select {
		case <-ctx.Done():
			return nil
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("deliveries channel closed")
			}
			err := handler(ctx, d.Body)
			if err == nil {
				transientFailures = 0
				if ackErr := d.Ack(false); ackErr != nil {
					return fmt.Errorf("ack delivery: %w", ackErr)
				}
				continue
			}

			if errors.Is(err, domain.ErrPoisonMessage) {
				transientFailures = 0
				c.logger.Error("poison message routed to DLQ",
					"queue", queueName,
					"error", err,
					"payload_bytes", len(d.Body),
				)
				if nackErr := d.Nack(false, false); nackErr != nil {
					return fmt.Errorf("nack poison delivery: %w", nackErr)
				}
				continue
			}

			transientFailures++
			delay := backoffDuration(transientFailures, 200*time.Millisecond, 5*time.Second)
			c.logger.Warn("transient handler failure, requeueing delivery",
				"queue", queueName,
				"error", err,
				"backoff", delay,
			)
			select {
			case <-ctx.Done():
				_ = d.Nack(false, true)
				return nil
			case <-time.After(delay):
			}
			if nackErr := d.Nack(false, true); nackErr != nil {
				return fmt.Errorf("nack transient delivery: %w", nackErr)
			}
		}
	}
}

// Close closes the underlying RabbitMQ channel and connection.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closeLocked()
	return nil
}

func (c *Client) closeLocked() {
	if c.pubCh != nil {
		_ = c.pubCh.Close()
		c.pubCh = nil
		c.confCh = nil
	}
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
}

func backoffDuration(attempt int, base, maxDelay time.Duration) time.Duration {
	if attempt <= 1 {
		return base
	}
	d := base << min(attempt-1, 6)
	if d > maxDelay {
		return maxDelay
	}
	return d
}
