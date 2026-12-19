package amqpio

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/mrt3d-sim/api/internal/events"
)

// ConsumeEvents applies simulator snapshot and delta messages from the durable topic exchange
// until ctx ends (nil). It declares the exchange and a server-named exclusive auto-delete queue
// bound to "snapshot" and "delta" (auto-ack), and redeclares and resumes after every reconnect.
// Undecodable messages are logged and skipped. apply runs on the consumer goroutine, in order.
func ConsumeEvents(ctx context.Context, c *Conn, exchange string, apply func(events.Event)) error {
	return consume(ctx, c, exchange, simKeys, decodeInto(apply), nil)
}

// ConsumeUserEvents hands the body of every account event of auth (`user.*`) to apply until ctx
// ends, the same way and on its own channel; a body that apply refuses is logged and skipped.
func ConsumeUserEvents(ctx context.Context, c *Conn, exchange string, apply func(body []byte) error) error {
	return consume(ctx, c, exchange, userKeys, apply, nil)
}

var (
	simKeys  = []string{string(events.KindSnapshot), string(events.KindDelta)}
	userKeys = []string{"user.*"}
)

func decodeInto(apply func(events.Event)) func([]byte) error {
	return func(body []byte) error {
		ev, err := events.Decode(body)
		if err == nil {
			apply(ev)
		}
		return err
	}
}

func consume(ctx context.Context, c *Conn, exchange string, keys []string, apply func(body []byte) error, onReady func(queue string)) error {
	var gen uint64
	for {
		if !c.isCurrent(gen) {
			g, err := c.await(ctx, gen)
			if err != nil {
				if errors.Is(err, ErrDisconnected) || ctx.Err() != nil {
					return nil
				}
				return err
			}
			gen = g
		}
		ch, _, err := c.Channel(ctx)
		if err != nil {
			c.log.Warn("event consumer channel failed, retrying", "exchange", exchange, "err", err)
			if !c.sleepCtx(ctx, retryDelay) {
				return nil
			}
			continue
		}
		deliveries, queue, err := subscribe(ch, exchange, keys)
		if err != nil {
			c.log.Warn("event consumer setup failed, retrying", "exchange", exchange, "err", err)
			_ = ch.Close()
			if !c.sleepCtx(ctx, retryDelay) {
				return nil
			}
			continue
		}
		if onReady != nil {
			onReady(queue)
		}
		pump(ctx, c.log, deliveries, apply)
		_ = ch.Close()
		if ctx.Err() != nil {
			return nil
		}
		// Channel-level loss (consumer cancelled, queue deleted) with the connection still up
		// resubscribes on the same generation; a lost connection waits for the next one.
		c.log.Warn("event consumer stopped, resubscribing", "exchange", exchange)
		if !c.sleepCtx(ctx, retryDelay) {
			return nil
		}
	}
}

// retryDelay spaces resubscribe attempts while the connection is still up.
const retryDelay = 500 * time.Millisecond

// isCurrent reports whether gen is the live connection generation.
func (c *Conn) isCurrent(gen uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return gen != 0 && c.cur != nil && c.gen == gen && !c.cur.IsClosed()
}

func (c *Conn) sleepCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-c.stop:
		return false
	case <-time.After(d):
		return true
	}
}

func subscribe(ch *amqp.Channel, exchange string, keys []string) (<-chan amqp.Delivery, string, error) {
	if err := ch.ExchangeDeclare(exchange, "topic", true, false, false, false, nil); err != nil {
		return nil, "", fmt.Errorf("declare exchange %s: %w", exchange, err)
	}
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		return nil, "", fmt.Errorf("declare queue: %w", err)
	}
	for _, key := range keys {
		if err := ch.QueueBind(q.Name, key, exchange, false, nil); err != nil {
			return nil, "", fmt.Errorf("bind %s: %w", key, err)
		}
	}
	d, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		return nil, "", fmt.Errorf("consume: %w", err)
	}
	return d, q.Name, nil
}

func pump(ctx context.Context, log *slog.Logger, deliveries <-chan amqp.Delivery, apply func(body []byte) error) {
	for {
		select {
		case <-ctx.Done():
			return
		case d, ok := <-deliveries:
			if !ok {
				return
			}
			if err := apply(d.Body); err != nil {
				log.Warn("event skipped: undecodable", "routing_key", d.RoutingKey, "body_bytes", len(d.Body))
			}
		}
	}
}
