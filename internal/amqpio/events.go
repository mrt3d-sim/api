package amqpio

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/mrt3d-sim/api/internal/events"
)

// ConsumeEvents applies simulator snapshot and delta messages from the durable topic exchange
// until ctx ends (nil). It declares the exchange and a server-named exclusive auto-delete queue
// bound to "snapshot" and "delta" (auto-ack), and redeclares and resumes after every reconnect.
// Undecodable messages are logged and skipped. apply runs on the consumer goroutine, in order.
func ConsumeEvents(ctx context.Context, c *Conn, exchange string, apply func(events.Event)) error {
	return consume(ctx, c, exchange, apply, nil)
}

func consume(ctx context.Context, c *Conn, exchange string, apply func(events.Event), onReady func()) error {
	var gen uint64
	for {
		g, err := c.await(ctx, gen)
		if err != nil {
			if errors.Is(err, ErrDisconnected) || ctx.Err() != nil {
				return nil
			}
			return err
		}
		gen = g
		ch, _, err := c.Channel(ctx)
		if err != nil {
			continue
		}
		deliveries, err := subscribe(ch, exchange)
		if err != nil {
			c.log.Warn("event consumer setup failed, waiting for reconnect", "exchange", exchange, "err", err)
			_ = ch.Close()
			if !c.waitChange(ctx, gen) {
				return nil
			}
			continue
		}
		if onReady != nil {
			onReady()
		}
		pump(ctx, c.log, deliveries, apply)
		_ = ch.Close()
		if ctx.Err() != nil {
			return nil
		}
	}
}

// waitChange waits until the connection generation moves past gen or the connection goes down.
func (c *Conn) waitChange(ctx context.Context, gen uint64) bool {
	c.mu.Lock()
	changed := c.changed
	same := c.gen == gen && c.cur != nil
	c.mu.Unlock()
	if !same {
		return ctx.Err() == nil
	}
	select {
	case <-ctx.Done():
		return false
	case <-c.stop:
		return false
	case <-changed:
		return true
	}
}

func subscribe(ch *amqp.Channel, exchange string) (<-chan amqp.Delivery, error) {
	if err := ch.ExchangeDeclare(exchange, "topic", true, false, false, false, nil); err != nil {
		return nil, fmt.Errorf("declare exchange %s: %w", exchange, err)
	}
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		return nil, fmt.Errorf("declare queue: %w", err)
	}
	for _, key := range []string{string(events.KindSnapshot), string(events.KindDelta)} {
		if err := ch.QueueBind(q.Name, key, exchange, false, nil); err != nil {
			return nil, fmt.Errorf("bind %s: %w", key, err)
		}
	}
	d, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		return nil, fmt.Errorf("consume: %w", err)
	}
	return d, nil
}

func pump(ctx context.Context, log *slog.Logger, deliveries <-chan amqp.Delivery, apply func(events.Event)) {
	for {
		select {
		case <-ctx.Done():
			return
		case d, ok := <-deliveries:
			if !ok {
				return
			}
			ev, err := events.Decode(d.Body)
			if err != nil {
				log.Warn("event skipped: undecodable", "routing_key", d.RoutingKey, "body_bytes", len(d.Body))
				continue
			}
			apply(ev)
		}
	}
}
