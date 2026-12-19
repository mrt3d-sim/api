package amqpio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/control"
	"github.com/mrt3d-sim/api/internal/logging"
)

// DefaultCommandTimeout is how long Send waits for the simulator's reply (API-07).
const DefaultCommandTimeout = 2 * time.Second

var _ control.Controller = (*RPC)(nil)

// RPC forwards commands to the simulator over the durable command queue (messages are transient and expire after the timeout, so a stale command never runs late) and waits for the reply
// on a server-named exclusive reply queue, matched by correlation id. It is the live
// control.Controller. The reply queue is redeclared per connection generation and after a
// channel loss on the same connection.
type RPC struct {
	c       *Conn
	queue   string
	timeout time.Duration
	log     *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	sess    *rpcSession
	pending map[string]chan amqp.Delivery
}

type rpcSession struct {
	ch         *amqp.Channel
	replyQueue string
}

// NewRPC starts the reply consumer on c; timeout <= 0 means DefaultCommandTimeout.
func NewRPC(c *Conn, queue string, timeout time.Duration, log *slog.Logger) *RPC {
	if timeout <= 0 {
		timeout = DefaultCommandTimeout
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &RPC{
		c: c, queue: queue, timeout: timeout, log: log,
		ctx: ctx, cancel: cancel, done: make(chan struct{}),
		pending: map[string]chan amqp.Delivery{},
	}
	go r.loop()
	return r
}

// Close stops the reply consumer. Pending Sends end with their timeout.
func (r *RPC) Close() {
	r.cancel()
	<-r.done
}

// Send publishes cmd and waits for its reply: an ack is returned, a reject as
// *control.RejectError, no reply within the timeout as control.ErrTimeout, and a down broker
// (or a reply consumer still reconnecting) as control.ErrBrokerUnavailable.
func (r *RPC) Send(ctx context.Context, cmd contracts.Command) (contracts.CommandAck, error) {
	deadline := time.Now().Add(r.timeout)
	body, err := json.Marshal(cmd)
	if err != nil {
		return contracts.CommandAck{}, fmt.Errorf("amqpio: marshal command: %w", err)
	}
	var head struct {
		Command       contracts.CommandName   `json:"command"`
		CorrelationID contracts.CorrelationId `json:"correlation_id"`
	}
	if err := json.Unmarshal(body, &head); err != nil {
		return contracts.CommandAck{}, fmt.Errorf("amqpio: read command head: %w", err)
	}
	id := head.CorrelationID.String()

	reply := make(chan amqp.Delivery, 1)
	r.mu.Lock()
	sess := r.sess
	if sess == nil {
		r.mu.Unlock()
		return contracts.CommandAck{}, control.ErrBrokerUnavailable
	}
	if _, dup := r.pending[id]; dup {
		r.mu.Unlock()
		return contracts.CommandAck{}, fmt.Errorf("amqpio: correlation id %s already pending", id)
	}
	r.pending[id] = reply
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.pending, id)
		r.mu.Unlock()
	}()

	var headers amqp.Table
	if rid := logging.RequestID(ctx); rid != "" {
		headers = amqp.Table{logging.RequestIDHeader: rid}
	}
	pctx, cancel := context.WithDeadline(ctx, deadline)
	err = sess.ch.PublishWithContext(pctx, "", r.queue, false, false, amqp.Publishing{
		Headers:       headers,
		ContentType:   "application/json",
		DeliveryMode:  amqp.Transient,
		Expiration:    strconv.FormatInt(r.timeout.Milliseconds(), 10),
		CorrelationId: id,
		ReplyTo:       sess.replyQueue,
		Body:          body,
	})
	cancel()
	if err != nil {
		r.log.WarnContext(ctx, "command publish failed", "command", string(head.Command), "err", err)
		return contracts.CommandAck{}, errors.Join(control.ErrBrokerUnavailable, err)
	}

	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case d := <-reply:
		return decodeReply(d.Body)
	case <-timer.C:
		r.log.WarnContext(ctx, "command timed out", "command", string(head.Command), "correlation_id", id)
		return contracts.CommandAck{}, control.ErrTimeout
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return contracts.CommandAck{}, control.ErrTimeout
		}
		return contracts.CommandAck{}, ctx.Err()
	}
}

func decodeReply(body []byte) (contracts.CommandAck, error) {
	var head struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(body, &head); err != nil {
		return contracts.CommandAck{}, fmt.Errorf("amqpio: decode reply: %w", err)
	}
	switch head.Status {
	case string(contracts.CommandAckStatusAck):
		var ack contracts.CommandAck
		if err := json.Unmarshal(body, &ack); err != nil {
			return contracts.CommandAck{}, fmt.Errorf("amqpio: decode ack: %w", err)
		}
		return ack, nil
	case string(contracts.Reject):
		var rej contracts.CommandReject
		if err := json.Unmarshal(body, &rej); err != nil {
			return contracts.CommandAck{}, fmt.Errorf("amqpio: decode reject: %w", err)
		}
		return contracts.CommandAck{}, &control.RejectError{Reject: rej}
	}
	return contracts.CommandAck{}, fmt.Errorf("amqpio: reply with unknown status %q", head.Status)
}

// loop keeps a reply consumer up, following the events consumer pattern: a lost connection waits
// for the next generation, a lost channel on a live connection resubscribes on the same one.
func (r *RPC) loop() {
	defer close(r.done)
	var gen uint64
	for {
		if !r.c.isCurrent(gen) {
			g, err := r.c.await(r.ctx, gen)
			if err != nil {
				return
			}
			gen = g
		}
		ch, _, err := r.c.Channel(r.ctx)
		if err != nil {
			r.log.Warn("command reply channel failed, retrying", "err", err)
			if !r.c.sleepCtx(r.ctx, retryDelay) {
				return
			}
			continue
		}
		deliveries, replyQueue, err := r.subscribe(ch)
		if err != nil {
			r.log.Warn("command reply setup failed, retrying", "queue", r.queue, "err", err)
			_ = ch.Close()
			if !r.c.sleepCtx(r.ctx, retryDelay) {
				return
			}
			continue
		}
		r.setSession(&rpcSession{ch: ch, replyQueue: replyQueue})
		r.dispatch(deliveries)
		r.setSession(nil)
		_ = ch.Close()
		if r.ctx.Err() != nil {
			return
		}
		r.log.Warn("command reply consumer stopped, resubscribing")
		if !r.c.sleepCtx(r.ctx, retryDelay) {
			return
		}
	}
}

func (r *RPC) subscribe(ch *amqp.Channel) (<-chan amqp.Delivery, string, error) {
	if _, err := ch.QueueDeclare(r.queue, true, false, false, false, nil); err != nil {
		return nil, "", fmt.Errorf("declare queue %s: %w", r.queue, err)
	}
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		return nil, "", fmt.Errorf("declare reply queue: %w", err)
	}
	d, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		return nil, "", fmt.Errorf("consume reply queue: %w", err)
	}
	return d, q.Name, nil
}

func (r *RPC) dispatch(deliveries <-chan amqp.Delivery) {
	for {
		select {
		case <-r.ctx.Done():
			return
		case d, ok := <-deliveries:
			if !ok {
				return
			}
			r.mu.Lock()
			waiter, found := r.pending[d.CorrelationId]
			r.mu.Unlock()
			if !found {
				r.log.Debug("command reply dropped: unknown or late correlation id", "correlation_id", d.CorrelationId)
				continue
			}
			select {
			case waiter <- d:
			default:
				r.log.Debug("command reply dropped: duplicate", "correlation_id", d.CorrelationId)
			}
		}
	}
}

func (r *RPC) setSession(s *rpcSession) {
	r.mu.Lock()
	r.sess = s
	r.mu.Unlock()
}

func (r *RPC) ready() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sess != nil
}

func (r *RPC) pendingCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.pending)
}
