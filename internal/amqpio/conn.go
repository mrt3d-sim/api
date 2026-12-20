// Package amqpio connects the api to RabbitMQ: a self-healing connection, the simulator event
// consumer and the command request-reply client.
package amqpio

import (
	"context"
	"errors"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// ErrDisconnected is returned while no broker connection is up.
var ErrDisconnected = errors.New("amqpio: broker disconnected")

const (
	minBackoff  = 500 * time.Millisecond
	maxBackoff  = 5 * time.Second
	dialTimeout = 3 * time.Second
	heartbeat   = 10 * time.Second
	closeWait   = 2 * time.Second
)

// Conn keeps one broker connection up in the background and re-dials with backoff after a loss.
// Each Channel call opens a dedicated channel, so concurrent users never share one.
type Conn struct {
	url      string
	log      *slog.Logger
	min, max time.Duration

	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}

	mu      sync.Mutex
	cur     *amqp.Connection
	gen     uint64
	changed chan struct{} // closed and replaced on every connect and disconnect
}

// Dial starts connecting to rawURL in the background and returns at once; it never fails.
// ctx ends the background loop like Close does.
func Dial(ctx context.Context, rawURL string, log *slog.Logger) *Conn {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	c := &Conn{
		url: rawURL, log: log, min: minBackoff, max: maxBackoff,
		stop: make(chan struct{}), done: make(chan struct{}), changed: make(chan struct{}),
	}
	go func() {
		select {
		case <-ctx.Done():
			c.stopOnce.Do(func() { close(c.stop) })
		case <-c.done:
		}
	}()
	go c.loop()
	return c
}

// Healthy reports whether a broker connection is currently up.
func (c *Conn) Healthy() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur != nil && !c.cur.IsClosed()
}

// Channel opens a new dedicated channel on the current connection and returns it with the
// connection generation (it increments on every reconnect). The caller owns the channel and
// should close it. ErrDisconnected is returned while the broker is down or after Close.
func (c *Conn) Channel(ctx context.Context) (*amqp.Channel, uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	c.mu.Lock()
	conn, gen := c.cur, c.gen
	c.mu.Unlock()
	if conn == nil {
		return nil, 0, ErrDisconnected
	}
	ch, err := conn.Channel()
	if err != nil {
		return nil, 0, errors.Join(ErrDisconnected, err)
	}
	return ch, gen, nil
}

// Close stops reconnecting and closes the connection. It is safe to call more than once.
func (c *Conn) Close() error {
	c.stopOnce.Do(func() { close(c.stop) })
	<-c.done
	return nil
}

// await blocks until a connection newer than after is up and returns its generation.
func (c *Conn) await(ctx context.Context, after uint64) (uint64, error) {
	for {
		c.mu.Lock()
		up, gen, changed := c.cur != nil, c.gen, c.changed
		c.mu.Unlock()
		if up && gen != after {
			return gen, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-c.stop:
			return 0, ErrDisconnected
		case <-changed:
		}
	}
}

func (c *Conn) loop() {
	defer close(c.done)
	delay := c.min
	connected := false
	for {
		conn, err := amqp.DialConfig(c.url, amqp.Config{
			Heartbeat: heartbeat,
			Locale:    "en_US",
			Dial:      amqp.DefaultDial(dialTimeout),
		})
		if err != nil {
			c.log.Warn("broker unreachable, reconnecting", "retry_in", delay.String(), "err", c.redact(err))
			if !c.sleep(delay) {
				return
			}
			delay = min(2*delay, c.max)
			continue
		}
		delay = c.min
		closed := conn.NotifyClose(make(chan *amqp.Error, 1))
		c.set(conn)
		if connected {
			c.log.Info("broker reconnected")
		} else {
			c.log.Info("broker connected")
		}
		connected = true

		select {
		case <-c.stop:
			c.set(nil)
			_ = conn.CloseDeadline(time.Now().Add(closeWait))
			return
		case reason := <-closed:
			c.set(nil)
			c.log.Warn("broker connection lost, reconnecting", "err", reason)
		}
		if !c.sleep(c.min) {
			return
		}
	}
}

func (c *Conn) sleep(d time.Duration) bool {
	select {
	case <-c.stop:
		return false
	case <-time.After(d):
		return true
	}
}

func (c *Conn) set(conn *amqp.Connection) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cur = conn
	if conn != nil {
		c.gen++
	}
	close(c.changed)
	c.changed = make(chan struct{})
}

// redact strips the broker URL (and thus any userinfo) from an error text before logging.
func (c *Conn) redact(err error) string {
	msg := err.Error()
	u, perr := url.Parse(c.url)
	if perr != nil || u.Host == "" {
		return "dial failed"
	}
	if u.User != nil {
		info := u.User.String()
		parts := []string{info}
		if _, rest, ok := strings.Cut(info, ":"); ok && rest != "" {
			parts = append(parts, rest)
			if dec, err := url.PathUnescape(rest); err == nil {
				parts = append(parts, dec)
			}
		}
		for _, p := range parts {
			msg = strings.ReplaceAll(msg, p, "xxxxx")
		}
	}
	return msg
}
