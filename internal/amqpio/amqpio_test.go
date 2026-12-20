package amqpio

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/mrt3d-sim/api/internal/auth"
	"github.com/mrt3d-sim/api/internal/auth/authtest"
	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/events"
	"github.com/mrt3d-sim/api/internal/state"
)

func testURL(t *testing.T) string {
	t.Helper()
	u := os.Getenv("API_TEST_AMQP_URL")
	if u == "" {
		if os.Getenv("API_REQUIRE_INFRA") == "1" {
			t.Fatal("API_TEST_AMQP_URL is required (API_REQUIRE_INFRA=1)")
		}
		t.Skip("API_TEST_AMQP_URL not set")
	}
	return u
}

func uniqueExchange(t *testing.T) string {
	t.Helper()
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return "mrt3d.events.test." + hex.EncodeToString(b[:])
}

type line struct {
	key string
	raw []byte
}

func fixtureLines(t *testing.T) []line {
	t.Helper()
	f, err := os.Open("../../testdata/mini.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var out []line
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		raw := append([]byte(nil), sc.Bytes()...)
		ev, err := events.Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, line{key: string(ev.Kind), raw: raw})
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

type harness struct {
	conn     *Conn
	exchange string
	store    *state.Store
	pub      *amqp.Channel
	ready    chan string
	queue    string
}

// start dials, runs the consumer into a fresh store and waits until its queue is bound.
func start(t *testing.T) *harness {
	t.Helper()
	url := testURL(t)
	ctx, cancel := context.WithCancel(context.Background())
	c := Dial(ctx, url, nil)
	ready := make(chan string, 8)
	h := &harness{conn: c, exchange: uniqueExchange(t), store: state.NewStore(), ready: ready}
	done := make(chan error, 1)
	go func() {
		done <- consume(ctx, c, h.exchange, simKeys, decodeInto(func(ev events.Event) { h.store.Apply(ev) }), func(q string) { ready <- q })
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		if ch, _, err := c.Channel(context.Background()); err == nil {
			_ = ch.ExchangeDelete(h.exchange, false, false)
		}
		_ = c.Close()
	})
	select {
	case h.queue = <-ready:
	case <-time.After(10 * time.Second):
		t.Fatal("consumer not ready")
	}
	pub, _, err := c.Channel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	h.pub = pub
	return h
}

func (h *harness) publish(t *testing.T, key string, body []byte) {
	t.Helper()
	err := h.pub.PublishWithContext(context.Background(), h.exchange, key, false, false,
		amqp.Publishing{ContentType: "application/json", Body: body})
	if err != nil {
		t.Fatal(err)
	}
}

func (h *harness) waitSeq(t *testing.T, seq int64) contracts.Snapshot {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cur, ok := h.store.Current(); ok && cur.Seq == seq {
			return cur
		}
		time.Sleep(20 * time.Millisecond)
	}
	cur, ok := h.store.Current()
	t.Fatalf("seq %d not reached; cached=%v seq=%d", seq, ok, cur.Seq)
	return cur
}

func TestConsumeEventsIntoStore(t *testing.T) {
	h := start(t)
	lines := fixtureLines(t)
	for _, l := range lines {
		h.publish(t, l.key, l.raw)
	}
	last, err := events.Decode(lines[len(lines)-1].raw)
	if err != nil || last.Snapshot == nil {
		t.Fatalf("last fixture line must be a snapshot: %v", err)
	}
	got := h.waitSeq(t, last.Seq)
	if !state.Equal(got, state.Normalize(*last.Snapshot)) {
		t.Fatalf("cached state differs from fixture end state")
	}
}

func TestConsumeSkipsGarbage(t *testing.T) {
	h := start(t)
	lines := fixtureLines(t)
	h.publish(t, "snapshot", lines[0].raw)
	h.waitSeq(t, 0)
	h.publish(t, "delta", []byte("not json"))
	h.publish(t, "delta", []byte(`{"type":"other"}`))
	h.publish(t, lines[1].key, lines[1].raw)
	h.waitSeq(t, 1)
}

// TestUserEvents (API-16): an account event refuses older tokens within a second, a malformed one
// is skipped, and the simulation stream on the same connection goes on.
func TestUserEvents(t *testing.T) {
	h := start(t)
	v := signer.Verifier()
	exchange := uniqueExchange(t)
	ctx, cancel := context.WithCancel(context.Background())
	ready, done := make(chan string, 8), make(chan error, 1)
	go func() {
		done <- consume(ctx, h.conn, exchange, userKeys, v.ApplyEvent, func(q string) { ready <- q })
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		if ch, _, err := h.conn.Channel(context.Background()); err == nil {
			_ = ch.ExchangeDelete(exchange, false, false)
		}
	})
	select {
	case <-ready:
	case <-time.After(10 * time.Second):
		t.Fatal("consumer not ready")
	}
	publish := func(key, body string) {
		t.Helper()
		if err := h.pub.PublishWithContext(ctx, exchange, key, false, false, amqp.Publishing{Body: []byte(body)}); err != nil {
			t.Fatal(err)
		}
	}
	old := signer.Sign(4, "sim.control")
	if _, err := v.Verify(old); err != nil {
		t.Fatal(err)
	}
	publish("user.disabled", "not json")
	publish("user.roles_changed", `{"type":"user.roles_changed","user_id":"`+authtest.UserID+`","security_version":5}`)
	deadline := time.Now().Add(time.Second)
	for {
		_, err := v.Verify(old)
		if errors.Is(err, auth.ErrStale) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("old token after the event: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := v.Verify(signer.Sign(5, "sim.control")); err != nil {
		t.Fatalf("new token: %v", err)
	}
	h.publish(t, "snapshot", fixtureLines(t)[0].raw)
	h.waitSeq(t, 0)
}

func TestHealthyFlag(t *testing.T) {
	url := testURL(t)
	c := Dial(context.Background(), url, nil)
	waitHealthy(t, c, true, 5*time.Second)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if c.Healthy() {
		t.Fatal("Healthy() true after Close")
	}
	if _, _, err := c.Channel(context.Background()); err == nil {
		t.Fatal("Channel after Close must fail")
	}
}

func TestDialUnreachableNeverFails(t *testing.T) {
	c := Dial(context.Background(), "amqp://127.0.0.1:1/", nil)
	defer func() { _ = c.Close() }()
	if c.Healthy() {
		t.Fatal("must not be healthy")
	}
	if _, _, err := c.Channel(context.Background()); err != ErrDisconnected {
		t.Fatalf("want ErrDisconnected, got %v", err)
	}
}

func waitHealthy(t *testing.T, c *Conn, want bool, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if c.Healthy() == want {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("Healthy() never became %v within %v", want, d)
}

func TestReconnectAfterBrokerRestart(t *testing.T) {
	container := os.Getenv("API_TEST_BROKER_RESTART")
	if container == "" {
		t.Skip("API_TEST_BROKER_RESTART not set")
	}
	if container == "1" { // the old switch; docker would take it as the start of an id
		t.Fatal("API_TEST_BROKER_RESTART names the container of API_TEST_AMQP_URL")
	}
	h := start(t)
	lines := fixtureLines(t)

	out, err := exec.Command("docker", "restart", container).CombinedOutput()
	if err != nil {
		t.Fatalf("restart: %v\n%s", err, out)
	}
	waitHealthy(t, h.conn, true, 30*time.Second)

	select {
	case h.queue = <-h.ready:
	case <-time.After(30 * time.Second):
		t.Fatal("consumer did not resume after restart")
	}
	pub, _, err := h.conn.Channel(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	h.pub = pub
	h.publish(t, "snapshot", lines[0].raw)
	h.waitSeq(t, 0)
	// Deltas published after the restart apply on top of the post-restart snapshot.
	h.publish(t, lines[1].key, lines[1].raw)
	h.waitSeq(t, 1)
}

func TestResubscribeAfterQueueDeleted(t *testing.T) {
	h := start(t)
	lines := fixtureLines(t)
	h.publish(t, "snapshot", lines[0].raw)
	h.waitSeq(t, 0)

	ch, _, err := h.conn.Channel(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDelete(h.queue, false, false, false); err != nil {
		t.Fatal(err)
	}
	select {
	case h.queue = <-h.ready:
	case <-time.After(10 * time.Second):
		t.Fatal("consumer did not resubscribe")
	}
	if !h.conn.Healthy() {
		t.Fatal("connection must stay up")
	}
	h.publish(t, "snapshot", lines[0].raw)
	h.publish(t, lines[1].key, lines[1].raw)
	h.waitSeq(t, 1)
}

func TestRedactEncodedSecret(t *testing.T) {
	c := &Conn{url: "amqp://svc:s3%40k%2Fz@broker.example:5672/"}
	for _, text := range []string{
		"dial amqp://svc:s3%40k%2Fz@broker.example:5672/ failed",
		"login with s3@k/z refused",
		"login with s3%40k%2Fz refused",
	} {
		got := c.redact(errors.New(text))
		for _, leak := range []string{"s3@k/z", "s3%40k%2Fz", "svc:"} {
			if strings.Contains(got, leak) {
				t.Errorf("redact(%q) = %q leaks %q", text, got, leak)
			}
		}
	}
}
