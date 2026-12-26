package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/mrt3d-sim/api/internal/auth/authtest"
	"github.com/mrt3d-sim/api/internal/config"
	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/contracttest"
	"github.com/mrt3d-sim/api/internal/events"
	"github.com/mrt3d-sim/api/internal/httpapi"
	"github.com/mrt3d-sim/api/internal/refdata"
	"github.com/mrt3d-sim/api/internal/state"
)

const testOrigin = "http://localhost:5173"

var signer = authtest.New()

// loadConfig lets the system choose the port, so that no other process can take it first; portLog tells it.
func loadConfig(t *testing.T, args []string, env map[string]string) config.Config {
	t.Helper()
	cfg, err := config.Load(args, func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	cfg.Port = 0
	return cfg
}

// portLog returns a logger that keeps only the port of the line "api listening".
func portLog() (*slog.Logger, <-chan int64) {
	port := make(chan int64, 1)
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == "port" {
				port <- a.Value.Int64()
			}
			return a
		},
	})), port
}

type instance struct {
	base   string
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// start runs the api until the test ends and waits until it listens.
func start(t *testing.T, cfg config.Config) *instance {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	in := &instance{cancel: cancel, done: make(chan struct{})}
	log, port := portLog()
	go func() {
		defer close(in.done)
		in.err = run(ctx, cfg, log)
	}()
	t.Cleanup(func() { in.stop(t) })
	select {
	case p := <-port:
		in.base = fmt.Sprintf("http://127.0.0.1:%d", p)
	case <-in.done:
		t.Fatalf("run exited early: %v", in.err)
	case <-time.After(10 * time.Second):
		t.Fatal("api did not start")
	}
	return in
}

func (in *instance) stop(t *testing.T) {
	t.Helper()
	in.cancel()
	select {
	case <-in.done:
		if in.err != nil {
			t.Errorf("run: %v", in.err)
		}
	case <-time.After(10 * time.Second):
		t.Error("run did not return after cancel")
	}
}

func (in *instance) do(t *testing.T, method, path, body string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, in.base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, b
}

func (in *instance) readyz(t *testing.T) (int, contracts.Readiness) {
	t.Helper()
	code, b := in.do(t, http.MethodGet, "/readyz", "")
	var r contracts.Readiness
	if err := json.Unmarshal(b, &r); err != nil {
		t.Fatalf("readyz body %s: %v", b, err)
	}
	return code, r
}

func (in *instance) dial(t *testing.T) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(in.base, "http")+"/api/v1/stream",
		&websocket.DialOptions{HTTPHeader: http.Header{"Origin": {testOrigin}}})
	if err != nil {
		t.Fatal(err)
	}
	conn.SetReadLimit(4 << 20)
	t.Cleanup(func() { _ = conn.CloseNow() })
	return conn
}

func readEvent(t *testing.T, conn *websocket.Conn) events.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ev, err := events.Decode(data)
	if err != nil {
		t.Fatalf("decode %s: %v", data, err)
	}
	return ev
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestReplayModeEndToEnd(t *testing.T) {
	fixture := filepath.Join(contracttest.ContractsDir(t), "fixtures", "bhi-weekday-am-peak.ndjson")
	in := start(t, loadConfig(t, []string{"--replay", fixture, "--replay-speed", "200"}, nil))

	waitFor(t, "readyz 200", func() bool {
		code, _ := in.readyz(t)
		return code == http.StatusOK
	})
	code, r := in.readyz(t)
	if code != http.StatusOK || r.Checks.Postgres != contracts.ReadinessCheckSkipped ||
		r.Checks.Rabbitmq != contracts.ReadinessCheckSkipped || r.Checks.Snapshot != contracts.ReadinessCheckOk {
		t.Fatalf("readyz = %d %+v", code, r)
	}

	conn := in.dial(t)
	first := readEvent(t, conn)
	if first.Kind != events.KindSnapshot {
		t.Fatalf("first message kind = %s", first.Kind)
	}
	prev := first.Seq
	for i := 0; i < 20; i++ {
		ev := readEvent(t, conn)
		if ev.Kind == events.KindDelta && ev.Seq <= prev || ev.Seq < prev {
			t.Fatalf("message %d: %s seq %d after %d", i+2, ev.Kind, ev.Seq, prev)
		}
		prev = ev.Seq
	}

	code, b := in.do(t, http.MethodGet, "/api/v1/state?history=true", "")
	var snap contracts.Snapshot
	if err := json.Unmarshal(b, &snap); err != nil || code != http.StatusOK || snap.History == nil || len(snap.History.Platforms[0].OccupancyPct) != 441 {
		t.Fatalf("state with history = %d %s", code, b)
	}

	code, b = in.do(t, http.MethodPost, "/api/v1/control/reset",
		`{"seed":42,"day_type":"weekday","time":"06:55:00","multiplier":1}`)
	var eb contracts.ErrorBody
	if err := json.Unmarshal(b, &eb); err != nil || code != http.StatusConflict || eb.Reason != contracts.ReasonKeyReplayMode {
		t.Fatalf("reset = %d %s", code, b)
	}

	code, b = in.do(t, http.MethodGet, "/api/v1/stations/BHI/timetable?day_type=weekday", "")
	if code != http.StatusOK {
		t.Fatalf("timetable = %d %s", code, b)
	}
	var tt contracts.Timetable
	if err := json.Unmarshal(b, &tt); err != nil {
		t.Fatalf("timetable body %s: %v", b, err)
	}
	n := len(tt.Departures)
	if n != 142 {
		t.Fatalf("weekday departures = %d, want 142", n)
	}
}

func lastSeq(t *testing.T, path string) int64 {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.Split(bytes.TrimSpace(b), []byte("\n"))
	ev, err := events.Decode(lines[len(lines)-1])
	if err != nil {
		t.Fatal(err)
	}
	return ev.Seq
}

func TestReplayKeepsServingAfterEOF(t *testing.T) {
	const fixture = "../../testdata/mini.ndjson"
	want := lastSeq(t, fixture)
	in := start(t, loadConfig(t, []string{"--replay", fixture, "--replay-speed", "0"}, nil))

	var snap contracts.Snapshot
	waitFor(t, "state at last seq", func() bool {
		code, b := in.do(t, http.MethodGet, "/api/v1/state", "")
		return code == http.StatusOK && json.Unmarshal(b, &snap) == nil && snap.Seq == want
	})
	time.Sleep(200 * time.Millisecond)

	code, r := in.readyz(t)
	if code != http.StatusOK || r.Status != contracts.Ready {
		t.Fatalf("readyz after EOF = %d %+v", code, r)
	}

	first := in.dial(t)
	if ev := readEvent(t, first); ev.Kind != events.KindSnapshot || ev.Seq != want {
		t.Fatalf("first client got %s seq %d", ev.Kind, ev.Seq)
	}
	type result struct {
		data []byte
		err  error
	}
	got := make(chan result, 1)
	go func() {
		_, data, err := first.Read(context.Background())
		got <- result{data, err}
	}()
	select {
	case res := <-got:
		t.Fatalf("first client after EOF: unexpected message %s / err %v", res.data, res.err)
	case <-time.After(500 * time.Millisecond):
	}

	second := in.dial(t)
	if ev := readEvent(t, second); ev.Kind != events.KindSnapshot || ev.Seq != want {
		t.Fatalf("new client got %s seq %d", ev.Kind, ev.Seq)
	}

	// Shutdown must also end hijacked WebSocket connections.
	in.cancel()
	select {
	case res := <-got:
		if res.err == nil {
			t.Fatalf("first client got %s instead of closure", res.data)
		}
	case <-time.After(7 * time.Second):
		t.Fatal("WebSocket client still open after shutdown")
	}
}

func TestRunRejectsMissingFixture(t *testing.T) {
	cfg := loadConfig(t, []string{"--replay", filepath.Join(t.TempDir(), "missing.ndjson")}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := run(ctx, cfg, slog.New(slog.DiscardHandler))
	if err == nil || !strings.Contains(err.Error(), "missing.ndjson") {
		t.Fatalf("run = %v, want fixture error", err)
	}
}

type logSink struct {
	mu   sync.Mutex
	msgs []string
}

func (s *logSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.msgs = append(s.msgs, string(p))
	return len(p), nil
}

func (s *logSink) count(sub string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, m := range s.msgs {
		if strings.Contains(m, sub) {
			n++
		}
	}
	return n
}

func miniEvents(t *testing.T) []events.Event {
	t.Helper()
	b, err := os.ReadFile("../../testdata/mini.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	var out []events.Event
	for _, l := range bytes.Split(bytes.TrimSpace(b), []byte("\n")) {
		ev, err := events.Decode(l)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, ev)
	}
	return out
}

func TestGapWarning(t *testing.T) {
	const gapMsg = "no snapshot within 5s after seq gap"
	now := time.Date(2026, 11, 20, 7, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	store := state.NewStore(state.WithClock(clock))
	sink := &logSink{}
	w := newGapWatch(store, slog.New(slog.NewTextHandler(sink, nil)), clock)
	evs := miniEvents(t)
	var snap, d1, d3 events.Event
	for _, ev := range evs {
		switch {
		case ev.Kind == events.KindSnapshot && snap.Raw == nil:
			snap = ev
		case ev.Kind == events.KindDelta && ev.Seq == 1:
			d1 = ev
		case ev.Kind == events.KindDelta && ev.Seq == 3:
			d3 = ev
		}
	}

	steps := []struct {
		name    string
		advance time.Duration
		apply   []events.Event
		want    int
	}{
		{"startup is not a gap", 6 * time.Second, nil, 0},
		{"snapshot then gap", 0, []events.Event{snap, d1, d3}, 0},
		{"gap under 5s", 4 * time.Second, nil, 0},
		{"gap over 5s", 2 * time.Second, nil, 1},
		{"logged once", 10 * time.Second, nil, 1},
		{"recovery then second gap", 0, []events.Event{snap, d1, d3}, 1},
		{"second gap over 5s", 6 * time.Second, nil, 2},
	}
	for _, s := range steps {
		now = now.Add(s.advance)
		for _, ev := range s.apply {
			store.Apply(ev)
		}
		w.check()
		if got := sink.count(gapMsg); got != s.want {
			t.Fatalf("%s: %d warnings, want %d (logs %v)", s.name, got, s.want, sink.msgs)
		}
	}
}

func infraEnv(t *testing.T, key string) string {
	t.Helper()
	v := os.Getenv(key)
	if v == "" {
		if os.Getenv("API_REQUIRE_INFRA") == "1" {
			t.Fatalf("%s is required (API_REQUIRE_INFRA=1)", key)
		}
		t.Skipf("%s not set", key)
	}
	return v
}

func randomSuffix(t *testing.T) string {
	t.Helper()
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b[:])
}

// isolatedDSN creates a fresh schema and returns dsn with that schema as search_path.
func isolatedDSN(t *testing.T, dsn string) string {
	t.Helper()
	ctx := context.Background()
	schema := "t_" + randomSuffix(t)
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		_ = admin.Close(context.Background())
	})
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return u.String()
}

func TestLiveModeReadyz(t *testing.T) {
	dsn := infraEnv(t, "API_TEST_POSTGRES_DSN")
	amqpURL := infraEnv(t, "API_TEST_AMQP_URL")
	suffix := randomSuffix(t)
	exchange, queue := "mrt3d.events.test."+suffix, "mrt3d.commands.test."+suffix

	pubConn, err := amqp.Dial(amqpURL)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := pubConn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	// Publishing to an exchange that the api has not declared yet closes the channel (504 on the next publish).
	for _, name := range []string{exchange, userEventsExchange} {
		if err := pub.ExchangeDeclare(name, "topic", true, false, false, false, nil); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_, _ = pub.QueueDelete(queue, false, false, false)
		_ = pub.ExchangeDelete(exchange, false, false)
		_ = pubConn.Close()
	})

	cfg := loadConfig(t, nil, map[string]string{
		"POSTGRES_DSN": isolatedDSN(t, dsn), "AMQP_URL": amqpURL,
		"EVENTS_EXCHANGE": exchange, "COMMAND_QUEUE": queue,
		"AUTH_ISSUER": authtest.Issuer, "AUTH_JWKS_URL": signer.JWKSURL,
	})
	in := start(t, cfg)

	waitFor(t, "rabbitmq ok", func() bool {
		_, r := in.readyz(t)
		return r.Checks.Rabbitmq == contracts.ReadinessCheckOk
	})
	code, r := in.readyz(t)
	if code != http.StatusServiceUnavailable || r.Status != contracts.NotReady ||
		r.Checks.Snapshot != contracts.ReadinessCheckFail || r.Checks.Postgres != contracts.ReadinessCheckOk {
		t.Fatalf("readyz before snapshot = %d %+v", code, r)
	}

	var snap []byte
	for _, ev := range miniEvents(t) {
		if ev.Kind == events.KindSnapshot {
			snap = ev.Raw
			break
		}
	}
	// The consumer queue may not be bound yet; publish until the api reports ready.
	waitFor(t, "readyz 200 after snapshot", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		err := pub.PublishWithContext(ctx, exchange, "snapshot", false, false,
			amqp.Publishing{ContentType: "application/json", Body: snap})
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		code, _ := in.readyz(t)
		return code == http.StatusOK
	})
	code, r = in.readyz(t)
	if code != http.StatusOK || r.Checks.Postgres != contracts.ReadinessCheckOk ||
		r.Checks.Rabbitmq != contracts.ReadinessCheckOk || r.Checks.Snapshot != contracts.ReadinessCheckOk {
		t.Fatalf("readyz after snapshot = %d %+v", code, r)
	}
	// Nobody answers the command queue: a token that counts gets 504, a stale one 401.
	token := signer.Sign(4, "sim.control")
	pause := func() (int, contracts.ReasonKey) {
		req, err := http.NewRequest(http.MethodPost, in.base+"/api/v1/control/pause", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var eb contracts.ErrorBody
		if err := json.NewDecoder(resp.Body).Decode(&eb); err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, eb.Reason
	}
	if code, reason := pause(); code != http.StatusGatewayTimeout {
		t.Fatalf("pause = %d %s, want 504", code, reason)
	}
	waitFor(t, "token_stale after user.disabled", func() bool {
		err := pub.PublishWithContext(context.Background(), userEventsExchange, "user.disabled", false, false,
			amqp.Publishing{Body: fmt.Appendf(nil, `{"user_id":%q,"security_version":5}`, authtest.UserID)})
		if err != nil {
			t.Fatal(err)
		}
		_, reason := pause()
		return reason == contracts.ReasonKeyTokenStale
	})
}

// slowControl acks every command, later than a request body may take.
type slowControl struct{ sent atomic.Int64 }

func (s *slowControl) Send(ctx context.Context, _ contracts.Command) (contracts.CommandAck, error) {
	s.sent.Add(1)
	select {
	case <-ctx.Done():
		return contracts.CommandAck{}, ctx.Err()
	case <-time.After(readTimeout + time.Second):
		return contracts.CommandAck{}, nil
	}
}

// TestSlowClients (API-07): a client that sends one byte of its body and waits loses the connection after
// readTimeout, with or without a token; an idle connection, a slow simulator and the stream are not affected.
func TestSlowClients(t *testing.T) {
	store := state.NewStore()
	store.Apply(miniEvents(t)[0])
	seed, err := refdata.LoadSeed()
	if err != nil {
		t.Fatal(err)
	}
	ctrl := &slowControl{}
	router, err := httpapi.NewRouter(httpapi.Deps{
		Store: store, Repo: refdata.NewMemory(seed), Control: ctrl, Auth: signer.Verifier(), AllowedOrigins: []string{testOrigin},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	log, port := portLog()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, 0, router, nil, log) }()
	var addr string
	select {
	case p := <-port:
		addr = fmt.Sprintf("127.0.0.1:%d", p)
	case err := <-done:
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})

	dial := func(t *testing.T) (net.Conn, *bufio.Reader) {
		t.Helper()
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		_ = conn.SetDeadline(time.Now().Add(2*readTimeout + 5*time.Second))
		return conn, bufio.NewReader(conn)
	}
	send := func(t *testing.T, conn net.Conn, r *bufio.Reader, request string) (int, string) {
		t.Helper()
		if _, err := io.WriteString(conn, request); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(r, nil)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, string(body)
	}
	const host = " HTTP/1.1\r\nHost: api.test\r\n"
	token := "Authorization: Bearer " + signer.Sign(1, "sim.control") + "\r\n"
	const oneByte = "Content-Type: application/json\r\nContent-Length: 17\r\n\r\n{"

	for _, tc := range []struct {
		name, request string
		code          int
		body          string
	}{
		{"control with a token", "POST /api/v1/control/speed" + host + token + oneByte, 400, `"reason":"timeout"`},
		{"control without a token", "POST /api/v1/control/speed" + host + oneByte, 401, "unauthenticated"},
		{"public endpoint", "GET /healthz" + host + oneByte, 200, "ok"},
		{"unknown route", "POST /nope" + host + oneByte, 404, "not_found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			conn, r := dial(t)
			start := time.Now()
			code, body := send(t, conn, r, tc.request)
			if code != tc.code || !strings.Contains(body, tc.body) {
				t.Errorf("%d %s, want %d with %s", code, body, tc.code, tc.body)
			}
			if _, err := r.ReadByte(); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
				t.Errorf("connection still open: %v", err)
			}
			if d := time.Since(start); d > readTimeout+3*time.Second {
				t.Errorf("closed after %v", d)
			}
			if n := ctrl.sent.Load(); n > 1 { // the one of "slow simulator"
				t.Errorf("%d commands sent", n)
			}
		})
	}
	t.Run("slow simulator", func(t *testing.T) {
		t.Parallel()
		conn, r := dial(t)
		if code, body := send(t, conn, r, "POST /api/v1/control/speed"+host+token+oneByte+`"multiplier":5}`+" "); code != 200 {
			t.Fatalf("%d %s", code, body)
		}
	})
	t.Run("idle connection", func(t *testing.T) {
		t.Parallel()
		conn, r := dial(t)
		for i := range 2 {
			if code, body := send(t, conn, r, "GET /healthz"+host+"\r\n"); code != 200 {
				t.Fatalf("request %d: %d %s", i, code, body)
			}
			if i == 0 {
				time.Sleep(readTimeout + time.Second)
			}
		}
	})
	t.Run("stream", func(t *testing.T) {
		t.Parallel()
		conn := (&instance{base: "http://" + addr}).dial(t)
		readEvent(t, conn)
		ctx, cancel := context.WithTimeout(context.Background(), readTimeout+time.Second)
		defer cancel()
		if _, _, err := conn.Read(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("stream ended: %v", err)
		}
	})
}
