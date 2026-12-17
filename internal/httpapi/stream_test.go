package httpapi_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/contracttest"
	"github.com/mrt3d-sim/api/internal/events"
	"github.com/mrt3d-sim/api/internal/replay"
	"github.com/mrt3d-sim/api/internal/state"
)

func streamServer(t *testing.T, e env) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(newRouter(t, e))
	t.Cleanup(srv.Close)
	return srv
}

func dial(t *testing.T, srv *httptest.Server, origin string) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	opts := &websocket.DialOptions{}
	if origin != "" {
		opts.HTTPHeader = http.Header{"Origin": []string{origin}}
	}
	conn, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/api/v1/stream", opts)
	if conn != nil {
		conn.SetReadLimit(4 << 20)
		t.Cleanup(func() { _ = conn.CloseNow() })
	}
	return conn, resp, err
}

func mustDial(t *testing.T, srv *httptest.Server) *websocket.Conn {
	t.Helper()
	conn, _, err := dial(t, srv, "")
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

func readEvent(t *testing.T, conn *websocket.Conn, timeout time.Duration) (events.Event, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	typ, data, err := conn.Read(ctx)
	if err != nil {
		return events.Event{}, err
	}
	if typ != websocket.MessageText {
		t.Fatalf("message type %v, want text", typ)
	}
	return events.Decode(data)
}

func mustRead(t *testing.T, conn *websocket.Conn, kind events.Kind, seq int64) events.Event {
	t.Helper()
	ev, err := readEvent(t, conn, 5*time.Second)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if ev.Kind != kind || ev.Seq != seq {
		t.Fatalf("got %s %d, want %s %d", ev.Kind, ev.Seq, kind, seq)
	}
	if kind == events.KindSnapshot {
		contracttest.Validate(t, "Snapshot", ev.Raw)
	} else {
		contracttest.Validate(t, "Delta", ev.Raw)
	}
	return ev
}

func wantClosed(t *testing.T, conn *websocket.Conn) error {
	t.Helper()
	ev, err := readEvent(t, conn, 5*time.Second)
	if err == nil {
		t.Fatalf("got %s %d, want connection closed", ev.Kind, ev.Seq)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("connection still open")
	}
	return err
}

func TestStreamSnapshotThenDeltas(t *testing.T) {
	evs := miniEvents(t)
	store := storeWith(t, 3)
	srv := streamServer(t, env{store: store})
	start := time.Now()
	conn := mustDial(t, srv)
	mustRead(t, conn, events.KindSnapshot, 2)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("first snapshot after %v, want within 1s", d)
	}
	for _, ev := range evs[3:5] {
		store.Apply(ev)
	}
	mustRead(t, conn, events.KindDelta, 3)
	mustRead(t, conn, events.KindDelta, 4)
}

func TestStreamHoldsUntilSnapshot(t *testing.T) {
	evs := miniEvents(t)
	store := state.NewStore()
	srv := streamServer(t, env{store: store})
	conn := mustDial(t, srv)
	if out := store.Apply(evs[1]); out != state.Dropped {
		t.Fatalf("delta without snapshot: %v", out)
	}
	store.Apply(evs[0])
	mustRead(t, conn, events.KindSnapshot, 0)
	store.Apply(evs[1])
	mustRead(t, conn, events.KindDelta, 1)
}

type replica struct {
	snap contracts.Snapshot
	has  bool
}

func (r *replica) apply(t *testing.T, ev events.Event) {
	t.Helper()
	switch ev.Kind {
	case events.KindSnapshot:
		r.snap, r.has = state.Normalize(*ev.Snapshot), true
	case events.KindDelta:
		if !r.has {
			t.Fatal("delta before snapshot")
		}
		if ev.Seq <= r.snap.Seq {
			return
		}
		if ev.Seq != r.snap.Seq+1 {
			t.Fatalf("gap: %d after %d", ev.Seq, r.snap.Seq)
		}
		r.snap = state.ApplyDelta(r.snap, *ev.Delta)
	}
}

func follow(t *testing.T, conn *websocket.Conn, r *replica, until int64) {
	t.Helper()
	for !r.has || r.snap.Seq < until {
		ev, err := readEvent(t, conn, 5*time.Second)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		r.apply(t, ev)
	}
}

func TestStreamLateJoinerEqualsAlwaysOn(t *testing.T) {
	evs := miniEvents(t)
	tests := []struct {
		name string
		join int
	}{
		{"join after deltas", 3},
		{"join after rebuild delta", 6},
		{"join after rebuild snapshot", 7},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := state.NewStore()
			srv := streamServer(t, env{store: store})
			a := mustDial(t, srv)
			for _, ev := range evs[:tc.join] {
				store.Apply(ev)
			}
			b := mustDial(t, srv)
			var ra, rb replica
			follow(t, b, &rb, 0)
			for _, ev := range evs[tc.join:] {
				store.Apply(ev)
			}
			follow(t, a, &ra, 6)
			follow(t, b, &rb, 6)
			if !state.Equal(ra.snap, rb.snap) {
				t.Fatalf("late joiner differs:\nA %+v\nB %+v", ra.snap, rb.snap)
			}
			cur, _ := store.Current()
			if !state.Equal(ra.snap, cur) {
				t.Fatalf("client differs from store:\nA %+v\nstore %+v", ra.snap, cur)
			}
		})
	}
}

type seqItem struct {
	kind events.Kind
	seq  int64
}

func fixtureBounds(t *testing.T, path string) (time.Duration, int64) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4<<20)
	var first, last time.Time
	var maxSeq int64
	for sc.Scan() {
		ev, err := events.Decode(sc.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		at := ev.Delta
		var ts time.Time
		if at != nil {
			ts = at.EmittedAt
		} else {
			ts = ev.Snapshot.EmittedAt
		}
		if first.IsZero() {
			first = ts
		}
		last = ts
		maxSeq = max(maxSeq, ev.Seq)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return last.Sub(first), maxSeq
}

func TestStreamFanOut10(t *testing.T) {
	const clients = 10
	loadSeconds := 3.0
	if v := os.Getenv("API_LOAD_SECONDS"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f <= 0 {
			t.Fatalf("API_LOAD_SECONDS=%q", v)
		}
		loadSeconds = f
	}
	path := filepath.Join(contracttest.ContractsDir(t), "fixtures", "bhi-weekday-am-peak.ndjson")
	dur, lastSeq := fixtureBounds(t, path)
	speed := dur.Seconds() / loadSeconds

	store := state.NewStore()
	srv := streamServer(t, env{store: store})
	got := make([][]seqItem, clients)
	errs := make([]error, clients)
	var wg sync.WaitGroup
	for i := range clients {
		conn := mustDial(t, srv)
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(loadSeconds*float64(time.Second))*3+30*time.Second)
			defer cancel()
			for {
				_, data, err := conn.Read(ctx)
				if err != nil {
					errs[i] = err
					return
				}
				ev, err := events.Decode(data)
				if err != nil {
					errs[i] = err
					return
				}
				got[i] = append(got[i], seqItem{ev.Kind, ev.Seq})
				if ev.Seq >= lastSeq {
					return
				}
			}
		}()
	}

	start := time.Now()
	if err := replay.Run(context.Background(), replay.Options{Path: path, Speed: speed}, func(ev events.Event) { store.Apply(ev) }); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	t.Logf("replayed %v of fixture in %v at speed %.0f; %d messages per client", dur, time.Since(start), speed, len(got[0]))

	for i := range clients {
		if errs[i] != nil {
			t.Fatalf("client %d: %v after %d messages", i, errs[i], len(got[i]))
		}
	}
	ref := got[0]
	if len(ref) == 0 || ref[0].kind != events.KindSnapshot {
		t.Fatalf("first message %v, want snapshot", ref[:min(1, len(ref))])
	}
	prev := ref[0].seq
	for j, it := range ref[1:] {
		switch it.kind {
		case events.KindDelta:
			if it.seq != prev+1 {
				t.Fatalf("message %d: delta %d after %d", j+1, it.seq, prev)
			}
		case events.KindSnapshot:
			if it.seq != prev {
				t.Fatalf("message %d: snapshot %d after %d", j+1, it.seq, prev)
			}
		}
		prev = it.seq
	}
	if prev != lastSeq {
		t.Fatalf("last seq %d, want %d", prev, lastSeq)
	}
	for i := 1; i < clients; i++ {
		if !reflect.DeepEqual(got[i], ref) {
			t.Fatalf("client %d received %d messages, client 0 %d; sequences differ", i, len(got[i]), len(ref))
		}
	}
}

func TestStreamRejectsUnlistedOrigin(t *testing.T) {
	srv := streamServer(t, env{store: storeWith(t, 1)})
	tests := []struct {
		name   string
		origin string
		ok     bool
	}{
		{"unlisted", "http://evil.example", false},
		{"listed", "http://localhost:5173", true},
		{"no origin", "", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conn, resp, err := dial(t, srv, tc.origin)
			if !tc.ok {
				if err == nil {
					t.Fatal("handshake succeeded")
				}
				if resp == nil || resp.StatusCode != http.StatusForbidden {
					t.Fatalf("response %v, want 403", resp)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			mustRead(t, conn, events.KindSnapshot, 0)
		})
	}
}

func TestStreamHoldTimeout(t *testing.T) {
	srv := streamServer(t, env{store: state.NewStore(), hold: 200 * time.Millisecond})
	conn := mustDial(t, srv)
	start := time.Now()
	err := wantClosed(t, conn)
	if websocket.CloseStatus(err) != websocket.StatusTryAgainLater {
		t.Fatalf("close status %v, want 1013: %v", websocket.CloseStatus(err), err)
	}
	var ce websocket.CloseError
	if !errors.As(err, &ce) || ce.Reason != string(contracts.ReasonKeyStateUnavailable) {
		t.Fatalf("close reason %q, want state_unavailable", ce.Reason)
	}
	if d := time.Since(start); d < 150*time.Millisecond {
		t.Fatalf("closed after %v, before the hold timeout", d)
	}
}

func TestStreamRebuildSnapshotForwarded(t *testing.T) {
	store := storeWith(t, 2)
	srv := streamServer(t, env{store: store})
	conn := mustDial(t, srv)
	mustRead(t, conn, events.KindSnapshot, 1)
	store.MarkRebuild(1)
	if out := store.Apply(equalSnapshot(t, store, 1)); out != state.Forwarded {
		t.Fatalf("outcome %v, want forwarded", out)
	}
	mustRead(t, conn, events.KindSnapshot, 1)
}

func TestStreamClosedOnRestart(t *testing.T) {
	evs := miniEvents(t)
	store := storeWith(t, len(evs))
	srv := streamServer(t, env{store: store})
	conn := mustDial(t, srv)
	mustRead(t, conn, events.KindSnapshot, 6)
	if out := store.Apply(evs[0]); out != state.Restarted {
		t.Fatalf("outcome %v, want restarted", out)
	}
	_ = wantClosed(t, conn)
	again := mustDial(t, srv)
	mustRead(t, again, events.KindSnapshot, 0)
}

func TestStreamClosedOnGap(t *testing.T) {
	evs := miniEvents(t)
	store := storeWith(t, 2)
	srv := streamServer(t, env{store: store})
	conn := mustDial(t, srv)
	mustRead(t, conn, events.KindSnapshot, 1)
	if out := store.Apply(evs[4]); out != state.Gap {
		t.Fatalf("outcome %v, want gap", out)
	}
	_ = wantClosed(t, conn)
}

func rawClock(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var msg struct {
		Clock map[string]any `json:"clock"`
	}
	if err := json.Unmarshal(raw, &msg); err != nil {
		t.Fatal(err)
	}
	return msg.Clock
}

// TestClockModePassesThrough (decision 111): clock.mode reaches REST state, stream snapshots and
// stream deltas as the producer sent it, and stays absent when the producer omits it.
func TestClockModePassesThrough(t *testing.T) {
	evs := miniEvents(t)
	for _, mode := range []string{"", "realtime", "simulated", "recording"} {
		t.Run("mode="+mode, func(t *testing.T) {
			withMode := func(ev events.Event, seq int64) events.Event {
				var msg map[string]any
				if err := json.Unmarshal(ev.Raw, &msg); err != nil {
					t.Fatal(err)
				}
				clock := map[string]any{"day_type": "weekday", "multiplier": 1, "paused": false, "seed": 42}
				if mode != "" {
					clock["mode"] = mode
				}
				msg["clock"], msg["seq"] = clock, seq
				raw, err := json.Marshal(msg)
				if err != nil {
					t.Fatal(err)
				}
				out, err := events.Decode(raw)
				if err != nil {
					t.Fatal(err)
				}
				return out
			}
			check := func(where string, raw []byte) {
				t.Helper()
				clock := rawClock(t, raw)
				if clock == nil {
					t.Fatalf("%s: no clock", where)
				}
				got, present := clock["mode"]
				if present != (mode != "") || present && got != mode {
					t.Fatalf("%s: mode %v (present %v), want %q", where, got, present, mode)
				}
			}

			store := state.NewStore()
			store.Apply(withMode(evs[0], 0))
			e := env{store: store}
			h := newRouter(t, e)
			conn := mustDial(t, streamServer(t, e))
			check("stream snapshot", mustRead(t, conn, events.KindSnapshot, 0).Raw)

			if out := store.Apply(withMode(evs[2], 1)); out != state.Applied {
				t.Fatalf("outcome %v, want applied", out)
			}
			check("stream delta", mustRead(t, conn, events.KindDelta, 1).Raw)

			code, body := do(t, h, http.MethodGet, "/api/v1/state", "")
			okBody(t, code, body, http.StatusOK, "Snapshot", nil)
			check("rest state", body)
		})
	}
}
