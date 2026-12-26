package replay_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mrt3d-sim/api/internal/contracttest"
	"github.com/mrt3d-sim/api/internal/events"
	"github.com/mrt3d-sim/api/internal/replay"
	"github.com/mrt3d-sim/api/internal/state"
)

const mini = "../../testdata/mini.ndjson"

func emittedAt(t *testing.T, ev events.Event) time.Time {
	t.Helper()
	if ev.Snapshot != nil {
		return ev.Snapshot.EmittedAt
	}
	return ev.Delta.EmittedAt
}

func TestReplayPacing(t *testing.T) {
	var got []events.Event
	var sleeps []time.Duration
	opts := replay.Options{Path: mini, Speed: 2, Sleep: func(_ context.Context, d time.Duration) error {
		sleeps = append(sleeps, d)
		return nil
	}}
	if err := replay.Run(context.Background(), opts, func(ev events.Event) { got = append(got, ev) }); err != nil {
		t.Fatal(err)
	}
	var want []time.Duration
	for i := 1; i < len(got); i++ {
		if gap := emittedAt(t, got[i]).Sub(emittedAt(t, got[i-1])); gap > 0 {
			want = append(want, gap/2)
		}
	}
	if len(want) == 0 || len(sleeps) != len(want) {
		t.Fatalf("sleeps = %v, want %v", sleeps, want)
	}
	for i := range want {
		if sleeps[i] != want[i] {
			t.Fatalf("sleep %d = %v, want %v", i, sleeps[i], want[i])
		}
	}
}

func TestReplayNoWaitWhenSpeedZero(t *testing.T) {
	opts := replay.Options{Path: mini, Speed: 0, Sleep: func(context.Context, time.Duration) error {
		t.Fatal("sleep called")
		return nil
	}}
	if err := replay.Run(context.Background(), opts, func(events.Event) {}); err != nil {
		t.Fatal(err)
	}
}

func TestReplayStopsAtEOF(t *testing.T) {
	store := state.NewStore()
	sub, unsub := store.Subscribe(64)
	defer unsub()
	var outcomes []state.Outcome
	opts := replay.Options{Path: mini, Speed: 0}
	err := replay.Run(context.Background(), opts, func(ev events.Event) {
		outcomes = append(outcomes, store.Apply(ev))
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(outcomes) == 0 {
		t.Fatal("no events applied")
	}
	for _, o := range outcomes {
		if o == state.Restarted || o == state.Gap {
			t.Fatalf("unexpected outcome %v in %v", o, outcomes)
		}
	}
	var last int64 = -1
	n := 0
drain:
	for {
		select {
		case m := <-sub.C:
			if m.Seq < last || (m.Kind == events.KindDelta && m.Seq <= last) {
				t.Fatalf("seq not increasing: %d after %d", m.Seq, last)
			}
			last = m.Seq
			n++
		default:
			break drain
		}
	}
	if n == 0 {
		t.Fatal("subscriber saw nothing")
	}
	cur, ok := store.Current()
	if !ok || cur.Seq != last {
		t.Fatalf("Current() = %v, %v; last seq %d", cur.Seq, ok, last)
	}
	select {
	case <-sub.Done:
		t.Fatal("subscription closed at EOF")
	default:
	}
}

func TestReplayHistoryBesideRecording(t *testing.T) {
	recording, err := os.ReadFile(mini)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, history, from, err string }{
		{"none", "", "", ""},
		{"beside it", `{"from":"05:10:00","platforms":[],"stops":[],"incidents":[]}`, "05:10:00", ""},
		{"broken", `{"from":`, "", "replay history"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "x.ndjson")
			err := os.WriteFile(path, recording, 0o600)
			if tc.history != "" {
				err = errors.Join(err, os.WriteFile(strings.TrimSuffix(path, ".ndjson")+".history.json", []byte(tc.history), 0o600))
			}
			if err != nil {
				t.Fatal(err)
			}
			var from []string
			err = replay.Run(context.Background(), replay.Options{Path: path}, func(ev events.Event) {
				if ev.Snapshot != nil && ev.Snapshot.History != nil {
					from = append(from, ev.Snapshot.History.From)
				}
			})
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("err = %v, want it to name the %s", err, tc.err)
				}
				return
			}
			if err != nil || strings.Join(from, " ") != tc.from {
				t.Fatalf("histories from %v (err %v), want %q on the first snapshot only", from, err, tc.from)
			}
		})
	}
}

func TestReplayRejectsBadLine(t *testing.T) {
	data, err := os.ReadFile(mini)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	lines[2] = `{"type":"bogus"}`
	path := filepath.Join(t.TempDir(), "bad.ndjson")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	applied := 0
	err = replay.Run(context.Background(), replay.Options{Path: path}, func(events.Event) { applied++ })
	if err == nil || !strings.Contains(err.Error(), "line 3") {
		t.Fatalf("err = %v, want line 3", err)
	}
	if applied != 0 {
		t.Fatalf("applied %d events", applied)
	}
}

func TestReplayCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	opts := replay.Options{Path: mini, Speed: 1, Sleep: func(ctx context.Context, _ time.Duration) error {
		cancel()
		return ctx.Err()
	}}
	if err := replay.Run(ctx, opts, func(events.Event) {}); err != nil {
		t.Fatalf("err = %v, want nil", err)
	}
}

func TestReplayPLAT06(t *testing.T) {
	path := filepath.Join(contracttest.ContractsDir(t), "fixtures", "bhi-weekday-am-peak.ndjson")
	store := state.NewStore()
	n := 0
	err := replay.Run(context.Background(), replay.Options{Path: path, Speed: 0}, func(ev events.Event) {
		store.Apply(ev)
		n++
	})
	if err != nil {
		t.Fatal(err)
	}
	cur, ok := store.Current()
	if !ok {
		t.Fatal("no current state")
	}
	if n != 3963 || cur.Seq != 3302 || cur.SimTime != "07:50:00" {
		t.Fatalf("n=%d seq=%d sim_time=%q", n, cur.Seq, cur.SimTime)
	}
}
