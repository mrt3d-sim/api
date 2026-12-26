package state_test

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/events"
	"github.com/mrt3d-sim/api/internal/state"
)

var t0 = time.Date(2026, 11, 20, 1, 0, 0, 0, time.UTC)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func encode(t testing.TB, v any) events.Event {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	ev, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func snapEv(t testing.TB, seq int64, mod func(s *contracts.Snapshot)) events.Event {
	t.Helper()
	s := baseSnapshot()
	s.Seq = seq
	if mod != nil {
		mod(&s)
	}
	return encode(t, s)
}

func deltaEv(t testing.TB, seq int64, mod func(d *contracts.Delta)) events.Event {
	t.Helper()
	d := baseDelta()
	d.Seq = seq
	if mod != nil {
		mod(&d)
	}
	return encode(t, d)
}

// appliedSnapEv returns a snapshot event equal to base seq 10 with the given delta applied.
func appliedSnapEv(t testing.TB, delta events.Event) events.Event {
	t.Helper()
	b := baseSnapshot()
	s := state.ApplyDelta(b, *delta.Delta)
	s.EmittedAt = s.EmittedAt.Add(150 * time.Millisecond)
	return encode(t, s)
}

func drain(sub *state.Subscription) []string {
	var out []string
	for {
		select {
		case m := <-sub.C:
			out = append(out, fmt.Sprintf("%s:%d", m.Kind, m.Seq))
		default:
			return out
		}
	}
}

func isDone(sub *state.Subscription) bool {
	select {
	case <-sub.Done:
		return true
	default:
		return false
	}
}

type step struct {
	ev   *events.Event
	mark int64
	want state.Outcome
}

func evStep(ev events.Event, want state.Outcome) step { return step{ev: &ev, want: want} }
func markStep(seq int64) step                         { return step{mark: seq} }

func runSteps(t *testing.T, st *state.Store, steps []step) {
	t.Helper()
	for i, s := range steps {
		if s.ev == nil {
			st.MarkRebuild(s.mark)
			continue
		}
		if got := st.Apply(*s.ev); got != s.want {
			t.Fatalf("step %d (%s seq %d): outcome %s, want %s", i, s.ev.Kind, s.ev.Seq, got, s.want)
		}
	}
}

func TestStoreRules(t *testing.T) {
	tests := []struct {
		name      string
		steps     func(t *testing.T) []step
		wantMsgs  []string
		wantDone  bool
		wantSeq   int64
		wantState bool
		wantSince bool
	}{
		{
			name:      "first snapshot initializes",
			steps:     func(t *testing.T) []step { return []step{evStep(snapEv(t, 10, nil), state.Initialized)} },
			wantMsgs:  []string{"snapshot:10"},
			wantSeq:   10,
			wantState: true,
		},
		{
			name: "delta without state is dropped",
			steps: func(t *testing.T) []step {
				return []step{evStep(deltaEv(t, 11, nil), state.Dropped)}
			},
			wantSince: true,
		},
		{
			name: "contiguous delta applied and forwarded",
			steps: func(t *testing.T) []step {
				return []step{evStep(snapEv(t, 10, nil), state.Initialized), evStep(deltaEv(t, 11, nil), state.Applied)}
			},
			wantMsgs:  []string{"snapshot:10", "delta:11"},
			wantSeq:   11,
			wantState: true,
		},
		{
			name: "old or duplicate delta dropped",
			steps: func(t *testing.T) []step {
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(deltaEv(t, 10, nil), state.Dropped),
					evStep(deltaEv(t, 9, nil), state.Dropped),
				}
			},
			wantMsgs:  []string{"snapshot:10"},
			wantSeq:   10,
			wantState: true,
		},
		{
			name: "gap clears cache and closes subscribers",
			steps: func(t *testing.T) []step {
				return []step{evStep(snapEv(t, 10, nil), state.Initialized), evStep(deltaEv(t, 12, nil), state.Gap)}
			},
			wantMsgs:  []string{"snapshot:10"},
			wantDone:  true,
			wantSince: true,
		},
		{
			name: "deltas after gap dropped until snapshot",
			steps: func(t *testing.T) []step {
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(deltaEv(t, 12, nil), state.Gap),
					evStep(deltaEv(t, 13, nil), state.Dropped),
				}
			},
			wantMsgs:  []string{"snapshot:10"},
			wantDone:  true,
			wantSince: true,
		},
		{
			name: "equal periodic snapshot replaces silently",
			steps: func(t *testing.T) []step {
				d := deltaEv(t, 11, nil)
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(d, state.Applied),
					evStep(appliedSnapEv(t, d), state.Replaced),
				}
			},
			wantMsgs:  []string{"snapshot:10", "delta:11"},
			wantSeq:   11,
			wantState: true,
		},
		{
			name: "differing snapshot forwarded",
			steps: func(t *testing.T) []step {
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(snapEv(t, 10, func(s *contracts.Snapshot) { s.Trains = s.Trains[:1] }), state.Forwarded),
					evStep(snapEv(t, 15, nil), state.Forwarded),
				}
			},
			wantMsgs:  []string{"snapshot:10", "snapshot:10", "snapshot:15"},
			wantSeq:   15,
			wantState: true,
		},
		{
			name: "lower snapshot seq means restart",
			steps: func(t *testing.T) []step {
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(snapEv(t, 0, nil), state.Restarted),
				}
			},
			wantMsgs:  []string{"snapshot:10"},
			wantDone:  true,
			wantSeq:   0,
			wantState: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clk := &fakeClock{now: t0}
			st := state.NewStore(state.WithClock(clk.Now))
			sub, cancel := st.Subscribe(16)
			defer cancel()
			if st.Available() || !st.UnavailableSince().Equal(t0) {
				t.Fatalf("startup: available %v since %v", st.Available(), st.UnavailableSince())
			}
			clk.Advance(time.Minute)
			runSteps(t, st, tc.steps(t))
			if got := drain(sub); !reflect.DeepEqual(got, tc.wantMsgs) {
				t.Fatalf("messages %v, want %v", got, tc.wantMsgs)
			}
			if got := isDone(sub); got != tc.wantDone {
				t.Fatalf("done %v, want %v", got, tc.wantDone)
			}
			cur, ok := st.Current()
			if ok != tc.wantState || st.Available() != tc.wantState {
				t.Fatalf("Current ok %v Available %v, want %v", ok, st.Available(), tc.wantState)
			}
			if ok && cur.Seq != tc.wantSeq {
				t.Fatalf("seq %d, want %d", cur.Seq, tc.wantSeq)
			}
			since := st.UnavailableSince()
			switch {
			case tc.wantState && !since.IsZero():
				t.Fatalf("UnavailableSince %v while available", since)
			case tc.wantSince && tc.wantDone && !since.Equal(t0.Add(time.Minute)):
				t.Fatalf("UnavailableSince %v, want gap time", since)
			case tc.wantSince && !tc.wantDone && !since.Equal(t0):
				t.Fatalf("UnavailableSince %v, want creation time", since)
			}
		})
	}
}

func TestStoreRecoversAfterGap(t *testing.T) {
	clk := &fakeClock{now: t0}
	st := state.NewStore(state.WithClock(clk.Now))
	runSteps(t, st, []step{evStep(snapEv(t, 10, nil), state.Initialized), evStep(deltaEv(t, 12, nil), state.Gap)})
	sub, cancel := st.Subscribe(4)
	defer cancel()
	if got := drain(sub); len(got) != 0 {
		t.Fatalf("held subscriber got %v before snapshot", got)
	}
	runSteps(t, st, []step{evStep(deltaEv(t, 13, nil), state.Dropped), evStep(snapEv(t, 15, nil), state.Initialized)})
	if !st.Available() || !st.UnavailableSince().IsZero() {
		t.Fatal("store not available after snapshot")
	}
	runSteps(t, st, []step{evStep(deltaEv(t, 16, nil), state.Applied)})
	if got := drain(sub); !reflect.DeepEqual(got, []string{"snapshot:15", "delta:16"}) {
		t.Fatalf("messages %v", got)
	}
}

func TestRebuildSnapshotAlwaysForwarded(t *testing.T) {
	tests := []struct {
		name     string
		steps    func(t *testing.T) []step
		wantMsgs []string
	}{
		{
			name: "mark before equal snapshot",
			steps: func(t *testing.T) []step {
				d := deltaEv(t, 11, nil)
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(d, state.Applied),
					markStep(11),
					evStep(appliedSnapEv(t, d), state.Forwarded),
				}
			},
			wantMsgs: []string{"snapshot:10", "delta:11", "snapshot:11"},
		},
		{
			name: "late mark after equal snapshot replaced",
			steps: func(t *testing.T) []step {
				d := deltaEv(t, 11, nil)
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(d, state.Applied),
					evStep(appliedSnapEv(t, d), state.Replaced),
					markStep(11),
					markStep(11),
				}
			},
			wantMsgs: []string{"snapshot:10", "delta:11", "snapshot:11"},
		},
		{
			name: "late mark after deltas following the rebuild snapshot",
			steps: func(t *testing.T) []step {
				d := deltaEv(t, 11, nil)
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(d, state.Applied),
					evStep(appliedSnapEv(t, d), state.Replaced),
					evStep(deltaEv(t, 12, nil), state.Applied),
					markStep(11),
				}
			},
			wantMsgs: []string{"snapshot:10", "delta:11", "delta:12", "snapshot:12"},
		},
		{
			name: "late mark for already forwarded snapshot is ignored",
			steps: func(t *testing.T) []step {
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(snapEv(t, 11, nil), state.Forwarded),
					markStep(11),
				}
			},
			wantMsgs: []string{"snapshot:10", "snapshot:11"},
		},
		{
			name: "delta changing day_type marks rebuild",
			steps: func(t *testing.T) []step {
				d := deltaEv(t, 11, func(d *contracts.Delta) {
					d.Clock = &contracts.Clock{DayType: contracts.WeekendHoliday, Multiplier: 1, Seed: 42}
				})
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(d, state.Applied),
					evStep(appliedSnapEv(t, d), state.Forwarded),
				}
			},
			wantMsgs: []string{"snapshot:10", "delta:11", "snapshot:11"},
		},
		{
			name: "delta changing seed marks rebuild",
			steps: func(t *testing.T) []step {
				d := deltaEv(t, 11, func(d *contracts.Delta) {
					d.Clock = &contracts.Clock{DayType: contracts.Weekday, Multiplier: 1, Seed: 43}
				})
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(d, state.Applied),
					evStep(appliedSnapEv(t, d), state.Forwarded),
				}
			},
			wantMsgs: []string{"snapshot:10", "delta:11", "snapshot:11"},
		},
		{
			name: "delta with earlier sim_time marks rebuild",
			steps: func(t *testing.T) []step {
				d := deltaEv(t, 11, func(d *contracts.Delta) { d.SimTime = "06:00:00" })
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(d, state.Applied),
					evStep(appliedSnapEv(t, d), state.Forwarded),
				}
			},
			wantMsgs: []string{"snapshot:10", "delta:11", "snapshot:11"},
		},
		{
			name: "delta more than a second ahead marks rebuild",
			steps: func(t *testing.T) []step {
				before := snapEv(t, 10, func(s *contracts.Snapshot) { s.SimTime = "07:20:07" })
				d := deltaEv(t, 11, func(d *contracts.Delta) { d.SimTime = "07:21:30" })
				after := state.ApplyDelta(*before.Snapshot, *d.Delta)
				return []step{
					evStep(before, state.Initialized),
					evStep(d, state.Applied),
					evStep(encode(t, after), state.Forwarded),
				}
			},
			wantMsgs: []string{"snapshot:10", "delta:11", "snapshot:11"},
		},
		{
			name: "midnight rollover marks rebuild",
			steps: func(t *testing.T) []step {
				before := snapEv(t, 10, func(s *contracts.Snapshot) { s.SimTime = "23:59:59" })
				d := deltaEv(t, 11, func(d *contracts.Delta) { d.SimTime = "00:00:00" })
				after := state.ApplyDelta(*before.Snapshot, *d.Delta)
				return []step{
					evStep(before, state.Initialized),
					evStep(d, state.Applied),
					evStep(encode(t, after), state.Forwarded),
				}
			},
			wantMsgs: []string{"snapshot:10", "delta:11", "snapshot:11"},
		},
		{
			name: "delta with unchanged clock is not a rebuild",
			steps: func(t *testing.T) []step {
				d := deltaEv(t, 11, func(d *contracts.Delta) {
					d.Clock = &contracts.Clock{DayType: contracts.Weekday, Multiplier: 10, Seed: 42}
				})
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(d, state.Applied),
					evStep(appliedSnapEv(t, d), state.Replaced),
				}
			},
			wantMsgs: []string{"snapshot:10", "delta:11"},
		},
		{
			name: "plain equal periodic snapshot not sent",
			steps: func(t *testing.T) []step {
				d := deltaEv(t, 11, nil)
				return []step{
					evStep(snapEv(t, 10, nil), state.Initialized),
					evStep(d, state.Applied),
					evStep(appliedSnapEv(t, d), state.Replaced),
				}
			},
			wantMsgs: []string{"snapshot:10", "delta:11"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := state.NewStore()
			sub, cancel := st.Subscribe(16)
			defer cancel()
			runSteps(t, st, tc.steps(t))
			if got := drain(sub); !reflect.DeepEqual(got, tc.wantMsgs) {
				t.Fatalf("messages %v, want %v", got, tc.wantMsgs)
			}
			if isDone(sub) {
				t.Fatal("subscriber closed")
			}
		})
	}
}

func loadMini(t *testing.T) []events.Event {
	t.Helper()
	f, err := os.Open(filepath.Join("..", "..", "testdata", "mini.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var out []events.Event
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		ev, err := events.Decode(sc.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, ev)
	}
	return out
}

func reconstruct(t *testing.T, sub *state.Subscription) (contracts.Snapshot, []string) {
	t.Helper()
	var s contracts.Snapshot
	var kinds []string
	for {
		select {
		case m := <-sub.C:
			kinds = append(kinds, fmt.Sprintf("%s:%d", m.Kind, m.Seq))
			ev, err := events.Decode(m.Data)
			if err != nil {
				t.Fatal(err)
			}
			if ev.Kind != m.Kind || ev.Seq != m.Seq {
				t.Fatalf("message header %s:%d does not match payload %s:%d", m.Kind, m.Seq, ev.Kind, ev.Seq)
			}
			if ev.Kind == events.KindSnapshot {
				s = *ev.Snapshot
			} else if ev.Seq > s.Seq {
				s = state.ApplyDelta(s, *ev.Delta)
			}
		default:
			return s, kinds
		}
	}
}

func TestSubscribeOrdering(t *testing.T) {
	evs := loadMini(t)
	wantOutcomes := []state.Outcome{state.Initialized, state.Applied, state.Applied, state.Applied, state.Applied, state.Applied, state.Forwarded, state.Applied, state.Replaced}
	if len(evs) != len(wantOutcomes) {
		t.Fatalf("mini fixture has %d events", len(evs))
	}
	st := state.NewStore()
	a, cancelA := st.Subscribe(64)
	defer cancelA()
	var b *state.Subscription
	for i, ev := range evs {
		if i == 4 {
			var cancelB func()
			b, cancelB = st.Subscribe(64)
			defer cancelB()
		}
		if got := st.Apply(ev); got != wantOutcomes[i] {
			t.Fatalf("event %d seq %d: %s, want %s", i, ev.Seq, got, wantOutcomes[i])
		}
	}
	sa, ka := reconstruct(t, a)
	sb, kb := reconstruct(t, b)
	if kb[0] != "snapshot:3" {
		t.Fatalf("B first message %s, want snapshot:3 (all %v)", kb[0], kb)
	}
	if ka[0] != "snapshot:0" {
		t.Fatalf("A first message %s", ka[0])
	}
	cur, _ := st.Current()
	if !state.Equal(sa, sb) || !state.Equal(sa, cur) {
		t.Fatalf("reconstructed states differ\nA %+v\nB %+v\ncur %+v", sa, sb, cur)
	}
}

func TestSlowSubscriberDropped(t *testing.T) {
	st := state.NewStore()
	st.Apply(snapEv(t, 10, nil))
	slow, cancelSlow := st.Subscribe(1)
	defer cancelSlow()
	fast, cancelFast := st.Subscribe(8)
	defer cancelFast()
	st.Apply(deltaEv(t, 11, nil))
	if !isDone(slow) {
		t.Fatal("slow subscriber not closed")
	}
	if isDone(fast) {
		t.Fatal("fast subscriber closed")
	}
	st.Apply(deltaEv(t, 12, nil))
	if got := drain(fast); !reflect.DeepEqual(got, []string{"snapshot:10", "delta:11", "delta:12"}) {
		t.Fatalf("fast messages %v", got)
	}
}

func TestUnsubscribe(t *testing.T) {
	st := state.NewStore()
	sub, cancel := st.Subscribe(4)
	cancel()
	cancel()
	if !isDone(sub) {
		t.Fatal("Done not closed")
	}
	st.Apply(snapEv(t, 10, nil))
	if got := drain(sub); len(got) != 0 {
		t.Fatalf("unsubscribed client got %v", got)
	}
}

func TestOnAppliedHook(t *testing.T) {
	st := state.NewStore()
	var got []string
	st.OnApplied(func(ev events.Event) { got = append(got, fmt.Sprintf("%s:%d", ev.Kind, ev.Seq)) })
	st.Apply(deltaEv(t, 5, nil))
	st.Apply(snapEv(t, 10, nil))
	st.Apply(deltaEv(t, 11, nil))
	st.Apply(deltaEv(t, 11, nil))
	st.Apply(snapEv(t, 11, nil))
	st.Apply(deltaEv(t, 13, nil))
	st.Apply(snapEv(t, 20, nil))
	st.Apply(snapEv(t, 1, nil))
	want := []string{"snapshot:10", "delta:11", "snapshot:11", "snapshot:20", "snapshot:1"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("hook saw %v, want %v", got, want)
	}
}

func TestStoreConcurrentApplySubscribe(t *testing.T) {
	const deltas = 1000
	st := state.NewStore()
	st.Apply(snapEv(t, 0, nil))
	subs := make([]*state.Subscription, 10)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range subs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			time.Sleep(time.Duration(i) * 200 * time.Microsecond)
			sub, cancel := st.Subscribe(deltas + 8)
			t.Cleanup(cancel)
			subs[i] = sub
		}(i)
	}
	close(start)
	for seq := int64(1); seq <= deltas; seq++ {
		ev := deltaEv(t, seq, func(d *contracts.Delta) {
			d.Trains = &[]contracts.Train{{Id: "TS-01", Track: 1, State: "approaching", ScheduledDeparture: "07:01:00", PositionM: float32(seq)}}
		})
		if got := st.Apply(ev); got != state.Applied {
			t.Fatalf("seq %d: %s", seq, got)
		}
	}
	wg.Wait()
	for i, sub := range subs {
		if isDone(sub) {
			t.Fatalf("subscriber %d closed", i)
		}
		first := <-sub.C
		if first.Kind != events.KindSnapshot {
			t.Fatalf("subscriber %d first message %s", i, first.Kind)
		}
		next := first.Seq + 1
		for {
			select {
			case m := <-sub.C:
				if m.Kind != events.KindDelta || m.Seq != next {
					t.Fatalf("subscriber %d: got %s:%d, want delta:%d", i, m.Kind, m.Seq, next)
				}
				next++
				continue
			default:
			}
			break
		}
		if next != deltas+1 {
			t.Fatalf("subscriber %d ended at %d", i, next-1)
		}
	}
}
