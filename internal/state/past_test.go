package state_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/contracttest"
	"github.com/mrt3d-sim/api/internal/events"
	"github.com/mrt3d-sim/api/internal/replay"
	"github.com/mrt3d-sim/api/internal/state"
)

func readHistory(t testing.TB, path string) *contracts.History {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var h contracts.History
	if err := json.Unmarshal(raw, &h); err != nil {
		t.Fatal(err)
	}
	return &h
}

func historyOf(t testing.TB, st *state.Store) *contracts.History {
	t.Helper()
	snap, _ := st.CurrentWithHistory()
	if cur, _ := st.Current(); cur.History != nil {
		t.Fatal("the plain state carries the history")
	}
	return snap.History
}

// Ten minutes of the recording, counted on second by second from what the simulator wrote beside it,
// give what the simulator itself says ten minutes later. testdata: simulator --record x.ndjson
// --seed 42 --day-type weekday --start 07:04:45 --until 07:04:50 --fast
func TestAPI18_CountedHistoryIsTheSimulators(t *testing.T) {
	st := state.NewStore()
	const end = "07:04:45"
	fixture := filepath.Join(contracttest.ContractsDir(t), "fixtures", "bhi-weekday-am-peak.ndjson")
	err := replay.Run(context.Background(), replay.Options{Path: fixture}, func(ev events.Event) {
		if cur, _ := st.Current(); cur.SimTime < end {
			st.Apply(ev)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	got, want := historyOf(t, st), readHistory(t, filepath.Join("testdata", "weekday-070445.history.json"))
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("counted to %s\n got %s\nwant %s", end, contracttest.JSON(t, got), contracttest.JSON(t, want))
	}
}

// A visitor of the whole recording gets what the recording holds, and not one byte of its history.
func TestAPI18_StreamDoesNotGrow(t *testing.T) {
	st := state.NewStore()
	sub, stop := st.Subscribe(4000)
	defer stop()
	first, deltas := 0, 0
	fixture := filepath.Join(contracttest.ContractsDir(t), "fixtures", "bhi-weekday-am-peak.ndjson")
	if err := replay.Run(context.Background(), replay.Options{Path: fixture}, func(ev events.Event) {
		st.Apply(ev)
		switch {
		case ev.Kind == events.KindDelta:
			deltas += len(ev.Raw)
		case first == 0:
			first = len(ev.Raw)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if historyOf(t, st) == nil {
		t.Fatal("no history to keep off the stream")
	}
	got := 0
	for len(sub.C) > 0 {
		got += len((<-sub.C).Data)
	}
	if got != first+deltas || first > 2300 {
		t.Fatalf("a visitor gets %d B, want the first snapshot (%d B, at most 2300) and the deltas (%d B)", got, first, deltas)
	}
	t.Logf("first message %d B, then %d B of deltas in 55 minutes", first, deltas)
}

func TestAPI18_HistoryBelongsToItsRun(t *testing.T) {
	was := func(from contracts.SimTime, pct ...int) *contracts.History {
		return &contracts.History{
			From:      from,
			Platforms: []contracts.PlatformHistory{{Track: 1, OccupancyPct: pct}},
			Stops:     []contracts.Stop{},
			Incidents: []contracts.Incident{},
		}
	}
	at := func(time contracts.SimTime, h *contracts.History) func(*contracts.Snapshot) {
		return func(s *contracts.Snapshot) {
			s.SimTime, s.History = time, h
			s.Platforms = []contracts.Platform{{Track: 1, Occupancy: 0.4, CrowdLevel: contracts.Normal}}
		}
	}
	second := func(time contracts.SimTime, mod func(*contracts.Delta)) func(*contracts.Delta) {
		return func(d *contracts.Delta) {
			*d = contracts.Delta{Type: d.Type, Seq: d.Seq, StationId: d.StationId, SimTime: time, EmittedAt: d.EmittedAt}
			if mod != nil {
				mod(d)
			}
		}
	}
	outage := func(cleared *contracts.SimTime) *contracts.Incident {
		return &contracts.Incident{Id: "inc-1", Type: contracts.IncidentTypeFacilityOutOfService, StartedAt: "07:20:00", ClearedAt: cleared}
	}
	left := func(time contracts.SimTime) contracts.Stop {
		return contracts.Stop{TrainId: "TS-07", Track: 1, Scheduled: time, Arrived: time, Actual: &time}
	}
	first := func(t *testing.T) events.Event { return snapEv(t, 10, at("07:29:59", was("07:29:30", 5, 6))) }
	tests := []struct {
		name   string
		events func(t *testing.T) []events.Event
		want   *contracts.History
	}{
		{"as the simulator sends it", func(t *testing.T) []events.Event { return []events.Event{first(t)} }, was("07:29:30", 5, 6)},
		{"counted on the grid", func(t *testing.T) []events.Event {
			return []events.Event{first(t), deltaEv(t, 11, second("07:30:00", nil)), deltaEv(t, 12, second("07:30:01", nil))}
		}, was("07:29:30", 5, 6, 40)},
		{"a command in a second of the grid counts nothing twice", func(t *testing.T) []events.Event {
			return []events.Event{first(t), deltaEv(t, 11, second("07:30:00", nil)), deltaEv(t, 12, second("07:30:00", func(d *contracts.Delta) {
				d.Clock = &contracts.Clock{DayType: contracts.Weekday, Multiplier: 10, Seed: 42}
			}))}
		}, was("07:29:30", 5, 6, 40)},
		{"an incident that ends", func(t *testing.T) []events.Event {
			return []events.Event{first(t), deltaEv(t, 11, second("07:30:00", func(d *contracts.Delta) {
				d.Incidents = &[]contracts.Incident{*outage(nil), *outage(ptr("07:30:00"))}
			}))}
		}, func() *contracts.History {
			h := was("07:29:30", 5, 6, 40)
			h.Incidents = append(h.Incidents, *outage(ptr("07:30:00")))
			return h
		}()},
		{"a train that leaves", func(t *testing.T) []events.Event {
			h := was("07:29:30", 5, 6)
			h.Stops = []contracts.Stop{{TrainId: "TS-07", Track: 1, Scheduled: "07:30:01", Arrived: "07:23:01"}}
			return []events.Event{snapEv(t, 10, at("07:30:00", h)), deltaEv(t, 11, second("07:30:01", func(d *contracts.Delta) {
				d.Departures = &[]contracts.Departure{{TrainId: "TS-07", Track: 1, Scheduled: "07:30:01", Actual: "07:30:01"}}
			}))}
		}, func() *contracts.History {
			h := was("07:29:30", 5, 6)
			h.Stops = []contracts.Stop{{TrainId: "TS-07", Track: 1, Scheduled: "07:30:01", Arrived: "07:23:01", Actual: ptr("07:30:01")}}
			return h
		}()},
		{"a periodic snapshot without one", func(t *testing.T) []events.Event {
			return []events.Event{first(t), deltaEv(t, 11, second("07:30:00", nil)), snapEv(t, 11, at("07:30:00", nil))}
		}, was("07:29:30", 5, 6, 40)},
		{"a jump back", func(t *testing.T) []events.Event {
			return []events.Event{first(t), deltaEv(t, 11, second("06:00:00", nil))}
		}, nil},
		{"a jump forward", func(t *testing.T) []events.Event {
			return []events.Event{first(t), deltaEv(t, 11, second("07:35:00", nil))}
		}, nil},
		{"the snapshot after a jump", func(t *testing.T) []events.Event {
			return []events.Event{first(t), deltaEv(t, 11, second("07:35:00", nil)), snapEv(t, 11, at("07:35:00", was("07:34:45", 1, 2)))}
		}, was("07:34:45", 1, 2)},
		{"a gap", func(t *testing.T) []events.Event {
			return []events.Event{first(t), deltaEv(t, 12, second("07:30:01", nil))}
		}, nil},
		{"a simulator that started again", func(t *testing.T) []events.Event {
			return []events.Event{first(t), snapEv(t, 0, at("07:29:59", was("07:29:45", 9)))}
		}, was("07:29:45", 9)},
		{"an older simulator after it", func(t *testing.T) []events.Event {
			return []events.Event{first(t), snapEv(t, 0, at("07:29:59", nil))}
		}, nil},
		{"what is older than 110 minutes, over midnight", func(t *testing.T) []events.Event {
			h := was("22:20:00", 5, 6)
			h.Stops = []contracts.Stop{left("22:20:00"), left("22:20:15"), left("00:05:00")}
			h.Incidents = []contracts.Incident{*outage(ptr("22:20:00")), *outage(ptr("00:05:00"))}
			return []events.Event{snapEv(t, 10, at("00:10:14", h)), deltaEv(t, 11, second("00:10:15", nil))}
		}, func() *contracts.History {
			h := was("22:20:15", 6, 40)
			h.Stops = []contracts.Stop{left("22:20:15"), left("00:05:00")}
			h.Incidents = []contracts.Incident{*outage(ptr("00:05:00"))}
			return h
		}()},
		{"a simulator from before", func(t *testing.T) []events.Event {
			return []events.Event{snapEv(t, 10, at("07:29:59", nil)), deltaEv(t, 11, second("07:30:00", nil))}
		}, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := state.NewStore()
			for _, ev := range tc.events(t) {
				answer := historyOf(t, st) // a request may still be reading it
				before := string(contracttest.JSON(t, answer))
				st.Apply(ev)
				if after := string(contracttest.JSON(t, answer)); after != before {
					t.Fatalf("an answer already given changed from %s to %s", before, after)
				}
			}
			if got := historyOf(t, st); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("got %s, want %s", contracttest.JSON(t, got), contracttest.JSON(t, tc.want))
			}
		})
	}
}
