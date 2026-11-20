package state_test

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/contracttest"
	"github.com/mrt3d-sim/api/internal/events"
	"github.com/mrt3d-sim/api/internal/state"
)

func ptr[T any](v T) *T { return &v }

func baseSnapshot() contracts.Snapshot {
	return contracts.Snapshot{
		Type:      contracts.SnapshotTypeSnapshot,
		Seq:       10,
		StationId: "BHI",
		SimTime:   "07:00:00",
		EmittedAt: time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC),
		Clock:     contracts.Clock{DayType: contracts.Weekday, Multiplier: 1, Seed: 42},
		Trains: []contracts.Train{
			{Id: "TS-02", Track: 2, State: "approaching", ScheduledDeparture: "07:05:00"},
			{Id: "TS-01", Track: 1, State: "boarding", ScheduledDeparture: "07:01:00"},
		},
		Platforms: []contracts.Platform{
			{Track: 2, CrowdLevel: "normal"},
			{Track: 1, CrowdLevel: "normal"},
		},
		Facilities: []contracts.FacilityState{
			{Id: "ESC-P2", Status: "out_of_service", IncidentId: ptr("inc-1")},
			{Id: "ESC-C1", Status: "in_service"},
		},
		Alerts: []contracts.Alert{
			{Id: "alr-1", Key: "alert.facility_out_of_service", Params: map[string]string{"facility_id": "ESC-P2"}, RaisedAt: "06:59:00", Severity: "warning", Subject: contracts.AlertSubject{Id: "ESC-P2", Kind: "facility"}},
		},
		Incidents: []contracts.Incident{
			{Id: "inc-1", Type: "facility_out_of_service", StartedAt: "06:59:00", FacilityId: ptr("ESC-P2")},
		},
		RecentDepartures: []contracts.Departure{},
	}
}

func baseDelta() contracts.Delta {
	return contracts.Delta{
		Type:      contracts.DeltaTypeDelta,
		Seq:       11,
		StationId: "BHI",
		SimTime:   "07:00:01",
		EmittedAt: time.Date(2026, 11, 20, 0, 0, 1, 0, time.UTC),
	}
}

func departures(from, n int) []contracts.Departure {
	out := make([]contracts.Departure, n)
	for i := range out {
		out[i] = contracts.Departure{TrainId: fmt.Sprintf("TS-%02d", (from+i)%16+1), Track: 1, Scheduled: fmt.Sprintf("06:%02d:00", from+i), Actual: fmt.Sprintf("06:%02d:00", from+i)}
	}
	return out
}

func TestApplyDelta(t *testing.T) {
	tests := []struct {
		name   string
		base   func() contracts.Snapshot
		delta  func(d *contracts.Delta)
		assert func(t *testing.T, got contracts.Snapshot)
	}{
		{
			name:  "header fields set",
			delta: func(d *contracts.Delta) {},
			assert: func(t *testing.T, got contracts.Snapshot) {
				if got.Seq != 11 || got.SimTime != "07:00:01" || !got.EmittedAt.Equal(time.Date(2026, 11, 20, 0, 0, 1, 0, time.UTC)) {
					t.Fatalf("header not applied: seq %d sim %s emitted %v", got.Seq, got.SimTime, got.EmittedAt)
				}
				if got.Type != contracts.SnapshotTypeSnapshot {
					t.Fatalf("type changed: %s", got.Type)
				}
			},
		},
		{
			name: "upsert replaces whole facility; absent incident_id clears it",
			delta: func(d *contracts.Delta) {
				d.Facilities = &[]contracts.FacilityState{{Id: "ESC-P2", Status: "in_service"}}
			},
			assert: func(t *testing.T, got contracts.Snapshot) {
				want := []contracts.FacilityState{{Id: "ESC-C1", Status: "in_service"}, {Id: "ESC-P2", Status: "in_service"}}
				if !reflect.DeepEqual(got.Facilities, want) {
					t.Fatalf("facilities = %+v", got.Facilities)
				}
			},
		},
		{
			name: "upsert inserts new train and replaces existing",
			delta: func(d *contracts.Delta) {
				d.Trains = &[]contracts.Train{{Id: "TS-03", Track: 1, State: "approaching", ScheduledDeparture: "07:10:00"}, {Id: "TS-01", Track: 1, State: "departing", ScheduledDeparture: "07:01:00"}}
			},
			assert: func(t *testing.T, got contracts.Snapshot) {
				if len(got.Trains) != 3 || got.Trains[0].Id != "TS-01" || got.Trains[0].State != "departing" || got.Trains[2].Id != "TS-03" {
					t.Fatalf("trains = %+v", got.Trains)
				}
			},
		},
		{
			name: "platform upsert by track",
			delta: func(d *contracts.Delta) {
				d.Platforms = &[]contracts.Platform{{Track: 1, CrowdLevel: "crowded", Waiting: 300}}
			},
			assert: func(t *testing.T, got contracts.Snapshot) {
				if len(got.Platforms) != 2 || got.Platforms[0].Track != 1 || got.Platforms[0].CrowdLevel != "crowded" || got.Platforms[0].Waiting != 300 {
					t.Fatalf("platforms = %+v", got.Platforms)
				}
			},
		},
		{
			name: "cleared alert and incident leave active set",
			delta: func(d *contracts.Delta) {
				d.Alerts = &[]contracts.Alert{{Id: "alr-1", ClearedAt: ptr("07:00:01"), Key: "alert.facility_out_of_service", RaisedAt: "06:59:00", Severity: "warning", Subject: contracts.AlertSubject{Id: "ESC-P2", Kind: "facility"}}}
				d.Incidents = &[]contracts.Incident{{Id: "inc-1", ClearedAt: ptr("07:00:01"), Type: "facility_out_of_service", StartedAt: "06:59:00"}}
			},
			assert: func(t *testing.T, got contracts.Snapshot) {
				if len(got.Alerts) != 0 || len(got.Incidents) != 0 {
					t.Fatalf("alerts %+v incidents %+v", got.Alerts, got.Incidents)
				}
			},
		},
		{
			name: "new alert added",
			delta: func(d *contracts.Delta) {
				d.Alerts = &[]contracts.Alert{{Id: "alr-0", Key: "alert.platform_crowded", RaisedAt: "07:00:01", Severity: "info", Subject: contracts.AlertSubject{Id: "1", Kind: "platform"}}}
			},
			assert: func(t *testing.T, got contracts.Snapshot) {
				if len(got.Alerts) != 2 || got.Alerts[0].Id != "alr-0" || got.Alerts[1].Id != "alr-1" {
					t.Fatalf("alerts = %+v", got.Alerts)
				}
			},
		},
		{
			name: "trains_removed deletes trains",
			delta: func(d *contracts.Delta) {
				d.TrainsRemoved = &[]contracts.TrainId{"TS-01", "TS-09"}
			},
			assert: func(t *testing.T, got contracts.Snapshot) {
				if len(got.Trains) != 1 || got.Trains[0].Id != "TS-02" {
					t.Fatalf("trains = %+v", got.Trains)
				}
			},
		},
		{
			name: "departures append, cap 10 newest last",
			base: func() contracts.Snapshot {
				s := baseSnapshot()
				s.RecentDepartures = departures(0, 9)
				return s
			},
			delta: func(d *contracts.Delta) {
				deps := departures(9, 3)
				d.Departures = &deps
			},
			assert: func(t *testing.T, got contracts.Snapshot) {
				want := departures(2, 10)
				if !reflect.DeepEqual(got.RecentDepartures, want) {
					t.Fatalf("departures = %+v", got.RecentDepartures)
				}
			},
		},
		{
			name:  "clock kept when absent",
			delta: func(d *contracts.Delta) {},
			assert: func(t *testing.T, got contracts.Snapshot) {
				if got.Clock != (contracts.Clock{DayType: contracts.Weekday, Multiplier: 1, Seed: 42}) {
					t.Fatalf("clock = %+v", got.Clock)
				}
			},
		},
		{
			name: "clock replaced when present",
			delta: func(d *contracts.Delta) {
				d.Clock = &contracts.Clock{DayType: contracts.WeekendHoliday, Multiplier: 5, Paused: true, Seed: 7}
			},
			assert: func(t *testing.T, got contracts.Snapshot) {
				if got.Clock != (contracts.Clock{DayType: contracts.WeekendHoliday, Multiplier: 5, Paused: true, Seed: 7}) {
					t.Fatalf("clock = %+v", got.Clock)
				}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			base := baseSnapshot()
			if tc.base != nil {
				base = tc.base()
			}
			before := fmt.Sprintf("%+v", base)
			d := baseDelta()
			tc.delta(&d)
			got := state.ApplyDelta(base, d)
			tc.assert(t, got)
			if after := fmt.Sprintf("%+v", base); after != before {
				t.Fatal("ApplyDelta mutated its input")
			}
		})
	}
}

func TestEqual(t *testing.T) {
	tests := []struct {
		name   string
		modify func(s *contracts.Snapshot)
		want   bool
	}{
		{name: "identical", modify: func(s *contracts.Snapshot) {}, want: true},
		{name: "emitted_at ignored", modify: func(s *contracts.Snapshot) { s.EmittedAt = s.EmittedAt.Add(time.Hour) }, want: true},
		{name: "order ignored", modify: func(s *contracts.Snapshot) {
			s.Trains = []contracts.Train{s.Trains[1], s.Trains[0]}
			s.Platforms = []contracts.Platform{s.Platforms[1], s.Platforms[0]}
		}, want: true},
		{name: "nil and empty slices equal", modify: func(s *contracts.Snapshot) { s.RecentDepartures = nil }, want: true},
		{name: "seq differs", modify: func(s *contracts.Snapshot) { s.Seq++ }, want: false},
		{name: "train field differs", modify: func(s *contracts.Snapshot) {
			s.Trains = append([]contracts.Train(nil), s.Trains...)
			s.Trains[0].PositionM = 1
		}, want: false},
		{name: "departures differ", modify: func(s *contracts.Snapshot) { s.RecentDepartures = departures(0, 1) }, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a, b := baseSnapshot(), baseSnapshot()
			tc.modify(&b)
			if got := state.Equal(a, b); got != tc.want {
				t.Fatalf("Equal = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNormalizeSorts(t *testing.T) {
	n := state.Normalize(baseSnapshot())
	if n.Trains[0].Id != "TS-01" || n.Platforms[0].Track != 1 || n.Facilities[0].Id != "ESC-C1" {
		t.Fatalf("not sorted: %+v", n)
	}
}

func TestFixtureSnapshotsMatchAppliedDeltas(t *testing.T) {
	path := filepath.Join(contracttest.ContractsDir(t), "fixtures", "bhi-weekday-am-peak.ndjson")
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 4<<20)
	var applied contracts.Snapshot
	started := false
	comparisons, mismatches := 0, 0
	for line := 1; sc.Scan(); line++ {
		ev, err := events.Decode(sc.Bytes())
		if err != nil {
			t.Fatalf("line %d: %v", line, err)
		}
		switch {
		case ev.Kind == events.KindSnapshot && !started:
			applied, started = *ev.Snapshot, true
		case ev.Kind == events.KindSnapshot:
			comparisons++
			if !state.Equal(applied, *ev.Snapshot) {
				mismatches++
				if mismatches <= 3 {
					t.Errorf("line %d: snapshot seq %d differs from applied state seq %d", line, ev.Seq, applied.Seq)
				}
			}
		case started:
			applied = state.ApplyDelta(applied, *ev.Delta)
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if comparisons != 660 || mismatches != 0 {
		t.Fatalf("comparisons %d mismatches %d, want 660 and 0", comparisons, mismatches)
	}
}
