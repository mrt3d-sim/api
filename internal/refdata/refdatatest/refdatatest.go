// Package refdatatest holds the shared Repository contract suite, reused by every implementation.
package refdatatest

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/contracttest"
	"github.com/mrt3d-sim/api/internal/refdata"
)

var registry = []string{
	"ESC-C1", "ESC-C2", "ESC-C3", "ESC-C4",
	"ESC-P1", "ESC-P2",
	"STR-C1", "STR-C2", "STR-C3", "STR-C4",
	"STR-P1", "STR-P2", "STR-P3",
	"LFT-1", "LFT-2", "LFT-3",
	"GATE-1", "GATE-2", "PSD-1", "PSD-2",
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// RepositoryContract runs the behavior every refdata.Repository must satisfy against the seed data.
func RepositoryContract(t *testing.T, newRepo func(t *testing.T) refdata.Repository) {
	ctx := context.Background()

	t.Run("Ping", func(t *testing.T) {
		if err := newRepo(t).Ping(ctx); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("Stations", func(t *testing.T) {
		st, err := newRepo(t).Stations(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(st) != 1 || st[0].Id != "BHI" || st[0].Source == "" {
			t.Fatalf("stations = %+v", st)
		}
		contracttest.Validate(t, "StationList", mustJSON(t, contracts.StationList{Stations: st}))
	})

	t.Run("TimetableCounts", func(t *testing.T) {
		for _, tc := range []struct {
			day   contracts.DayType
			count int
		}{{contracts.Weekday, 142}, {contracts.WeekendHoliday, 109}} {
			t.Run(string(tc.day), func(t *testing.T) {
				tt, ok, err := newRepo(t).Timetable(ctx, "BHI", tc.day)
				if err != nil || !ok {
					t.Fatalf("ok=%v err=%v", ok, err)
				}
				if len(tt.Departures) != tc.count {
					t.Fatalf("departures = %d, want %d", len(tt.Departures), tc.count)
				}
				if tc.day == contracts.Weekday && tt.Departures[0].Time != "05:06:30" {
					t.Fatalf("first = %s", tt.Departures[0].Time)
				}
				if tt.Direction != contracts.LebakBulus || tt.DayType != tc.day || tt.StationId != "BHI" || tt.Source == "" {
					t.Fatalf("timetable header = %+v", tt)
				}
				contracttest.Validate(t, "Timetable", mustJSON(t, tt))
			})
		}
	})

	t.Run("UnknownStation", func(t *testing.T) {
		r := newRepo(t)
		if _, ok, err := r.Facilities(ctx, "XYZ"); err != nil || ok {
			t.Fatalf("facilities ok=%v err=%v", ok, err)
		}
		if _, ok, err := r.Timetable(ctx, "XYZ", contracts.Weekday); err != nil || ok {
			t.Fatalf("timetable ok=%v err=%v", ok, err)
		}
	})

	t.Run("FacilitiesRegistry", func(t *testing.T) {
		fs, ok, err := newRepo(t).Facilities(ctx, "BHI")
		if err != nil || !ok {
			t.Fatalf("ok=%v err=%v", ok, err)
		}
		var ids []string
		assumed := map[string]bool{}
		for _, f := range fs {
			ids = append(ids, f.Id)
			if f.Source != "assumption" && !strings.HasPrefix(f.Source, "https://") {
				t.Errorf("%s source = %q", f.Id, f.Source)
			}
			if f.Source == "assumption" {
				assumed[f.Id] = true
			}
			if f.Id == "LFT-1" && f.Level != contracts.LevelPlatform {
				t.Errorf("LFT-1 level = %q, want platform", f.Level)
			}
		}
		if strings.Join(ids, ",") != strings.Join(registry, ",") {
			t.Fatalf("ids = %v", ids)
		}
		for _, id := range []string{"GATE-1", "GATE-2", "PSD-1", "PSD-2"} {
			if !assumed[id] {
				t.Errorf("%s should be assumption", id)
			}
		}
		contracttest.Validate(t, "FacilityList", mustJSON(t, contracts.FacilityList{StationId: "BHI", Facilities: fs}))
	})

	t.Run("AlertHistoryOrderAndDedupe", func(t *testing.T) {
		r := newRepo(t)
		base := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
		mk := func(id, raised string) contracts.Alert {
			return contracts.Alert{
				Id: id, Key: contracts.AlertFacilityOutOfService, Params: map[string]string{},
				RaisedAt: raised, Severity: contracts.Warning,
				Subject: contracts.AlertSubject{Kind: contracts.AlertSubjectKindFacility, Id: "ESC-C1"},
			}
		}
		a, b := mk("A", "08:00:00"), mk("B", "08:05:00")
		rec := func(kind string, al contracts.Alert, s int) refdata.AlertEventRecord {
			return refdata.AlertEventRecord{Kind: kind, Alert: al, RecordedAt: base.Add(time.Duration(s) * time.Second)}
		}
		clearedA := a
		cl := "08:10:00"
		clearedA.ClearedAt = &cl
		in := []refdata.AlertEventRecord{rec("raised", a, 0), rec("raised", b, 1), rec("cleared", clearedA, 2)}
		if err := r.RecordAlertEvents(ctx, in); err != nil {
			t.Fatal(err)
		}
		if err := r.RecordAlertEvents(ctx, []refdata.AlertEventRecord{rec("raised", a, 3)}); err != nil {
			t.Fatal(err)
		}
		h, err := r.AlertHistory(ctx, 10)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range h {
			if e.RecordedAt.Location() != time.UTC {
				t.Fatalf("recorded_at location %v, want UTC", e.RecordedAt.Location())
			}
		}
		got := make([]string, len(h))
		for i, e := range h {
			got[i] = string(e.Kind) + ":" + e.Alert.Id
		}
		if want := "cleared:A,raised:B,raised:A"; strings.Join(got, ",") != want {
			t.Fatalf("history = %v, want %s", got, want)
		}
		h2, err := r.AlertHistory(ctx, 2)
		if err != nil || len(h2) != 2 || h2[0].Kind != contracts.Cleared || h2[1].Alert.Id != "B" {
			t.Fatalf("limit 2 = %+v err=%v", h2, err)
		}
		contracttest.Validate(t, "AlertHistory", mustJSON(t, contracts.AlertHistory{Events: h}))
	})

	t.Run("IncidentEventsIdempotent", func(t *testing.T) {
		r := newRepo(t)
		inc := contracts.Incident{Id: "I1", StartedAt: "08:00:00", Type: contracts.IncidentTypeFacilityOutOfService}
		rec := refdata.IncidentEventRecord{Kind: "raised", Incident: inc, RecordedAt: time.Now().UTC()}
		for i := 0; i < 2; i++ {
			if err := r.RecordIncidentEvents(ctx, []refdata.IncidentEventRecord{rec}); err != nil {
				t.Fatal(err)
			}
		}
	})
}
