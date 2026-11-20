package refdata

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/mrt3d-sim/api/internal/contracts"
)

type Memory struct {
	seed Seed

	mu     sync.Mutex
	alerts []contracts.AlertEvent
	seen   map[string]struct{}
	incs   map[string]struct{}
}

func NewMemory(seed Seed) *Memory {
	return &Memory{seed: seed, seen: map[string]struct{}{}, incs: map[string]struct{}{}}
}

func (m *Memory) Ping(context.Context) error { return nil }

func (m *Memory) Stations(context.Context) ([]contracts.Station, error) {
	return append([]contracts.Station(nil), m.seed.Stations...), nil
}

func (m *Memory) hasStation(id string) bool {
	for _, s := range m.seed.Stations {
		if s.Id == id {
			return true
		}
	}
	return false
}

func (m *Memory) Facilities(_ context.Context, stationID string) ([]contracts.Facility, bool, error) {
	if !m.hasStation(stationID) {
		return nil, false, nil
	}
	src := m.seed.Facilities[stationID]
	out := make([]contracts.Facility, len(src))
	for i, f := range src {
		out[i] = f.Facility
	}
	return out, true, nil
}

func (m *Memory) Timetable(_ context.Context, stationID string, day contracts.DayType) (contracts.Timetable, bool, error) {
	if !m.hasStation(stationID) {
		return contracts.Timetable{}, false, nil
	}
	tt := contracts.Timetable{StationId: stationID, DayType: day, Departures: []contracts.TimetableDeparture{}}
	for _, d := range m.seed.Timetable {
		if d.StationID != stationID || d.DayType != day {
			continue
		}
		tt.Direction = contracts.TimetableDirection(d.Direction)
		tt.Source = d.Source
		tt.Departures = append(tt.Departures, contracts.TimetableDeparture{Time: d.Time})
	}
	sort.SliceStable(tt.Departures, func(i, j int) bool { return tt.Departures[i].Time < tt.Departures[j].Time })
	return tt, true, nil
}

func (m *Memory) RecordAlertEvents(_ context.Context, events []AlertEventRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range events {
		key := fmt.Sprintf("%s|%s|%s", e.Alert.Id, e.Kind, e.Alert.RaisedAt)
		if _, dup := m.seen[key]; dup {
			continue
		}
		m.seen[key] = struct{}{}
		m.alerts = append(m.alerts, contracts.AlertEvent{
			Alert: cloneAlert(e.Alert), Kind: contracts.AlertEventKind(e.Kind), RecordedAt: e.RecordedAt,
		})
	}
	return nil
}

func (m *Memory) RecordIncidentEvents(_ context.Context, events []IncidentEventRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range events {
		m.incs[fmt.Sprintf("%s|%s|%s", e.Incident.Id, e.Kind, e.Incident.StartedAt)] = struct{}{}
	}
	return nil
}

func (m *Memory) AlertHistory(_ context.Context, limit int) ([]contracts.AlertEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if limit <= 0 {
		return []contracts.AlertEvent{}, nil
	}
	out := make([]contracts.AlertEvent, 0, len(m.alerts))
	for i := len(m.alerts) - 1; i >= 0; i-- {
		ev := m.alerts[i]
		ev.Alert = cloneAlert(ev.Alert)
		out = append(out, ev)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].RecordedAt.After(out[j].RecordedAt) })
	if limit < len(out) {
		out = out[:limit]
	}
	return out, nil
}

func cloneAlert(a contracts.Alert) contracts.Alert {
	if a.Params != nil {
		p := make(map[string]string, len(a.Params))
		for k, v := range a.Params {
			p[k] = v
		}
		a.Params = p
	}
	if a.ClearedAt != nil {
		v := *a.ClearedAt
		a.ClearedAt = &v
	}
	if a.IncidentId != nil {
		v := *a.IncidentId
		a.IncidentId = &v
	}
	return a
}
