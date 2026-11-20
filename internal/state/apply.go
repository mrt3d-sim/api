// Package state holds the latest station snapshot in memory and applies simulator deltas to it.
package state

import (
	"bytes"
	"cmp"
	"encoding/json"
	"slices"
	"time"

	"github.com/mrt3d-sim/api/internal/contracts"
)

const maxRecentDepartures = 10

// Normalize returns a copy of s with trains, facilities, alerts and incidents sorted by id,
// platforms sorted by track, and nil slices replaced by empty ones.
func Normalize(s contracts.Snapshot) contracts.Snapshot {
	s.Trains = sortedCopy(s.Trains, func(a, b contracts.Train) int { return cmp.Compare(a.Id, b.Id) })
	s.Platforms = sortedCopy(s.Platforms, func(a, b contracts.Platform) int { return cmp.Compare(a.Track, b.Track) })
	s.Facilities = sortedCopy(s.Facilities, func(a, b contracts.FacilityState) int { return cmp.Compare(a.Id, b.Id) })
	s.Alerts = sortedCopy(s.Alerts, func(a, b contracts.Alert) int { return cmp.Compare(a.Id, b.Id) })
	s.Incidents = sortedCopy(s.Incidents, func(a, b contracts.Incident) int { return cmp.Compare(a.Id, b.Id) })
	s.RecentDepartures = append(make([]contracts.Departure, 0, len(s.RecentDepartures)), s.RecentDepartures...)
	return s
}

// ApplyDelta returns s with d applied. s is not modified.
func ApplyDelta(s contracts.Snapshot, d contracts.Delta) contracts.Snapshot {
	out := Normalize(s)
	out.Seq = d.Seq
	out.SimTime = d.SimTime
	out.EmittedAt = d.EmittedAt
	if d.Clock != nil {
		out.Clock = *d.Clock
	}
	if d.Trains != nil {
		out.Trains = upsert(out.Trains, *d.Trains, func(t contracts.Train) string { return t.Id })
	}
	if d.TrainsRemoved != nil {
		out.Trains = slices.DeleteFunc(out.Trains, func(t contracts.Train) bool {
			return slices.Contains(*d.TrainsRemoved, t.Id)
		})
	}
	if d.Platforms != nil {
		out.Platforms = upsert(out.Platforms, *d.Platforms, func(p contracts.Platform) contracts.Track { return p.Track })
	}
	if d.Facilities != nil {
		out.Facilities = upsert(out.Facilities, *d.Facilities, func(f contracts.FacilityState) string { return f.Id })
	}
	if d.Alerts != nil {
		out.Alerts = upsert(out.Alerts, *d.Alerts, func(a contracts.Alert) string { return a.Id })
		out.Alerts = slices.DeleteFunc(out.Alerts, func(a contracts.Alert) bool { return a.ClearedAt != nil })
	}
	if d.Incidents != nil {
		out.Incidents = upsert(out.Incidents, *d.Incidents, func(i contracts.Incident) string { return i.Id })
		out.Incidents = slices.DeleteFunc(out.Incidents, func(i contracts.Incident) bool { return i.ClearedAt != nil })
	}
	if d.Departures != nil {
		out.RecentDepartures = append(out.RecentDepartures, *d.Departures...)
		if n := len(out.RecentDepartures); n > maxRecentDepartures {
			out.RecentDepartures = slices.Clone(out.RecentDepartures[n-maxRecentDepartures:])
		}
	}
	return Normalize(out)
}

// Equal reports whether a and b describe the same state, ignoring item order and emitted_at.
func Equal(a, b contracts.Snapshot) bool {
	ea, errA := equalityKey(a)
	eb, errB := equalityKey(b)
	return errA == nil && errB == nil && bytes.Equal(ea, eb)
}

func equalityKey(s contracts.Snapshot) ([]byte, error) {
	n := Normalize(s)
	n.EmittedAt = time.Time{}
	for i := range n.Alerts {
		if len(n.Alerts[i].Params) == 0 {
			n.Alerts[i].Params = nil
		}
	}
	return json.Marshal(n)
}

func sortedCopy[T any](in []T, less func(a, b T) int) []T {
	out := append(make([]T, 0, len(in)), in...)
	slices.SortStableFunc(out, less)
	return out
}

func upsert[T any, K comparable](items, updates []T, key func(T) K) []T {
	for _, u := range updates {
		k := key(u)
		if i := slices.IndexFunc(items, func(it T) bool { return key(it) == k }); i >= 0 {
			items[i] = u
		} else {
			items = append(items, u)
		}
	}
	return items
}
