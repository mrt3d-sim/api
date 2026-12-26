package state

import (
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/mrt3d-sim/api/internal/contracts"
)

const (
	dayS     = 24 * 60 * 60
	historyS = 110 * 60
	sampleS  = 15
)

// seconds is a simulated time as seconds since midnight.
func seconds(t contracts.SimTime) int {
	c, _ := time.Parse(time.TimeOnly, t)
	return c.Hour()*3600 + c.Minute()*60 + c.Second()
}

func atPlatform(t contracts.Train) bool {
	return t.State == contracts.DoorsOpen || t.State == contracts.Boarding || t.State == contracts.DoorsClosed
}

// countOn returns h, the history up to prev, counted on to cur, which is prev with d applied: what a
// page counts from the same delta (contracts README "History"). h is not modified. It returns nil
// when the simulator built the day anew: its next snapshot brings the history of the new one.
func countOn(h *contracts.History, prev, cur contracts.Snapshot, d contracts.Delta) *contracts.History {
	now := seconds(cur.SimTime)
	step := now - seconds(prev.SimTime)
	if h == nil || step > 1 || isRebuildDelta(prev, d) {
		return nil
	}
	out := *h
	if d.Trains != nil {
		for _, t := range *d.Trains {
			known := slices.ContainsFunc(out.Stops, func(s contracts.Stop) bool { return s.TrainId == t.Id && s.Scheduled == t.ScheduledDeparture })
			if atPlatform(t) && !known {
				out.Stops = append(slices.Clip(out.Stops), contracts.Stop{TrainId: t.Id, Track: t.Track, Scheduled: t.ScheduledDeparture, Arrived: d.SimTime})
			}
		}
	}
	if d.Departures != nil {
		out.Stops = slices.Clone(out.Stops)
		for _, dep := range *d.Departures {
			for i, s := range out.Stops {
				if s.TrainId == dep.TrainId && s.Scheduled == dep.Scheduled {
					out.Stops[i].Actual = &dep.Actual
				}
			}
		}
	}
	if d.Incidents != nil {
		for _, in := range *d.Incidents {
			if in.ClearedAt != nil {
				out.Incidents = append(slices.Clip(out.Incidents), in)
			}
		}
	}
	if step == 1 && now%sampleS == 0 {
		sample(&out, cur, now)
	}
	return &out
}

// sample adds the occupancy of now, which is on the grid, and drops what is older than historyS.
func sample(h *contracts.History, cur contracts.Snapshot, now int) {
	from := seconds(h.From)
	old := (now-from+dayS)%dayS > historyS
	h.Platforms = slices.Clone(h.Platforms)
	for i, side := range h.Platforms {
		var pct int
		for _, p := range cur.Platforms {
			if p.Track == side.Track {
				pct = int(math.Round(float64(p.Occupancy) * 100))
			}
		}
		if old {
			side.OccupancyPct = side.OccupancyPct[1:]
		}
		h.Platforms[i].OccupancyPct = append(slices.Clip(side.OccupancyPct), pct)
	}
	if !old {
		return
	}
	from = (from + sampleS) % dayS
	h.From = fmt.Sprintf("%02d:%02d:%02d", from/3600, from/60%60, from%60)
	gone := func(t *contracts.SimTime) bool { return t != nil && (seconds(*t)-from+dayS)%dayS > dayS/2 }
	h.Stops = slices.DeleteFunc(slices.Clone(h.Stops), func(s contracts.Stop) bool { return gone(s.Actual) })
	h.Incidents = slices.DeleteFunc(slices.Clone(h.Incidents), func(in contracts.Incident) bool { return gone(in.ClearedAt) })
}
