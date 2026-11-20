// Package refdata holds reference data (stations, facilities, timetable) and alert history behind a Repository.
package refdata

import (
	"context"
	"embed"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/mrt3d-sim/api/internal/contracts"
)

//go:embed seed/stations.json seed/facilities.json seed/timetable.csv
var seedFS embed.FS

const bhi = "BHI"

type SeedFacility struct {
	contracts.Facility
	Note string `json:"note,omitempty"`
}

type SeedDeparture struct {
	StationID string
	DayType   contracts.DayType
	Direction string
	Time      string
	Source    string
}

type Seed struct {
	Stations   []contracts.Station
	Facilities map[string][]SeedFacility
	Timetable  []SeedDeparture
}

type AlertEventRecord struct {
	Kind       string
	Alert      contracts.Alert
	RecordedAt time.Time
}

type IncidentEventRecord struct {
	Kind       string
	Incident   contracts.Incident
	RecordedAt time.Time
}

type Repository interface {
	Stations(ctx context.Context) ([]contracts.Station, error)
	Facilities(ctx context.Context, stationID string) ([]contracts.Facility, bool, error)
	Timetable(ctx context.Context, stationID string, day contracts.DayType) (contracts.Timetable, bool, error)
	RecordAlertEvents(ctx context.Context, events []AlertEventRecord) error
	RecordIncidentEvents(ctx context.Context, events []IncidentEventRecord) error
	// AlertHistory returns events newest first by recorded_at, ties broken by insertion order descending
	// (a serial id descending in PostgreSQL). Callers pass limit 1..200; range validation is the HTTP
	// layer's job, and implementations return an empty result for limit <= 0.
	AlertHistory(ctx context.Context, limit int) ([]contracts.AlertEvent, error)
	Ping(ctx context.Context) error
}

// NormalizeSource maps a value starting with "assumption" to "assumption" plus the remaining note.
func NormalizeSource(s string) (source, note string) {
	if !strings.HasPrefix(s, "assumption") {
		return s, ""
	}
	rest := strings.TrimPrefix(s, "assumption")
	rest = strings.TrimLeft(rest, " \t—–-:")
	return "assumption", strings.TrimSpace(rest)
}

func LoadSeed() (Seed, error) {
	var seed Seed
	b, err := seedFS.ReadFile("seed/stations.json")
	if err != nil {
		return seed, err
	}
	if err := json.Unmarshal(b, &seed.Stations); err != nil {
		return seed, fmt.Errorf("stations.json: %w", err)
	}
	for i := range seed.Stations {
		seed.Stations[i].Source, _ = NormalizeSource(seed.Stations[i].Source)
	}

	b, err = seedFS.ReadFile("seed/facilities.json")
	if err != nil {
		return seed, err
	}
	var fs []SeedFacility
	if err := json.Unmarshal(b, &fs); err != nil {
		return seed, fmt.Errorf("facilities.json: %w", err)
	}
	for i := range fs {
		fs[i].Source, fs[i].Note = NormalizeSource(fs[i].Source)
	}
	seed.Facilities = map[string][]SeedFacility{bhi: fs}

	f, err := seedFS.Open("seed/timetable.csv")
	if err != nil {
		return seed, err
	}
	defer func() { _ = f.Close() }()
	r := csv.NewReader(f)
	if _, err := r.Read(); err != nil {
		return seed, fmt.Errorf("timetable.csv header: %w", err)
	}
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return seed, fmt.Errorf("timetable.csv: %w", err)
		}
		if len(rec) != 4 {
			return seed, fmt.Errorf("timetable.csv: want 4 columns, got %d", len(rec))
		}
		day := contracts.DayType(rec[0])
		if !day.Valid() {
			return seed, fmt.Errorf("timetable.csv: unknown day_type %q", rec[0])
		}
		dir, ok := strings.CutPrefix(rec[1], "to_")
		if !ok {
			return seed, fmt.Errorf("timetable.csv: unknown direction %q", rec[1])
		}
		src, _ := NormalizeSource(rec[3])
		seed.Timetable = append(seed.Timetable, SeedDeparture{
			StationID: bhi, DayType: day, Direction: dir, Time: rec[2], Source: src,
		})
	}
	return seed, nil
}
