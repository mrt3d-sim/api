package db

import (
	"context"
	"encoding/json"
	"io/fs"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/refdata"
)

func fsSub() (fs.FS, error) { return fs.Sub(migrationsFS, "migrations") }

type Repo struct{ pool *pgxpool.Pool }

var _ refdata.Repository = (*Repo)(nil)

func NewRepo(pool *pgxpool.Pool) *Repo { return &Repo{pool: pool} }

func (r *Repo) Ping(ctx context.Context) error { return r.pool.Ping(ctx) }

func (r *Repo) Stations(ctx context.Context) ([]contracts.Station, error) {
	rows, err := r.pool.Query(ctx, `SELECT id, name, source FROM stations ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []contracts.Station{}
	for rows.Next() {
		var s contracts.Station
		if err := rows.Scan(&s.Id, &s.Name, &s.Source); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (r *Repo) stationExists(ctx context.Context, id string) (bool, error) {
	var ok bool
	err := r.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM stations WHERE id = $1)`, id).Scan(&ok)
	return ok, err
}

func (r *Repo) Facilities(ctx context.Context, stationID string) ([]contracts.Facility, bool, error) {
	ok, err := r.stationExists(ctx, stationID)
	if err != nil || !ok {
		return nil, false, err
	}
	rows, err := r.pool.Query(ctx, `SELECT id, type, level, label_id, label_en, source
		FROM facilities WHERE station_id = $1 ORDER BY ord`, stationID)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	out := []contracts.Facility{}
	for rows.Next() {
		var f contracts.Facility
		var typ, level string
		if err := rows.Scan(&f.Id, &typ, &level, &f.Label.Id, &f.Label.En, &f.Source); err != nil {
			return nil, false, err
		}
		f.Type, f.Level = contracts.FacilityType(typ), contracts.Level(level)
		out = append(out, f)
	}
	return out, true, rows.Err()
}

func (r *Repo) Timetable(ctx context.Context, stationID string, day contracts.DayType) (contracts.Timetable, bool, error) {
	ok, err := r.stationExists(ctx, stationID)
	if err != nil || !ok {
		return contracts.Timetable{}, false, err
	}
	tt := contracts.Timetable{StationId: stationID, DayType: day, Departures: []contracts.TimetableDeparture{}}
	rows, err := r.pool.Query(ctx, `SELECT direction, source, to_char(departure_time, 'HH24:MI:SS')
		FROM timetable_departures WHERE station_id = $1 AND day_type = $2 ORDER BY departure_time`,
		stationID, string(day))
	if err != nil {
		return tt, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var dir, src, t string
		if err := rows.Scan(&dir, &src, &t); err != nil {
			return tt, false, err
		}
		tt.Direction, tt.Source = contracts.TimetableDirection(dir), src
		tt.Departures = append(tt.Departures, contracts.TimetableDeparture{Time: t})
	}
	return tt, true, rows.Err()
}

func (r *Repo) RecordAlertEvents(ctx context.Context, events []refdata.AlertEventRecord) error {
	if len(events) == 0 {
		return nil
	}
	b := &pgx.Batch{}
	for _, e := range events {
		payload, err := json.Marshal(e.Alert)
		if err != nil {
			return err
		}
		b.Queue(`INSERT INTO alert_events (alert_id, kind, raised_at, payload, recorded_at)
			VALUES ($1,$2,$3,$4,$5) ON CONFLICT (alert_id, kind, raised_at) DO NOTHING`,
			e.Alert.Id, e.Kind, e.Alert.RaisedAt, payload, e.RecordedAt)
	}
	return r.sendBatch(ctx, b)
}

func (r *Repo) RecordIncidentEvents(ctx context.Context, events []refdata.IncidentEventRecord) error {
	if len(events) == 0 {
		return nil
	}
	b := &pgx.Batch{}
	for _, e := range events {
		payload, err := json.Marshal(e.Incident)
		if err != nil {
			return err
		}
		b.Queue(`INSERT INTO incident_events (incident_id, kind, started_at, payload, recorded_at)
			VALUES ($1,$2,$3,$4,$5) ON CONFLICT (incident_id, kind, started_at) DO NOTHING`,
			e.Incident.Id, e.Kind, e.Incident.StartedAt, payload, e.RecordedAt)
	}
	return r.sendBatch(ctx, b)
}

func (r *Repo) sendBatch(ctx context.Context, b *pgx.Batch) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	br := tx.SendBatch(ctx, b)
	for i := 0; i < b.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return err
		}
	}
	if err := br.Close(); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (r *Repo) AlertHistory(ctx context.Context, limit int) ([]contracts.AlertEvent, error) {
	if limit <= 0 {
		return []contracts.AlertEvent{}, nil
	}
	rows, err := r.pool.Query(ctx, `SELECT kind, payload, recorded_at FROM alert_events
		ORDER BY recorded_at DESC, id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []contracts.AlertEvent{}
	for rows.Next() {
		var kind string
		var payload []byte
		var at time.Time
		if err := rows.Scan(&kind, &payload, &at); err != nil {
			return nil, err
		}
		ev := contracts.AlertEvent{Kind: contracts.AlertEventKind(kind), RecordedAt: at.UTC()}
		if err := json.Unmarshal(payload, &ev.Alert); err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}
