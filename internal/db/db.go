// Package db is the PostgreSQL storage: migrations, cited reference seed and the refdata repository.
package db

import (
	"context"
	"database/sql"
	"embed"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/mrt3d-sim/api/internal/refdata"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

func Open(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	return openConfig(ctx, cfg)
}

func openConfig(ctx context.Context, cfg *pgxpool.Config) (*pgxpool.Pool, error) {
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// Migrate applies the embedded goose migrations; the version table lives in the connection's search_path.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	sdb := stdlib.OpenDBFromPool(pool)
	defer func() { _ = sdb.Close() }()
	return migrate(ctx, sdb)
}

func migrate(ctx context.Context, sdb *sql.DB) error {
	sub, err := fsSub()
	if err != nil {
		return err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, sdb, sub)
	if err != nil {
		return err
	}
	_, err = p.Up(ctx)
	return err
}

// SeedReference replaces the reference tables with the cited seed in one transaction; history tables are not touched.
func SeedReference(ctx context.Context, pool *pgxpool.Pool, seed refdata.Seed) (err error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	b := &pgx.Batch{}
	// The inserts stay upserts: a second instance seeding at the same time does not see the first one's new rows here.
	b.Queue(`DELETE FROM timetable_departures`)
	b.Queue(`DELETE FROM facilities`)
	b.Queue(`DELETE FROM stations`)
	for _, s := range seed.Stations {
		b.Queue(`INSERT INTO stations (id, name, source) VALUES ($1,$2,$3)
			ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, source = EXCLUDED.source`,
			s.Id, s.Name, s.Source)
	}
	for station, fs := range seed.Facilities {
		for i, f := range fs {
			b.Queue(`INSERT INTO facilities (id, station_id, ord, type, level, label_id, label_en, source, note)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
				ON CONFLICT (station_id, id) DO UPDATE SET ord = EXCLUDED.ord, type = EXCLUDED.type,
					level = EXCLUDED.level, label_id = EXCLUDED.label_id, label_en = EXCLUDED.label_en,
					source = EXCLUDED.source, note = EXCLUDED.note`,
				f.Id, station, i, string(f.Type), string(f.Level), f.Label.Id, f.Label.En, f.Source, f.Note)
		}
	}
	for _, d := range seed.Timetable {
		b.Queue(`INSERT INTO timetable_departures (station_id, day_type, direction, departure_time, source)
			VALUES ($1,$2,$3,$4::time,$5)
			ON CONFLICT (station_id, day_type, direction, departure_time) DO UPDATE SET source = EXCLUDED.source`,
			d.StationID, string(d.DayType), d.Direction, d.Time, d.Source)
	}
	br := tx.SendBatch(ctx, b)
	for i := 0; i < b.Len(); i++ {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return fmt.Errorf("seed statement %d: %w", i, err)
		}
	}
	if err := br.Close(); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
