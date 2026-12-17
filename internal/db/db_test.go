package db

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/refdata"
	"github.com/mrt3d-sim/api/internal/refdata/refdatatest"
)

func testDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("API_TEST_POSTGRES_DSN")
	if dsn == "" {
		if os.Getenv("API_REQUIRE_INFRA") == "1" {
			t.Fatal("API_TEST_POSTGRES_DSN is required (API_REQUIRE_INFRA=1)")
		}
		t.Skip("API_TEST_POSTGRES_DSN not set")
	}
	return dsn
}

// newPool returns a pool whose search_path is a fresh schema, dropped at cleanup.
func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := testDSN(t)
	ctx := context.Background()
	var buf [6]byte
	if _, err := rand.Read(buf[:]); err != nil {
		t.Fatal(err)
	}
	schema := "t_" + hex.EncodeToString(buf[:])

	admin, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		admin.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		admin.Close()
	})

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := openConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func seededPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	pool := newPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	seed, err := refdata.LoadSeed()
	if err != nil {
		t.Fatal(err)
	}
	if err := SeedReference(ctx, pool, seed); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestRepoContract(t *testing.T) {
	testDSN(t)
	refdatatest.RepositoryContract(t, func(t *testing.T) refdata.Repository {
		return NewRepo(seededPool(t))
	})
}

func count(t *testing.T, pool *pgxpool.Pool, q string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), q).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestFreshDBNoEmptySource(t *testing.T) {
	pool := seededPool(t)
	ctx := context.Background()
	for _, tbl := range []string{"stations", "facilities", "timetable_departures"} {
		if n := count(t, pool, "SELECT count(*) FROM "+tbl+" WHERE source IS NULL OR source = ''"); n != 0 {
			t.Errorf("%s: %d rows with empty source", tbl, n)
		}
	}
	_, err := pool.Exec(ctx, `INSERT INTO facilities (id, station_id, ord, type, level, label_id, label_en, source)
		VALUES ('X-1','BHI',99,'escalator','concourse','a','b','')`)
	if err == nil {
		t.Fatal("empty source insert should violate CHECK")
	}
	_, err = pool.Exec(ctx, `INSERT INTO facilities (id, station_id, ord, type, level, label_id, label_en, source)
		VALUES ('X-1','BHI',99,'escalator','concourse','a','b','http://insecure')`)
	if err == nil {
		t.Fatal("non-https source insert should violate CHECK")
	}
}

func TestSeedIdempotent(t *testing.T) {
	pool := seededPool(t)
	seed, err := refdata.LoadSeed()
	if err != nil {
		t.Fatal(err)
	}
	if err := SeedReference(context.Background(), pool, seed); err != nil {
		t.Fatal(err)
	}
	for tbl, want := range map[string]int{"stations": 1, "facilities": 20, "timetable_departures": 251} {
		if got := count(t, pool, "SELECT count(*) FROM "+tbl); got != want {
			t.Errorf("%s = %d, want %d", tbl, got, want)
		}
	}
}

// upgradedPool holds the registry from before contract 0.2.0, with history on a removed facility if
// withHistory is set, and is then seeded with the current one.
func upgradedPool(t *testing.T, withHistory bool) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	old, err := refdata.LoadSeed()
	if err != nil {
		t.Fatal(err)
	}
	before := map[string]string{"STR-C3": "ESC-P3", "STR-C4": "ESC-P4", "LFT-2": "STR-P4", "LFT-3": "STR-P5"}
	for i := range old.Facilities["BHI"] {
		f := &old.Facilities["BHI"][i]
		if id, ok := before[f.Id]; ok {
			f.Id = id
		}
		if f.Id == "LFT-1" {
			f.Level = contracts.LevelConcourse
		}
	}
	old.Timetable = append(old.Timetable, refdata.SeedDeparture{
		StationID: "BHI", DayType: contracts.Weekday, Direction: "lebak_bulus", Time: "03:00:00", Source: "assumption",
	})
	pool := newPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := SeedReference(ctx, pool, old); err != nil {
		t.Fatal(err)
	}
	if withHistory {
		repo, id := NewRepo(pool), "ESC-P3"
		if err := repo.RecordAlertEvents(ctx, []refdata.AlertEventRecord{{Kind: "raised", RecordedAt: time.Now(), Alert: contracts.Alert{
			Id: "A", Key: contracts.AlertFacilityOutOfService, Params: map[string]string{"facility_id": id}, RaisedAt: "08:00:00",
			Severity: contracts.Warning, Subject: contracts.AlertSubject{Kind: contracts.AlertSubjectKindFacility, Id: id},
		}}}); err != nil {
			t.Fatal(err)
		}
		if err := repo.RecordIncidentEvents(ctx, []refdata.IncidentEventRecord{{Kind: "raised", RecordedAt: time.Now(), Incident: contracts.Incident{
			Id: "I", Type: contracts.IncidentTypeFacilityOutOfService, StartedAt: "08:00:00", FacilityId: &id,
		}}}); err != nil {
			t.Fatal(err)
		}
	}
	seed, err := refdata.LoadSeed()
	if err != nil {
		t.Fatal(err)
	}
	if err := SeedReference(ctx, pool, seed); err != nil {
		t.Fatal(err)
	}
	return pool
}

// Old rows are removed and changed rows updated when the seed of an existing database changes.
func TestRepoContractAfterReseed(t *testing.T) {
	testDSN(t)
	refdatatest.RepositoryContract(t, func(t *testing.T) refdata.Repository {
		return NewRepo(upgradedPool(t, false))
	})
}

func TestReseedKeepsHistory(t *testing.T) {
	pool := upgradedPool(t, true)
	h, err := NewRepo(pool).AlertHistory(context.Background(), 10)
	if err != nil || len(h) != 1 || h[0].Alert.Subject.Id != "ESC-P3" {
		t.Fatalf("history = %+v err=%v", h, err)
	}
	if n := count(t, pool, "SELECT count(*) FROM incident_events WHERE payload->>'facility_id' = 'ESC-P3'"); n != 1 {
		t.Fatalf("incident events on ESC-P3 = %d, want 1", n)
	}
}
