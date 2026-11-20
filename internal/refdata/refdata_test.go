package refdata_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/mrt3d-sim/api/internal/refdata"
	"github.com/mrt3d-sim/api/internal/refdata/refdatatest"
)

func TestMemoryRepository(t *testing.T) {
	refdatatest.RepositoryContract(t, func(t *testing.T) refdata.Repository {
		seed, err := refdata.LoadSeed()
		if err != nil {
			t.Fatal(err)
		}
		return refdata.NewMemory(seed)
	})
}

func TestSeedProvenance(t *testing.T) {
	seed, err := refdata.LoadSeed()
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range seed.Stations {
		if s.Source == "" {
			t.Errorf("station %s has empty source", s.Id)
		}
	}
	for st, fs := range seed.Facilities {
		for _, f := range fs {
			if f.Source == "" {
				t.Errorf("%s/%s has empty source", st, f.Id)
			}
			if f.Source == "assumption" && f.Note == "" {
				t.Errorf("%s/%s assumption without note", st, f.Id)
			}
		}
	}
	for i, d := range seed.Timetable {
		if d.Source == "" {
			t.Errorf("departure %d has empty source", i)
		}
	}
	b, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.ToLower(string(b)), "metromini") {
		t.Error("seed mentions Metromini")
	}
}

func siblingPath(t *testing.T, rel string, requireIfPlatform bool) string {
	t.Helper()
	p, err := filepath.Abs(filepath.Join("..", "..", "..", rel))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); err != nil {
		if requireIfPlatform && os.Getenv("API_REQUIRE_PLATFORM") == "1" {
			t.Fatalf("sibling file missing: %s", p)
		}
		t.Skipf("sibling file not found: %s", p)
	}
	return p
}

func TestSeedMatchesSiblings(t *testing.T) {
	t.Run("timetable", func(t *testing.T) {
		p := siblingPath(t, "platform/docs/research/data/bundaran-hi-timetable.csv", true)
		want, _ := os.ReadFile(p)
		got, err := os.ReadFile("seed/timetable.csv")
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatal("timetable.csv differs from platform copy")
		}
	})
	t.Run("facilities", func(t *testing.T) {
		p := siblingPath(t, "simulator/internal/seed/facilities.json", false)
		var want, got any
		b, _ := os.ReadFile(p)
		if err := json.Unmarshal(b, &want); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile("seed/facilities.json")
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatal("facilities.json differs from simulator copy")
		}
	})
}
