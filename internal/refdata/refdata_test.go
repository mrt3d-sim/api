package refdata_test

import (
	"context"
	"time"

	"bytes"
	"encoding/json"
	"github.com/mrt3d-sim/api/internal/contracts"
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
		want, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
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
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(b, &want); err != nil {
			t.Fatal(err)
		}
		b, err = os.ReadFile("seed/facilities.json")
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

func TestAlertHistoryIsolation(t *testing.T) {
	ctx := context.Background()
	m := refdata.NewMemory(refdata.Seed{})
	cleared, inc := "08:10:00", "I1"
	a := contracts.Alert{
		Id: "A", RaisedAt: "08:00:00", Params: map[string]string{"k": "v"},
		ClearedAt: &cleared, IncidentId: &inc,
	}
	if err := m.RecordAlertEvents(ctx, []refdata.AlertEventRecord{{Kind: "cleared", Alert: a, RecordedAt: time.Now()}}); err != nil {
		t.Fatal(err)
	}
	a.Params["k"] = "changed"
	cleared = "99:99:99"
	inc = "X"

	check := func(label string) contracts.AlertEvent {
		h, err := m.AlertHistory(ctx, 5)
		if err != nil || len(h) != 1 {
			t.Fatalf("%s: h=%v err=%v", label, h, err)
		}
		e := h[0].Alert
		if e.Params["k"] != "v" || *e.ClearedAt != "08:10:00" || *e.IncidentId != "I1" {
			t.Fatalf("%s: stored alert mutated: %+v", label, e)
		}
		return h[0]
	}
	got := check("after caller mutation")
	got.Alert.Params["k"] = "x"
	*got.Alert.ClearedAt = "x"
	*got.Alert.IncidentId = "x"
	check("after reader mutation")

	for _, limit := range []int{0, -1} {
		if h, err := m.AlertHistory(ctx, limit); err != nil || len(h) != 0 {
			t.Fatalf("limit %d: h=%v err=%v", limit, h, err)
		}
	}
}
