package events_test

import (
	"bufio"
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/mrt3d-sim/api/internal/contracttest"
	"github.com/mrt3d-sim/api/internal/events"
)

func TestDecode(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		kind    events.Kind
		seq     int64
		wantErr bool
	}{
		{
			name: "snapshot",
			raw:  `{"type":"snapshot","seq":7,"station_id":"BHI","sim_time":"07:00:00","emitted_at":"2026-11-20T00:00:00Z","clock":{"day_type":"weekday","multiplier":1,"paused":false,"seed":1},"trains":[],"platforms":[],"facilities":[],"alerts":[],"incidents":[],"recent_departures":[]}`,
			kind: events.KindSnapshot,
			seq:  7,
		},
		{
			name: "delta",
			raw:  `{"type":"delta","seq":8,"station_id":"BHI","sim_time":"07:00:01","emitted_at":"2026-11-20T00:00:01Z","trains_removed":["TS-01"]}`,
			kind: events.KindDelta,
			seq:  8,
		},
		{name: "unknown type", raw: `{"type":"bogus","seq":1}`, wantErr: true},
		{name: "missing type", raw: `{"seq":1}`, wantErr: true},
		{name: "invalid json", raw: `{"type":`, wantErr: true},
		{name: "wrong field type", raw: `{"type":"delta","seq":"x"}`, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ev, err := events.Decode([]byte(tc.raw))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %+v", ev)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if ev.Kind != tc.kind || ev.Seq != tc.seq {
				t.Fatalf("got kind %v seq %d, want %v %d", ev.Kind, ev.Seq, tc.kind, tc.seq)
			}
			if !bytes.Equal(ev.Raw, []byte(tc.raw)) {
				t.Fatalf("raw not preserved: %s", ev.Raw)
			}
			switch tc.kind {
			case events.KindSnapshot:
				if ev.Snapshot == nil || ev.Delta != nil || ev.Snapshot.Seq != tc.seq {
					t.Fatalf("snapshot payload wrong: %+v", ev)
				}
			case events.KindDelta:
				if ev.Delta == nil || ev.Snapshot != nil || ev.Delta.Seq != tc.seq {
					t.Fatalf("delta payload wrong: %+v", ev)
				}
			}
		})
	}
}

func TestDecodeCopiesRaw(t *testing.T) {
	buf := []byte(`{"type":"delta","seq":1,"station_id":"BHI","sim_time":"07:00:01","emitted_at":"2026-11-20T00:00:01Z"}`)
	ev, err := events.Decode(buf)
	if err != nil {
		t.Fatal(err)
	}
	buf[0] = 'X'
	if ev.Raw[0] != '{' {
		t.Fatal("Raw aliases the input buffer")
	}
}

func TestMiniFixtureValidates(t *testing.T) {
	f, err := os.Open(filepath.Join("..", "..", "testdata", "mini.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	lines := 0
	for sc.Scan() {
		lines++
		ev, err := events.Decode(sc.Bytes())
		if err != nil {
			t.Fatalf("line %d: %v", lines, err)
		}
		schema := "Delta"
		if ev.Kind == events.KindSnapshot {
			schema = "Snapshot"
		}
		contracttest.Validate(t, schema, ev.Raw)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if lines == 0 || lines > 12 {
		t.Fatalf("mini fixture has %d lines, want 1..12", lines)
	}
}
