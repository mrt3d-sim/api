package history_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/contracttest"
	"github.com/mrt3d-sim/api/internal/events"
	"github.com/mrt3d-sim/api/internal/history"
	"github.com/mrt3d-sim/api/internal/refdata"
	"github.com/mrt3d-sim/api/internal/replay"
	"github.com/mrt3d-sim/api/internal/state"
)

var stubNow = time.Date(2026, 11, 20, 8, 0, 0, 0, time.FixedZone("X", 7*3600))

func newRepo(t *testing.T) *refdata.Memory {
	t.Helper()
	seed, err := refdata.LoadSeed()
	if err != nil {
		t.Fatal(err)
	}
	return refdata.NewMemory(seed)
}

func logger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// start runs the recorder; stop cancels and waits until it has flushed.
func start(t *testing.T, rec *history.Recorder) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rec.Run(ctx) }()
	return func() {
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}

func replayInto(t *testing.T, path string, repo refdata.Repository) {
	t.Helper()
	rec := history.New(repo, func() time.Time { return stubNow }, logger())
	store := state.NewStore()
	store.OnApplied(rec.Observe)
	stop := start(t, rec)
	if err := replay.Run(context.Background(), replay.Options{Path: path}, func(ev events.Event) { store.Apply(ev) }); err != nil {
		t.Fatal(err)
	}
	stop()
}

func TestHistoryFromMini(t *testing.T) {
	repo := newRepo(t)
	replayInto(t, "../../testdata/mini.ndjson", repo)
	got, err := repo.AlertHistory(context.Background(), 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Kind != "cleared" || got[1].Kind != "raised" {
		t.Fatalf("history = %+v", got)
	}
	for _, e := range got {
		if e.Alert.Id != "alr-0001" || !e.RecordedAt.Equal(stubNow) || e.RecordedAt.Location() != time.UTC {
			t.Fatalf("event = %+v", e)
		}
	}
	if got[0].Alert.ClearedAt == nil || got[1].Alert.ClearedAt != nil {
		t.Fatalf("cleared_at wrong: %+v", got)
	}
}

func TestHistoryIncidents(t *testing.T) {
	repo := &spyRepo{Memory: newRepo(t)}
	replayInto(t, "../../testdata/mini.ndjson", repo)
	if len(repo.incidents) != 2 || repo.incidents[0].Kind != "raised" || repo.incidents[1].Kind != "cleared" ||
		repo.incidents[0].Incident.Id != "inc-0001" || !repo.incidents[0].RecordedAt.Equal(stubNow) {
		t.Fatalf("incidents = %+v", repo.incidents)
	}
}

type spyRepo struct {
	*refdata.Memory
	incidents []refdata.IncidentEventRecord
	failNext  int
	wrote     chan struct{}
}

func (s *spyRepo) RecordIncidentEvents(ctx context.Context, ev []refdata.IncidentEventRecord) error {
	s.incidents = append(s.incidents, ev...)
	return s.Memory.RecordIncidentEvents(ctx, ev)
}

func (s *spyRepo) RecordAlertEvents(ctx context.Context, ev []refdata.AlertEventRecord) error {
	if s.failNext > 0 {
		s.failNext--
		return context.DeadlineExceeded
	}
	err := s.Memory.RecordAlertEvents(ctx, ev)
	if s.wrote != nil {
		s.wrote <- struct{}{}
	}
	return err
}

func alert(id, raised string, cleared *string) contracts.Alert {
	return contracts.Alert{Id: id, RaisedAt: raised, ClearedAt: cleared, Params: map[string]string{}}
}

func snapEv(seq int64, alerts ...contracts.Alert) events.Event {
	return events.Event{Kind: events.KindSnapshot, Seq: seq, Snapshot: &contracts.Snapshot{Alerts: alerts, Incidents: []contracts.Incident{}}}
}

func deltaEv(seq int64, alerts ...contracts.Alert) events.Event {
	return events.Event{Kind: events.KindDelta, Seq: seq, Delta: &contracts.Delta{Alerts: &alerts}}
}

func TestHistoryDedupe(t *testing.T) {
	cleared := "07:10:00"
	repo := newRepo(t)
	rec := history.New(repo, func() time.Time { return stubNow }, logger())
	stop := start(t, rec)
	rec.Observe(deltaEv(1, alert("alr-1", "07:00:00", nil)))
	rec.Observe(snapEv(2, alert("alr-1", "07:00:00", nil)))
	rec.Observe(snapEv(3, alert("alr-1", "07:00:00", nil)))
	rec.Observe(deltaEv(4, alert("alr-1", "07:00:00", &cleared)))
	rec.Observe(snapEv(5, alert("alr-1", "07:00:00", &cleared)))
	rec.Observe(snapEv(0, alert("alr-1", "07:00:00", &cleared))) // after Restarted
	rec.Observe(deltaEv(1, alert("alr-1", "07:00:00", nil)))
	stop()
	got, _ := repo.AlertHistory(context.Background(), 50)
	if len(got) != 2 || got[0].Kind != "cleared" || got[1].Kind != "raised" {
		t.Fatalf("history = %+v", got)
	}
}

func TestHistoryRetriesOnTicker(t *testing.T) {
	repo := &spyRepo{Memory: newRepo(t), failNext: 1, wrote: make(chan struct{}, 4)}
	rec := history.New(repo, func() time.Time { return stubNow }, logger(), history.WithRetryInterval(5*time.Millisecond))
	stop := start(t, rec)
	rec.Observe(deltaEv(1, alert("alr-1", "07:00:00", nil)))
	select {
	case <-repo.wrote:
	case <-time.After(5 * time.Second):
		t.Fatal("pending records never retried")
	}
	got, _ := repo.AlertHistory(context.Background(), 50)
	stop()
	if len(got) != 1 || got[0].Alert.Id != "alr-1" {
		t.Fatalf("history = %+v", got)
	}
}

func TestObserveNeverBlocks(t *testing.T) {
	rec := history.New(newRepo(t), time.Now, logger())
	done := make(chan struct{})
	go func() {
		for i := 0; i < 10000; i++ {
			rec.Observe(deltaEv(int64(i), alert("a", "07:00:00", nil)))
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Observe blocked")
	}
}

// fixtureHistory reads the expected history, newest first, straight from the fixture lines.
func fixtureHistory(t *testing.T, path string) []contracts.AlertEvent {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var want []contracts.AlertEvent
	raised, cleared := map[string]bool{}, map[string]bool{}
	for line := range bytes.Lines(b) {
		var msg struct{ Alerts []contracts.Alert }
		if err := json.Unmarshal(line, &msg); err != nil {
			t.Fatal(err)
		}
		for _, a := range msg.Alerts {
			if !raised[a.Id] {
				raised[a.Id] = true
				open := a
				open.ClearedAt = nil
				want = append(want, contracts.AlertEvent{Kind: "raised", Alert: open, RecordedAt: stubNow.UTC()})
			}
			if a.ClearedAt != nil && !cleared[a.Id] {
				cleared[a.Id] = true
				want = append(want, contracts.AlertEvent{Kind: "cleared", Alert: a, RecordedAt: stubNow.UTC()})
			}
		}
	}
	slices.Reverse(want)
	return want
}

func TestHistoryPLAT06(t *testing.T) {
	path := contracttest.ContractsDir(t) + "/fixtures/bhi-weekday-am-peak.ndjson"
	repo := newRepo(t)
	replayInto(t, path, repo)
	got, err := repo.AlertHistory(context.Background(), 200)
	if err != nil {
		t.Fatal(err)
	}
	if want := fixtureHistory(t, path); !reflect.DeepEqual(got, want) {
		t.Fatalf("history = %+v\nwant %+v", got, want)
	}
	// The scripted ESC-P2 incident keeps the comparison above from passing on an empty fixture.
	incident := map[contracts.AlertEventKind]int{}
	for _, e := range got {
		if e.Alert.Subject.Id == "ESC-P2" && e.Alert.IncidentId != nil {
			incident[e.Kind]++
		}
	}
	if incident["raised"] != 1 || incident["cleared"] != 1 {
		t.Fatalf("ESC-P2 incident alert events = %v, want one raised and one cleared", incident)
	}
	body, err := json.Marshal(map[string]any{"events": got})
	if err != nil {
		t.Fatal(err)
	}
	contracttest.Validate(t, "AlertHistory", body)
}
