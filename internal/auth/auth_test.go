package auth

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/mrt3d-sim/api/internal/contracttest"
)

const user = "019bd3a1-6f0e-7c3a-9d2b-5a1c0e7f4b22"

func fixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(contracttest.ContractsDir(t), "auth", "fixtures", name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func goodToken(t *testing.T) string {
	t.Helper()
	var f struct {
		Tokens map[string]struct{ JWT string }
	}
	if err := json.Unmarshal(fixture(t, "tokens.json"), &f); err != nil || f.Tokens["good"].JWT == "" {
		t.Fatalf("tokens.json: %v", err)
	}
	return f.Tokens["good"].JWT
}

func newVerifier(t *testing.T, h http.HandlerFunc) *Verifier {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	v, err := New(t.Context(), "http://localhost:8083", srv.URL, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// TestFloor: an event refuses older tokens for floorLife, a late event with a lower version does
// not lower the floor, and an event for someone else or a malformed one changes nothing.
func TestFloor(t *testing.T) {
	keys, good := fixture(t, "jwks.json"), goodToken(t) // ver 4
	v := newVerifier(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(keys) })
	now := time.Now()
	v.now = func() time.Time { return now }
	event := func(id string, ver string) string {
		return `{"user_id":"` + id + `","security_version":` + ver + `}`
	}
	steps := []struct {
		name, body string
		malformed  bool
		advance    time.Duration
		want       error
	}{
		{name: "not json", body: "x", malformed: true},
		{name: "no user", body: `{"security_version":9}`, malformed: true},
		{name: "no version", body: `{"user_id":"` + user + `"}`, malformed: true},
		{name: "bad user", body: event("nobody", "9"), malformed: true},
		{name: "someone else", body: event("019bd3a1-6f0e-7c3a-9d2b-5a1c0e7f4b23", "9")},
		{name: "own version", body: event(user, "4")},
		{name: "raised", body: event(user, "5"), want: ErrStale},
		{name: "late lower event", body: event(user, "3"), want: ErrStale},
		{name: "still there", advance: floorLife - time.Second, want: ErrStale},
		{name: "expired", advance: time.Second},
	}
	for _, s := range steps {
		now = now.Add(s.advance)
		if s.body != "" {
			if err := v.ApplyEvent([]byte(s.body)); (err != nil) != s.malformed {
				t.Fatalf("%s: apply: %v", s.name, err)
			}
		}
		if _, err := v.Verify(good); !errors.Is(err, s.want) {
			t.Fatalf("%s: %v, want %v", s.name, err, s.want)
		}
	}
	if err := v.ApplyEvent([]byte(event("019bd3a1-6f0e-7c3a-9d2b-5a1c0e7f4b24", "2"))); err != nil || len(v.floors) != 1 {
		t.Fatalf("err %v, %d floors, want the expired ones gone", err, len(v.floors))
	}
}

// TestContractEvents: every example event of the contract raises a floor.
func TestContractEvents(t *testing.T) {
	b, err := os.ReadFile(filepath.Join(contracttest.ContractsDir(t), "auth", "asyncapi.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Components struct {
			Messages map[string]struct {
				Examples []struct{ Payload map[string]any }
			}
		}
	}
	if err := yaml.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	if _, ok := doc.Components.Messages["userCredentialsChanged"]; !ok {
		t.Fatal("no event for changed credentials in the contract")
	}
	for name, m := range doc.Components.Messages {
		v := newVerifier(t, http.NotFound)
		if len(m.Examples) == 0 {
			t.Fatalf("%s has no example", name)
		}
		if err := v.ApplyEvent(contracttest.JSON(t, m.Examples[0].Payload)); err != nil || len(v.floors) != 1 {
			t.Errorf("%s: %v, %d floors", name, err, len(v.floors))
		}
	}
}

// TestKeysFetchedLater: auth is down when the api starts; the first token fetches the keys. After
// that an unknown key id is refused at once, without another fetch, and keys outlive auth.
func TestKeysFetchedLater(t *testing.T) {
	keys, good := fixture(t, "jwks.json"), goodToken(t)
	var hits atomic.Int32
	v := newVerifier(t, func(w http.ResponseWriter, _ *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write(keys)
	})
	if _, err := v.Verify(good); err != nil {
		t.Fatal(err)
	}
	// {"typ":"at+jwt","alg":"ES256","kid":"nope"} . {}
	const unknown = "eyJ0eXAiOiJhdCtqd3QiLCJhbGciOiJFUzI1NiIsImtpZCI6Im5vcGUifQ.e30.AAAA"
	start := time.Now()
	for range 3 {
		if _, err := v.Verify(unknown); !errors.Is(err, ErrInvalid) {
			t.Fatalf("unknown key id: %v", err)
		}
	}
	if d := time.Since(start); d > time.Second || hits.Load() != 2 {
		t.Fatalf("took %v and %d fetches, want no wait and 2", d, hits.Load())
	}
}

// TestKeysHang: an auth that accepts and never answers delays start and a request by fetchTimeout.
func TestKeysHang(t *testing.T) {
	ctx, release := context.WithCancel(t.Context())
	defer release()
	start := time.Now()
	v := newVerifier(t, func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-ctx.Done():
		case <-r.Context().Done():
		}
	})
	if _, err := v.Verify(goodToken(t)); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("want ErrUnavailable, got %v", err)
	}
	if d := time.Since(start); d > 2*fetchTimeout+time.Second {
		t.Fatalf("took %v", d)
	}
}
