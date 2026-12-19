package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/httpapi"
	"github.com/mrt3d-sim/api/internal/logging"
)

const requestIDHeader = "X-Request-ID"

// TestRequestIDOnEveryResponse (decision 195): a valid id comes back, anything else is replaced,
// whatever answers the request; lines logged meanwhile carry the same id.
func TestRequestIDOnEveryResponse(t *testing.T) {
	var logs bytes.Buffer
	ctrl := &fakeController{result: func(cmd contracts.Command) fakeResult {
		if name, _ := cmd.Discriminator(); name == string(contracts.CommandNamePause) {
			panic("boom")
		}
		return fakeResult{err: errors.New("unexpected")}
	}}
	h, err := httpapi.NewRouter(httpapi.Deps{
		Store: storeWith(t, 0), Repo: memRepo(t), Control: ctrl, Auth: signer.Verifier(),
		AllowedOrigins: testOrigins, Log: logging.New(&logs),
	})
	if err != nil {
		t.Fatal(err)
	}
	preflight := func(origin string) http.Header {
		return http.Header{"Origin": {origin}, "Access-Control-Request-Method": {"POST"}}
	}
	tests := []struct {
		name, method, path string
		header             http.Header
		code               int
		log                string
	}{
		{"healthz", "GET", "/healthz", nil, http.StatusOK, ""},
		{"readyz", "GET", "/readyz", nil, http.StatusServiceUnavailable, ""},
		{"unknown route", "GET", "/nope", nil, http.StatusNotFound, ""},
		{"unknown station", "GET", "/api/v1/stations/XXX/facilities", nil, http.StatusNotFound, ""},
		{"invalid input", "GET", "/api/v1/alerts?limit=0", nil, http.StatusBadRequest, ""},
		{"no state", "GET", "/api/v1/state", nil, http.StatusServiceUnavailable, ""},
		{"preflight", "OPTIONS", "/api/v1/control/pause", preflight(testOrigins[0]), http.StatusNoContent, ""},
		{"preflight refused", "OPTIONS", "/api/v1/control/pause", preflight("http://evil.example"), http.StatusForbidden, ""},
		{"stream without upgrade", "GET", "/api/v1/stream", nil, http.StatusUpgradeRequired, ""},
		{"internal error", "POST", "/api/v1/control/resume", nil, http.StatusInternalServerError, "send command"},
		{"panic", "POST", "/api/v1/control/pause", nil, http.StatusInternalServerError, "panic in handler"},
	}
	for _, tc := range tests {
		for _, sent := range []string{"web_1.a-B", "", "has space", strings.Repeat("x", 65)} {
			t.Run(tc.name+"/"+sent, func(t *testing.T) {
				logs.Reset()
				req := httptest.NewRequest(tc.method, "http://api.test"+tc.path, nil)
				for k, v := range tc.header {
					req.Header[k] = v
				}
				req.Header.Set("Authorization", "Bearer "+signer.Sign(1, "sim.control"))
				if sent != "" {
					req.Header.Set(requestIDHeader, sent)
				}
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				if w.Code != tc.code {
					t.Fatalf("status %d, want %d; body %s", w.Code, tc.code, w.Body.Bytes())
				}
				got := w.Result().Header.Values(requestIDHeader)
				if len(got) != 1 {
					t.Fatalf("%d %s headers, want 1", len(got), requestIDHeader)
				}
				if sent == "web_1.a-B" {
					if got[0] != sent {
						t.Fatalf("id %q, want %q", got[0], sent)
					}
				} else if uuid.Validate(got[0]) != nil {
					t.Fatalf("id %q for %q, want a new UUID", got[0], sent)
				}
				if tc.log == "" {
					if logs.Len() != 0 {
						t.Fatalf("unexpected log: %s", logs.String())
					}
					return
				}
				first, rest, _ := strings.Cut(logs.String(), "\n")
				if l := controlLines(t, rest); len(l) != 1 || l[0]["request_id"] != got[0] {
					t.Fatalf("after the error want one control line with request_id %s, got %q", got[0], rest)
				}
				var line map[string]any
				if err := json.Unmarshal([]byte(first), &line); err != nil {
					t.Fatalf("log line %q: %v", first, err)
				}
				if line["msg"] != tc.log || line["request_id"] != got[0] {
					t.Fatalf("log %v, want %q with request_id %s", line, tc.log, got[0])
				}
				if stack, _ := line["stack"].(string); tc.name == "panic" && !strings.Contains(stack, "requestid_test.go") {
					t.Fatalf("stack does not name the panicking code: %q", stack)
				}
			})
		}
	}
}

func TestRequestIDOnWebSocketUpgrade(t *testing.T) {
	srv := streamServer(t, env{store: storeWith(t, 3)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/api/v1/stream",
		&websocket.DialOptions{HTTPHeader: http.Header{"X-Request-Id": {"ws-1"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.CloseNow() }()
	if got := resp.Header.Get(requestIDHeader); resp.StatusCode != http.StatusSwitchingProtocols || got != "ws-1" {
		t.Fatalf("status %d id %q, want 101 with ws-1", resp.StatusCode, got)
	}
}
