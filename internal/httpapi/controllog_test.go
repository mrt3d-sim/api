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

	"github.com/mrt3d-sim/api/internal/auth/authtest"
	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/control"
	"github.com/mrt3d-sim/api/internal/httpapi"
	"github.com/mrt3d-sim/api/internal/logging"
)

// controlLines returns the control-call lines of logs.
func controlLines(t *testing.T, logs string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for l := range strings.Lines(logs) {
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("log line %q: %v", l, err)
		}
		if m["msg"] == "control call" {
			out = append(out, m)
		}
	}
	return out
}

// TestControlCallLogged (decision 201): every outcome of a control call gives exactly one line
// with the reason key of the response, and nothing of the request's body or parameters.
func TestControlCallLogged(t *testing.T) {
	fail := func(err error) control.Controller {
		return &fakeController{result: func(contracts.Command) fakeResult { return fakeResult{err: err} }}
	}
	ack := &fakeController{result: func(contracts.Command) fakeResult { return fakeResult{} }}
	panics := &fakeController{result: func(contracts.Command) fakeResult { panic("boom") }}
	unused := &fakeController{}
	reject := &control.RejectError{Reject: contracts.CommandReject{Reason: contracts.ReasonKeyUnknownFacility}}
	const incidents, outage = "/api/v1/control/incidents", `{"type":"facility_out_of_service","facility_id":"ESC-P9"}`
	tests := []struct {
		name, method, path, body, origin string
		ctrl                             control.Controller
		lines                            int
		code                             int
		command, result                  string
	}{
		{"ack", "POST", "/api/v1/control/pause", "", "", ack, 3, 200, "pause", "ack"},
		{"created", "POST", incidents, outage, "", ack, 3, 201, "inject_incident", "ack"},
		{"reject", "POST", incidents, outage, "", fail(reject), 3, 422, "inject_incident", "unknown_facility"},
		{"timeout", "POST", "/api/v1/control/pause", "", "", fail(control.ErrTimeout), 3, 504, "pause", "simulator_timeout"},
		{"broker down", "POST", "/api/v1/control/pause", "", "", fail(control.ErrBrokerUnavailable), 3, 503, "pause", "broker_unavailable"},
		{"client gone", "POST", "/api/v1/control/pause", "", "", fail(context.Canceled), 3, 499, "pause", "client_closed"},
		{"internal error", "POST", "/api/v1/control/pause", "", "", fail(errors.New("x")), 3, 500, "pause", "internal_error"},
		{"panic", "POST", "/api/v1/control/pause", "", "", panics, 3, 500, "pause", "internal_error"},
		{"invalid body", "POST", incidents, `{"type":"facility_out_of_service","facility_id":"ESC-P9","x":1}`, "", unused, 3, 400, "inject_incident", "invalid_request"},
		{"oversize body", "POST", incidents, outage + strings.Repeat(" ", 70*1024), "", unused, 3, 400, "inject_incident", "invalid_request"},
		{"replay", "POST", "/api/v1/control/reset", "", "", control.Replay{}, 3, 409, "reset", "replay_mode"},
		{"no state", "DELETE", incidents + "/inc-0001", "", "", unused, 0, 503, "clear_incident", "state_unavailable"},
		{"unknown incident", "DELETE", incidents + "/inc-9999", "", "", unused, 3, 404, "clear_incident", "not_found"},
		{"origin refused", "POST", "/api/v1/control/pause", "", "http://evil.example", unused, 3, 403, "pause", "origin"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			h, err := httpapi.NewRouter(httpapi.Deps{
				Store: storeWith(t, tc.lines), Repo: memRepo(t), Control: tc.ctrl, Auth: signer.Verifier(),
				AllowedOrigins: testOrigins, Log: logging.New(&logs),
			})
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(tc.method, "http://api.test"+tc.path, strings.NewReader(tc.body))
			req.Header.Set("X-Request-ID", "ctl-1")
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			req.Header.Set("Authorization", "Bearer "+signer.Sign(1, "sim.control"))
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != tc.code {
				t.Fatalf("status %d, want %d; body %s", w.Code, tc.code, w.Body.Bytes())
			}
			lines := controlLines(t, logs.String())
			if len(lines) != 1 {
				t.Fatalf("%d control lines, want 1: %s", len(lines), logs.String())
			}
			l := lines[0]
			if l["level"] != "INFO" || l["command"] != tc.command || l["result"] != tc.result || l["request_id"] != "ctl-1" {
				t.Errorf("line %v, want %s %s with the request id", l, tc.command, tc.result)
			}
			if ms, ok := l["duration_ms"].(float64); !ok || ms < 0 {
				t.Errorf("duration_ms %v", l["duration_ms"])
			}
			user := authtest.Login
			if tc.name == "replay" || tc.name == "origin refused" || tc.name == "oversize body" {
				user = "" // answered before the token is read
			}
			if l["user"] != user {
				t.Errorf("user %v, want %q", l["user"], user)
			}
			if len(l) != 9 { // ts, level, service, msg, command, result, user, duration_ms, request_id
				t.Errorf("unexpected fields: %v", l)
			}
			if s := logs.String(); strings.Contains(s, "ESC-P9") || strings.Contains(s, "inc-") || strings.Contains(s, "eyJ") {
				t.Errorf("log quotes the request: %s", s)
			}
		})
	}
}

// TestControlCallNamesEveryCommand: every control route of the contract logs its own command;
// other routes and preflights log no control line.
func TestControlCallNamesEveryCommand(t *testing.T) {
	var logs bytes.Buffer
	h, err := httpapi.NewRouter(httpapi.Deps{
		Store: storeWith(t, 3), Repo: memRepo(t), Control: control.Replay{},
		AllowedOrigins: testOrigins, Log: logging.New(&logs),
	})
	if err != nil {
		t.Fatal(err)
	}
	routes := 0
	for _, r := range h.Routes() {
		if strings.HasPrefix(r.Path, "/api/v1/control/") {
			routes++
		}
	}
	if eps := endpoints(); len(eps) != routes {
		t.Fatalf("%d control routes, %d in endpoints()", routes, len(eps))
	}
	for _, ep := range endpoints() {
		logs.Reset()
		do(t, h, ep.method, ep.path, ep.body)
		if l := controlLines(t, logs.String()); len(l) != 1 || l[0]["command"] != string(ep.command) {
			t.Errorf("%s %s logged %v, want one line for %s", ep.method, ep.path, l, ep.command)
		}
	}
	logs.Reset()
	do(t, h, http.MethodGet, "/api/v1/state", "")
	do(t, h, http.MethodGet, "/api/v1/control/pause", "")
	do(t, h, http.MethodOptions, "/api/v1/control/pause", "")
	if logs.Len() != 0 {
		t.Errorf("unexpected log: %s", logs.String())
	}
}
