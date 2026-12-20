package httpapi_test

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrt3d-sim/api/internal/auth"
	"github.com/mrt3d-sim/api/internal/auth/authtest"
	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/contracttest"
	"github.com/mrt3d-sim/api/internal/control"
	"github.com/mrt3d-sim/api/internal/httpapi"
)

func authRouter(t *testing.T, v *auth.Verifier, ctrl control.Controller) http.Handler {
	t.Helper()
	h, err := httpapi.NewRouter(httpapi.Deps{
		Store: storeWith(t, 3), Repo: memRepo(t), Control: ctrl, Auth: v,
		AllowedOrigins: testOrigins, ControlOrigins: testOrigins[1:],
	})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func ackAll() *fakeController {
	return &fakeController{result: func(contracts.Command) fakeResult { return fakeResult{} }}
}

// call sends the request with the given headers only.
func call(h http.Handler, method, path, body string, header map[string]string) (int, []byte) {
	req := httptest.NewRequest(method, "http://api.test"+path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w.Code, w.Body.Bytes()
}

// TestFixtureTokens (API-16): the shared tokens of contracts/auth/fixtures, as header and cookie.
func TestFixtureTokens(t *testing.T) {
	dir := filepath.Join(contracttest.ContractsDir(t), "auth", "fixtures")
	keys := httptest.NewServer(http.FileServer(http.Dir(dir)))
	defer keys.Close()
	b, err := os.ReadFile(filepath.Join(dir, "tokens.json"))
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Issuer string
		Tokens map[string]struct {
			Accept bool
			JWT    string
		}
	}
	if err := json.Unmarshal(b, &f); err != nil || len(f.Tokens) == 0 {
		t.Fatalf("tokens.json: %v", err)
	}
	v, err := auth.New(t.Context(), f.Issuer, keys.URL+"/jwks.json", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	for name, tok := range f.Tokens {
		for kind, header := range map[string]map[string]string{
			"bearer": {"Authorization": "Bearer " + tok.JWT},
			"cookie": {"Cookie": "mrt3d_access=" + tok.JWT, "Origin": testOrigins[1]},
		} {
			t.Run(name+"/"+kind, func(t *testing.T) {
				ctrl := ackAll()
				code, body := call(authRouter(t, v, ctrl), "POST", "/api/v1/control/pause", "", header)
				switch {
				case name == "good":
					if code != http.StatusOK || len(ctrl.calls()) != 1 {
						t.Fatalf("status %d, %d commands; body %s", code, len(ctrl.calls()), body)
					}
					return
				case tok.Accept:
					errBody(t, code, body, http.StatusForbidden, contracts.ReasonKeyPermissionDenied)
				default:
					errBody(t, code, body, http.StatusUnauthorized, contracts.ReasonKeyUnauthenticated)
				}
				if n := len(ctrl.calls()); n != 0 {
					t.Fatalf("%d commands sent", n)
				}
			})
		}
	}
}

func TestControlAccess(t *testing.T) {
	v := signer.Verifier()
	if err := v.ApplyEvent(fmt.Appendf(nil, `{"user_id":%q,"security_version":5}`, authtest.UserID)); err != nil {
		t.Fatal(err)
	}
	down, err := auth.New(t.Context(), authtest.Issuer, "http://127.0.0.1:1/", slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	good, old := signer.Sign(5, "sim.control"), signer.Sign(4, "sim.control")
	bearer, cookie := "Bearer "+good, "mrt3d_access="+good
	const broken = "mrt3d_access=x; "
	oldCookie := "mrt3d_access=" + old
	type header = map[string]string
	tests := []struct {
		name   string
		v      *auth.Verifier
		header header
		code   int
		reason contracts.ReasonKey
	}{
		{"nothing", v, nil, 401, "unauthenticated"},
		{"empty bearer", v, header{"Authorization": "Bearer "}, 401, "unauthenticated"},
		{"garbage", v, header{"Authorization": "Bearer x"}, 401, "unauthenticated"},
		{"bearer", v, header{"Authorization": bearer}, 200, ""},
		{"bearer, lower case", v, header{"Authorization": "bearer " + good}, 200, ""},
		{"cookie", v, header{"Cookie": cookie, "Origin": testOrigins[1]}, 200, ""},
		{"cookie without origin", v, header{"Cookie": cookie}, 403, "origin"},
		{"cookie, foreign origin", v, header{"Cookie": cookie, "Origin": "http://evil.example"}, 403, "origin"},
		{"cookie, origin that may only read", v, header{"Cookie": cookie, "Origin": testOrigins[0]}, 403, "origin"},
		{"bearer, origin that may only read", v, header{"Authorization": bearer, "Origin": testOrigins[0]}, 200, ""},
		{"cookie, origin of the host itself", v, header{"Cookie": cookie, "Origin": "http://api.test"}, 403, "origin"},
		{"broken cookie first", v, header{"Cookie": broken + cookie, "Origin": testOrigins[1]}, 200, ""},
		{"empty cookie first", v, header{"Cookie": "mrt3d_access=; " + cookie, "Origin": testOrigins[1]}, 200, ""},
		{"stale cookie first", v, header{"Cookie": oldCookie + "; " + cookie, "Origin": testOrigins[1]}, 200, ""},
		{"broken and stale cookie", v, header{"Cookie": broken + oldCookie, "Origin": testOrigins[1]}, 401, "token_stale"},
		{"stale and broken cookie", v, header{"Cookie": oldCookie + "; " + broken, "Origin": testOrigins[1]}, 401, "token_stale"},
		{"only broken cookies", v, header{"Cookie": broken + broken, "Origin": testOrigins[1]}, 401, "unauthenticated"},
		{"the first good cookie counts", v, header{"Cookie": "mrt3d_access=" + signer.Sign(5) + "; " + cookie, "Origin": testOrigins[1]}, 403, "permission_denied"},
		{"last cookie that is tried", v, header{"Cookie": strings.Repeat(broken, 19) + cookie, "Origin": testOrigins[1]}, 200, ""},
		{"too many cookies", v, header{"Cookie": strings.Repeat(broken, 20) + cookie, "Origin": testOrigins[1]}, 401, "unauthenticated"},
		{"two cookies, foreign origin", v, header{"Cookie": broken + cookie, "Origin": "http://evil.example"}, 403, "origin"},
		{"two cookies, keys unreachable", down, header{"Cookie": broken + cookie, "Origin": testOrigins[1]}, 503, "auth_unavailable"},
		{"bearer wins, good", v, header{"Authorization": bearer, "Cookie": "mrt3d_access=x"}, 200, ""},
		{"bearer wins, bad", v, header{"Authorization": "Bearer x", "Cookie": cookie, "Origin": testOrigins[1]}, 401, "unauthenticated"},
		{"other scheme is no bearer", v, header{"Authorization": "Basic x", "Cookie": cookie, "Origin": testOrigins[1]}, 200, ""},
		{"stale", v, header{"Authorization": "Bearer " + old}, 401, "token_stale"},
		{"other permissions", v, header{"Authorization": "Bearer " + signer.Sign(5, "content.view")}, 403, "permission_denied"},
		{"keys unreachable", down, header{"Authorization": bearer}, 503, "auth_unavailable"},
		{"keys unreachable, no token", down, nil, 401, "unauthenticated"},
		{"not configured", nil, header{"Authorization": bearer}, 503, "auth_unavailable"},
		{"not configured, no token", nil, nil, 503, "auth_unavailable"},
	}
	for _, tc := range tests {
		// A body that passes and one that does not: access is decided first.
		for _, body := range []string{`{"multiplier":10}`, `{"multiplier":0}`} {
			t.Run(tc.name+"/"+body, func(t *testing.T) {
				ctrl := ackAll()
				code, got := call(authRouter(t, tc.v, ctrl), "POST", "/api/v1/control/speed", body, tc.header)
				sent := 0
				switch {
				case tc.code != http.StatusOK:
					errBody(t, code, got, tc.code, tc.reason)
				case body == `{"multiplier":0}`:
					errBody(t, code, got, http.StatusBadRequest, contracts.ReasonKeyInvalidRequest)
				default:
					sent = 1
					okBody(t, code, got, http.StatusOK, "ControlResult", nil)
				}
				if n := len(ctrl.calls()); n != sent {
					t.Fatalf("%d commands sent, want %d", n, sent)
				}
			})
		}
	}
}

// TestControlRateLimit (API-17): a burst of one account ends in 429 without a command, while another account still
// gets through.
func TestControlRateLimit(t *testing.T) {
	ctrl := ackAll()
	h := authRouter(t, signer.Verifier(), ctrl)
	pause := func(token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "http://api.test/api/v1/control/pause", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	token, sent := signer.Sign(1, "sim.control"), 0
	w := pause(token)
	for ; w.Code == http.StatusOK && sent < 1000; w = pause(token) {
		sent++
	}
	errBody(t, w.Code, w.Body.Bytes(), http.StatusTooManyRequests, contracts.ReasonKeyRateLimited)
	if w.Header().Get("Retry-After") != "1" {
		t.Errorf("Retry-After %q", w.Header().Get("Retry-After"))
	}
	if n := len(ctrl.calls()); n != sent || sent < 20 {
		t.Errorf("%d answers 200, %d commands, want at least 20 and the same", sent, n)
	}
	if w := pause(signer.SignFor("019bd3a1-6f0e-7c3a-9d2b-5a1c0e7f4b23", 1, "sim.control")); w.Code != http.StatusOK {
		t.Errorf("other account: %d %s", w.Code, w.Body.Bytes())
	}
}

type unreadable struct{ t *testing.T }

func (u unreadable) Read([]byte) (int, error) {
	u.t.Error("body read")
	return 0, io.EOF
}

// TestRefusedBeforeBody: nobody without access makes the api read a body.
func TestRefusedBeforeBody(t *testing.T) {
	for name, token := range map[string]string{"no token": "", "no permission": signer.Sign(1)} {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest("POST", "http://api.test/api/v1/control/speed", unreadable{t})
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+token)
			w := httptest.NewRecorder()
			authRouter(t, signer.Verifier(), ackAll()).ServeHTTP(w, req)
			if w.Code != http.StatusUnauthorized && w.Code != http.StatusForbidden {
				t.Fatalf("status %d", w.Code)
			}
		})
	}
}

// TestContractProtectsEveryControl: the contract names sim.control for all nine control operations
// and for nothing else, and the router follows it.
func TestContractProtectsEveryControl(t *testing.T) {
	spec, err := contracts.GetSpec()
	if err != nil {
		t.Fatal(err)
	}
	protected := 0
	for path, item := range spec.Paths.Map() {
		for method, op := range item.Operations() {
			isControl := strings.HasPrefix(path, "/api/v1/control/")
			if !isControl {
				if op.Security != nil || len(spec.Security) != 0 {
					t.Errorf("%s %s is not public", method, path)
				}
				continue
			}
			protected++
			b, err := json.Marshal(op.Security)
			if err != nil || string(b) != `[{"session":["sim.control"]},{"bearer":["sim.control"]}]` {
				t.Errorf("%s %s: security %s (%v)", method, path, b, err)
			}
		}
	}
	if eps := endpoints(); protected != 9 || len(eps) != 9 {
		t.Fatalf("%d control operations in the contract, %d in endpoints(), want 9", protected, len(eps))
	}
	for _, ep := range endpoints() {
		ctrl := ackAll()
		code, body := call(authRouter(t, signer.Verifier(), ctrl), ep.method, ep.path, ep.body, nil)
		errBody(t, code, body, http.StatusUnauthorized, contracts.ReasonKeyUnauthenticated)
		if len(ctrl.calls()) != 0 {
			t.Errorf("%s sent a command", ep.name)
		}
		code, body = call(authRouter(t, nil, control.Replay{}), ep.method, ep.path, ep.body, nil)
		errBody(t, code, body, http.StatusConflict, contracts.ReasonKeyReplayMode)
	}
	for _, path := range []string{"/healthz", "/readyz", "/api/v1/state", "/api/v1/stations", "/api/v1/stations/BHI/facilities",
		"/api/v1/stations/BHI/timetable?day_type=weekday", "/api/v1/alerts"} {
		if code, body := call(authRouter(t, nil, ackAll()), "GET", path, "", nil); code != http.StatusOK {
			t.Errorf("GET %s without a token: %d %s", path, code, body)
		}
	}
}
