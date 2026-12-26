package httpapi_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/mrt3d-sim/api/internal/auth/authtest"
	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/contracttest"
	"github.com/mrt3d-sim/api/internal/control"
	"github.com/mrt3d-sim/api/internal/events"
	"github.com/mrt3d-sim/api/internal/httpapi"
	"github.com/mrt3d-sim/api/internal/refdata"
	"github.com/mrt3d-sim/api/internal/state"
)

// signer plays auth for every router of this package.
var signer = authtest.New()

func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	os.Exit(m.Run())
}

var testOrigins = []string{"http://localhost:4321", "http://localhost:5173"}

func miniEvents(t testing.TB) []events.Event {
	t.Helper()
	f, err := os.Open(filepath.Join("..", "..", "testdata", "mini.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var evs []events.Event
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		ev, err := events.Decode(sc.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		evs = append(evs, ev)
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return evs
}

// storeWith returns a store with the first n mini fixture lines applied.
func storeWith(t testing.TB, n int) *state.Store {
	t.Helper()
	s := state.NewStore()
	for _, ev := range miniEvents(t)[:n] {
		s.Apply(ev)
	}
	return s
}

func memRepo(t testing.TB) *refdata.Memory {
	t.Helper()
	seed, err := refdata.LoadSeed()
	if err != nil {
		t.Fatal(err)
	}
	return refdata.NewMemory(seed)
}

type fakeResult struct {
	ack contracts.CommandAck
	err error
}

type fakeController struct {
	mu     sync.Mutex
	result func(cmd contracts.Command) fakeResult
	sent   []contracts.Command
}

func (f *fakeController) Send(_ context.Context, cmd contracts.Command) (contracts.CommandAck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sent = append(f.sent, cmd)
	if f.result == nil {
		return contracts.CommandAck{}, control.ErrBrokerUnavailable
	}
	r := f.result(cmd)
	return r.ack, r.err
}

func (f *fakeController) calls() []contracts.Command {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]contracts.Command(nil), f.sent...)
}

type env struct {
	store *state.Store
	repo  *refdata.Memory
	ctrl  control.Controller
	ready func(context.Context) contracts.Readiness
	hold  time.Duration
}

func newRouter(t testing.TB, e env) http.Handler {
	t.Helper()
	if e.store == nil {
		e.store = state.NewStore()
	}
	if e.repo == nil {
		e.repo = memRepo(t)
	}
	if e.ctrl == nil {
		e.ctrl = &fakeController{}
	}
	r, err := httpapi.NewRouter(httpapi.Deps{
		Store:             e.store,
		Repo:              e.repo,
		Control:           e.ctrl,
		Auth:              signer.Verifier(),
		Ready:             e.ready,
		AllowedOrigins:    testOrigins,
		StreamHoldTimeout: e.hold,
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// do sends the request of a person who may control the simulation.
func do(t testing.TB, h http.Handler, method, path, body string) (int, []byte) {
	t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, "http://api.test"+path, rd)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", "Bearer "+signer.Sign(1, "sim.control"))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w.Code, w.Body.Bytes()
}

func errBody(t testing.TB, code int, body []byte, wantCode int, reason contracts.ReasonKey) contracts.ErrorBody {
	t.Helper()
	if code != wantCode {
		t.Fatalf("status %d, want %d; body %s", code, wantCode, body)
	}
	contracttest.Validate(t, "ErrorBody", body)
	var eb contracts.ErrorBody
	if err := json.Unmarshal(body, &eb); err != nil {
		t.Fatal(err)
	}
	if eb.Reason != reason {
		t.Fatalf("reason %q, want %q; body %s", eb.Reason, reason, body)
	}
	return eb
}

func okBody(t testing.TB, code int, body []byte, wantCode int, schema string, v any) {
	t.Helper()
	if code != wantCode {
		t.Fatalf("status %d, want %d; body %s", code, wantCode, body)
	}
	contracttest.Validate(t, schema, body)
	if v != nil {
		if err := json.Unmarshal(body, v); err != nil {
			t.Fatal(err)
		}
	}
}

func TestHealthz(t *testing.T) {
	h := newRouter(t, env{})
	code, body := do(t, h, http.MethodGet, "/healthz", "")
	okBody(t, code, body, http.StatusOK, "Health", nil)
	if strings.TrimSpace(string(body)) != `{"status":"ok"}` {
		t.Fatalf("body %s", body)
	}
}

func check(v contracts.ReadinessCheck) func(context.Context) contracts.ReadinessCheck {
	return func(context.Context) contracts.ReadinessCheck { return v }
}

func TestReadyz(t *testing.T) {
	ok, fail, skip := contracts.ReadinessCheckOk, contracts.ReadinessCheckFail, contracts.ReadinessCheckSkipped
	tests := []struct {
		name             string
		pg, mq, snap     contracts.ReadinessCheck
		wantCode         int
		wantStatus       contracts.ReadinessStatus
		wantRabbitmqFail bool
	}{
		{"all ok", ok, ok, ok, http.StatusOK, contracts.Ready, false},
		{"rabbitmq fail", ok, fail, ok, http.StatusServiceUnavailable, contracts.NotReady, true},
		{"skipped counts as ready", skip, skip, ok, http.StatusOK, contracts.Ready, false},
		{"snapshot fail", ok, ok, fail, http.StatusServiceUnavailable, contracts.NotReady, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ready := httpapi.Readiness(map[string]func(context.Context) contracts.ReadinessCheck{
				"postgres": check(tc.pg), "rabbitmq": check(tc.mq), "snapshot": check(tc.snap),
			})
			h := newRouter(t, env{ready: ready})
			code, body := do(t, h, http.MethodGet, "/readyz", "")
			var r contracts.Readiness
			okBody(t, code, body, tc.wantCode, "Readiness", &r)
			if r.Status != tc.wantStatus {
				t.Fatalf("status %q, want %q", r.Status, tc.wantStatus)
			}
			if r.Checks.Postgres != tc.pg || r.Checks.Rabbitmq != tc.mq || r.Checks.Snapshot != tc.snap {
				t.Fatalf("checks %+v", r.Checks)
			}
		})
	}

	t.Run("snapshot check follows store availability", func(t *testing.T) {
		evs := miniEvents(t)
		store := storeWith(t, 2)
		ready := httpapi.Readiness(map[string]func(context.Context) contracts.ReadinessCheck{
			"postgres": check(ok), "rabbitmq": check(ok), "snapshot": httpapi.SnapshotCheck(store),
		})
		h := newRouter(t, env{store: store, ready: ready})
		steps := []struct {
			name     string
			apply    *events.Event
			wantCode int
			wantSnap contracts.ReadinessCheck
		}{
			{"cached", nil, http.StatusOK, ok},
			{"after gap", &evs[4], http.StatusServiceUnavailable, fail},
			{"after next snapshot", &evs[6], http.StatusOK, ok},
		}
		for _, st := range steps {
			if st.apply != nil {
				store.Apply(*st.apply)
			}
			code, body := do(t, h, http.MethodGet, "/readyz", "")
			var r contracts.Readiness
			okBody(t, code, body, st.wantCode, "Readiness", &r)
			if r.Checks.Snapshot != st.wantSnap {
				t.Fatalf("%s: snapshot %q, want %q", st.name, r.Checks.Snapshot, st.wantSnap)
			}
		}
	})
}

func TestGetState(t *testing.T) {
	tests := []struct {
		name    string
		lines   int
		code    int
		wantSeq int64
	}{
		{"no state", 0, http.StatusServiceUnavailable, 0},
		{"after snapshot", 1, http.StatusOK, 0},
		{"after deltas", 4, http.StatusOK, 3},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newRouter(t, env{store: storeWith(t, tc.lines)})
			code, body := do(t, h, http.MethodGet, "/api/v1/state", "")
			if tc.code != http.StatusOK {
				errBody(t, code, body, tc.code, contracts.ReasonKeyStateUnavailable)
				return
			}
			var s contracts.Snapshot
			okBody(t, code, body, http.StatusOK, "Snapshot", &s)
			if s.Seq != tc.wantSeq {
				t.Fatalf("seq %d, want %d", s.Seq, tc.wantSeq)
			}
		})
	}
}

func TestAPI18_StateWithHistory(t *testing.T) {
	evs := miniEvents(t)
	raw, err := os.ReadFile(filepath.Join(contracttest.ContractsDir(t), "fixtures", "bhi-weekday-am-peak.history.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &evs[0].Snapshot.History); err != nil {
		t.Fatal(err)
	}
	known, old := state.NewStore(), storeWith(t, 2)
	known.Apply(evs[0])
	for _, tc := range []struct {
		name, query string
		store       *state.Store
		want        bool
	}{
		{"asked for", "?history=true", known, true},
		{"not asked for", "", known, false},
		{"refused", "?history=false", known, false},
		{"from a simulator that sends none", "?history=true", old, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, body := do(t, newRouter(t, env{store: tc.store}), http.MethodGet, "/api/v1/state"+tc.query, "")
			var s contracts.Snapshot
			okBody(t, code, body, http.StatusOK, "Snapshot", &s)
			if (s.History != nil) != tc.want {
				t.Fatalf("history = %v, want %v: %s", s.History != nil, tc.want, body)
			}
		})
	}
	code, body := do(t, newRouter(t, env{store: known}), http.MethodGet, "/api/v1/state?history=yes", "")
	errBody(t, code, body, http.StatusBadRequest, contracts.ReasonKeyInvalidRequest)
	code, body = do(t, newRouter(t, env{}), http.MethodGet, "/api/v1/state?history=true", "")
	errBody(t, code, body, http.StatusServiceUnavailable, contracts.ReasonKeyStateUnavailable)
}

func TestReference(t *testing.T) {
	h := newRouter(t, env{})
	tests := []struct {
		name   string
		path   string
		code   int
		schema string
		count  func(body []byte) int
		want   int
		reason contracts.ReasonKey
	}{
		{name: "stations", path: "/api/v1/stations", code: 200, schema: "StationList",
			count: func(b []byte) int { var v contracts.StationList; _ = json.Unmarshal(b, &v); return len(v.Stations) }, want: 1},
		{name: "facilities BHI", path: "/api/v1/stations/BHI/facilities", code: 200, schema: "FacilityList",
			count: func(b []byte) int { var v contracts.FacilityList; _ = json.Unmarshal(b, &v); return len(v.Facilities) }, want: 20},
		{name: "facilities XYZ", path: "/api/v1/stations/XYZ/facilities", code: 404, reason: contracts.ReasonKeyNotFound},
		{name: "facilities bhi", path: "/api/v1/stations/bhi/facilities", code: 400, reason: contracts.ReasonKeyInvalidRequest},
		{name: "timetable weekday", path: "/api/v1/stations/BHI/timetable?day_type=weekday", code: 200, schema: "Timetable",
			count: func(b []byte) int { var v contracts.Timetable; _ = json.Unmarshal(b, &v); return len(v.Departures) }, want: 142},
		{name: "timetable weekend", path: "/api/v1/stations/BHI/timetable?day_type=weekend_holiday", code: 200, schema: "Timetable",
			count: func(b []byte) int { var v contracts.Timetable; _ = json.Unmarshal(b, &v); return len(v.Departures) }, want: 109},
		{name: "timetable XYZ", path: "/api/v1/stations/XYZ/timetable?day_type=weekday", code: 404, reason: contracts.ReasonKeyNotFound},
		{name: "timetable missing day_type", path: "/api/v1/stations/BHI/timetable", code: 400, reason: contracts.ReasonKeyInvalidRequest},
		{name: "timetable sunday", path: "/api/v1/stations/BHI/timetable?day_type=sunday", code: 400, reason: contracts.ReasonKeyInvalidRequest},
		{name: "unknown route", path: "/api/v1/nope", code: 404, reason: contracts.ReasonKeyNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code, body := do(t, h, http.MethodGet, tc.path, "")
			if tc.reason != "" {
				errBody(t, code, body, tc.code, tc.reason)
				return
			}
			okBody(t, code, body, tc.code, tc.schema, nil)
			if got := tc.count(body); got != tc.want {
				t.Fatalf("count %d, want %d", got, tc.want)
			}
		})
	}
}

func TestAlerts(t *testing.T) {
	repo := memRepo(t)
	base := time.Date(2026, 11, 20, 1, 0, 0, 0, time.UTC)
	var recs []refdata.AlertEventRecord
	for i := 0; i < 60; i++ {
		recs = append(recs, refdata.AlertEventRecord{
			Kind: "raised",
			Alert: contracts.Alert{
				Id:  fmt.Sprintf("alr-%04d", i),
				Key: "alert.platform_crowded", Params: map[string]string{"track": "1"},
				Severity: contracts.Warning, Subject: contracts.AlertSubject{Kind: "platform", Id: "1"},
				RaisedAt: "07:00:00",
			},
			RecordedAt: base.Add(time.Duration(i) * time.Second),
		})
	}
	if err := repo.RecordAlertEvents(context.Background(), recs); err != nil {
		t.Fatal(err)
	}
	h := newRouter(t, env{repo: repo})
	tests := []struct {
		name   string
		query  string
		code   int
		want   int
		reason contracts.ReasonKey
	}{
		{"limit 0", "?limit=0", 400, 0, contracts.ReasonKeyInvalidRequest},
		{"limit 201", "?limit=201", 400, 0, contracts.ReasonKeyInvalidRequest},
		{"limit abc", "?limit=abc", 400, 0, contracts.ReasonKeyInvalidRequest},
		{"default", "", 200, 50, ""},
		{"limit 5", "?limit=5", 200, 5, ""},
		{"limit 200", "?limit=200", 200, 60, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code, body := do(t, h, http.MethodGet, "/api/v1/alerts"+tc.query, "")
			if tc.reason != "" {
				errBody(t, code, body, tc.code, tc.reason)
				return
			}
			var hist contracts.AlertHistory
			okBody(t, code, body, tc.code, "AlertHistory", &hist)
			if len(hist.Events) != tc.want {
				t.Fatalf("events %d, want %d", len(hist.Events), tc.want)
			}
			if !hist.Events[0].RecordedAt.Equal(base.Add(59 * time.Second)) {
				t.Fatalf("first event %v is not the newest", hist.Events[0].RecordedAt)
			}
			for i := 1; i < len(hist.Events); i++ {
				if hist.Events[i].RecordedAt.After(hist.Events[i-1].RecordedAt) {
					t.Fatalf("event %d newer than event %d", i, i-1)
				}
			}
		})
	}
}

func TestValidation(t *testing.T) {
	tests := []struct {
		name     string
		method   string
		path     string
		body     string
		wantPath string
		wantKey  string
	}{
		{"multiplier 0", "POST", "/api/v1/control/speed", `{"multiplier":0}`, "/multiplier", "minimum"},
		{"multiplier 61", "POST", "/api/v1/control/speed", `{"multiplier":61}`, "/multiplier", "maximum"},
		{"multiplier string", "POST", "/api/v1/control/speed", `{"multiplier":"5"}`, "/multiplier", "type"},
		{"missing multiplier", "POST", "/api/v1/control/speed", `{}`, "/multiplier", "required"},
		{"jump 25:00:00", "POST", "/api/v1/control/jump", `{"time":"25:00:00"}`, "/time", "pattern"},
		{"facility pattern", "POST", "/api/v1/control/incidents", `{"type":"facility_out_of_service","facility_id":"ESCALATOR"}`, "/facility_id", "pattern"},
		{"delay 0", "POST", "/api/v1/control/incidents", `{"type":"train_delay","delay_minutes":0}`, "/delay_minutes", "minimum"},
		{"extra property", "POST", "/api/v1/control/speed", `{"multiplier":5,"turbo":true}`, "/turbo", "additionalProperties"},
		{"day type sunday", "POST", "/api/v1/control/day-type", `{"day_type":"sunday"}`, "/day_type", "enum"},
		{"reset missing seed", "POST", "/api/v1/control/reset", `{"day_type":"weekday","time":"06:55:00","multiplier":1}`, "/seed", "required"},
		{"non-JSON body", "POST", "/api/v1/control/speed", `multiplier=5`, "", ""},
		{"empty body", "POST", "/api/v1/control/jump", ``, "", "required"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := &fakeController{}
			h := newRouter(t, env{store: storeWith(t, 3), ctrl: ctrl})
			code, body := do(t, h, tc.method, tc.path, tc.body)
			eb := errBody(t, code, body, http.StatusBadRequest, contracts.ReasonKeyInvalidRequest)
			if eb.Details == nil || len(*eb.Details) == 0 {
				t.Fatalf("no details: %s", body)
			}
			d := (*eb.Details)[0]
			if tc.wantKey != "" && (d.Path != tc.wantPath || d.Reason != tc.wantKey) {
				t.Fatalf("details[0] = %+v, want path %q reason %q", d, tc.wantPath, tc.wantKey)
			}
			if n := len(ctrl.calls()); n != 0 {
				t.Fatalf("controller called %d times", n)
			}
		})
	}
}

type endpoint struct {
	name    string
	method  string
	path    string
	body    string
	command contracts.CommandName
	created bool
	rebuild bool
	check   func(t *testing.T, cmd contracts.Command)
}

func endpoints() []endpoint {
	return []endpoint{
		{"speed", "POST", "/api/v1/control/speed", `{"multiplier":10}`, contracts.CommandNameSetSpeed, false, false,
			func(t *testing.T, c contracts.Command) {
				v, err := c.AsSetSpeedCommand()
				if err != nil || v.Multiplier != 10 || v.Command != contracts.SetSpeedCommandCommandSetSpeed {
					t.Fatalf("command %+v err %v", v, err)
				}
			}},
		{"pause", "POST", "/api/v1/control/pause", ``, contracts.CommandNamePause, false, false, nil},
		{"resume", "POST", "/api/v1/control/resume", ``, contracts.CommandNameResume, false, false, nil},
		{"realtime", "POST", "/api/v1/control/realtime", ``, contracts.CommandNameReturnToRealtime, false, true, nil},
		{"jump", "POST", "/api/v1/control/jump", `{"time":"07:25:00"}`, contracts.CommandNameJump, false, true,
			func(t *testing.T, c contracts.Command) {
				v, err := c.AsJumpCommand()
				if err != nil || v.Time != "07:25:00" {
					t.Fatalf("command %+v err %v", v, err)
				}
			}},
		{"day-type", "POST", "/api/v1/control/day-type", `{"day_type":"weekend_holiday"}`, contracts.CommandNameSetDayType, false, true,
			func(t *testing.T, c contracts.Command) {
				v, err := c.AsSetDayTypeCommand()
				if err != nil || v.DayType != contracts.WeekendHoliday {
					t.Fatalf("command %+v err %v", v, err)
				}
			}},
		{"inject", "POST", "/api/v1/control/incidents", `{"type":"facility_out_of_service","facility_id":"ESC-P9"}`, contracts.CommandNameInjectIncident, true, false,
			func(t *testing.T, c contracts.Command) {
				v, err := c.AsInjectIncidentCommand()
				if err != nil {
					t.Fatal(err)
				}
				spec, err := v.Incident.AsFacilityOutageSpec()
				if err != nil || spec.FacilityId != "ESC-P9" || spec.Type != contracts.FacilityOutageSpecTypeFacilityOutOfService {
					t.Fatalf("incident %+v err %v", spec, err)
				}
			}},
		{"clear", "DELETE", "/api/v1/control/incidents/inc-0001", ``, contracts.CommandNameClearIncident, false, false,
			func(t *testing.T, c contracts.Command) {
				v, err := c.AsClearIncidentCommand()
				if err != nil || v.IncidentId != "inc-0001" {
					t.Fatalf("command %+v err %v", v, err)
				}
			}},
		{"reset", "POST", "/api/v1/control/reset", `{"seed":42,"day_type":"weekday","time":"06:55:00","multiplier":1}`, contracts.CommandNameReset, false, true,
			func(t *testing.T, c contracts.Command) {
				v, err := c.AsResetCommand()
				if err != nil || v.Seed != 42 || v.DayType != contracts.Weekday || v.Time != "06:55:00" || v.Multiplier != 1 {
					t.Fatalf("command %+v err %v", v, err)
				}
			}},
	}
}

func correlationID(t *testing.T, cmd contracts.Command) uuid.UUID {
	t.Helper()
	b, err := json.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	var head struct {
		Command       contracts.CommandName `json:"command"`
		CorrelationID string                `json:"correlation_id"`
	}
	if err := json.Unmarshal(b, &head); err != nil {
		t.Fatal(err)
	}
	id, err := uuid.Parse(head.CorrelationID)
	if err != nil {
		t.Fatalf("correlation_id %q: %v", head.CorrelationID, err)
	}
	return id
}

func commandName(t *testing.T, cmd contracts.Command) contracts.CommandName {
	t.Helper()
	d, err := cmd.Discriminator()
	if err != nil {
		t.Fatal(err)
	}
	return contracts.CommandName(d)
}

// equalSnapshot returns a snapshot event equal to the store's cache with the given seq.
func equalSnapshot(t testing.TB, s *state.Store, seq int64) events.Event {
	t.Helper()
	cur, ok := s.Current()
	if !ok {
		t.Fatal("store has no state")
	}
	cur.Seq = seq
	cur.EmittedAt = cur.EmittedAt.Add(time.Second)
	raw, err := json.Marshal(cur)
	if err != nil {
		t.Fatal(err)
	}
	ev, err := events.Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestControlMapping(t *testing.T) {
	const ackSeq = 2
	outcomes := []string{"ack", "reject", "timeout", "broker"}
	for _, ep := range endpoints() {
		for _, outcome := range outcomes {
			t.Run(ep.name+"/"+outcome, func(t *testing.T) {
				store := storeWith(t, 3)
				ctrl := &fakeController{result: func(cmd contracts.Command) fakeResult {
					var head struct {
						CorrelationID uuid.UUID `json:"correlation_id"`
					}
					b, _ := json.Marshal(cmd)
					_ = json.Unmarshal(b, &head)
					name, _ := cmd.Discriminator()
					switch outcome {
					case "ack":
						seq := int64(ackSeq)
						ack := contracts.CommandAck{Status: contracts.CommandAckStatusAck, Command: contracts.CommandName(name), CorrelationId: head.CorrelationID, Seq: &seq}
						if name == string(contracts.CommandNameInjectIncident) {
							id := "inc-0042"
							ack.IncidentId = &id
						}
						return fakeResult{ack: ack}
					case "reject":
						return fakeResult{err: &control.RejectError{Reject: contracts.CommandReject{
							Status: contracts.Reject, Command: contracts.CommandName(name), CorrelationId: head.CorrelationID,
							Reason: contracts.ReasonKeyIncidentAlreadyActive,
						}}}
					case "timeout":
						return fakeResult{err: control.ErrTimeout}
					default:
						return fakeResult{err: control.ErrBrokerUnavailable}
					}
				}}
				h := newRouter(t, env{store: store, ctrl: ctrl})
				code, body := do(t, h, ep.method, ep.path, ep.body)

				calls := ctrl.calls()
				if len(calls) != 1 {
					t.Fatalf("controller called %d times; status %d body %s", len(calls), code, body)
				}
				cmd := calls[0]
				if got := commandName(t, cmd); got != ep.command {
					t.Fatalf("command %q, want %q", got, ep.command)
				}
				cid := correlationID(t, cmd)
				if cid.Version() != 4 {
					t.Fatalf("correlation_id %s is not a random UUID", cid)
				}
				if ep.check != nil {
					ep.check(t, cmd)
				}

				switch outcome {
				case "ack":
					want := http.StatusOK
					if ep.created {
						want = http.StatusCreated
					}
					var res contracts.ControlResult
					okBody(t, code, body, want, "ControlResult", &res)
					if res.Status != contracts.ControlResultStatusAck || res.Command != ep.command || res.CorrelationId != cid {
						t.Fatalf("result %+v", res)
					}
					if ep.created && (res.IncidentId == nil || *res.IncidentId != "inc-0042") {
						t.Fatalf("incident_id %v", res.IncidentId)
					}
					out := store.Apply(equalSnapshot(t, store, ackSeq))
					wantOut := state.Replaced
					if ep.rebuild {
						wantOut = state.Forwarded
					}
					if out != wantOut {
						t.Fatalf("equal snapshot at ack seq: outcome %v, want %v (MarkRebuild expected %v)", out, wantOut, ep.rebuild)
					}
				case "reject":
					eb := errBody(t, code, body, http.StatusUnprocessableEntity, contracts.ReasonKeyIncidentAlreadyActive)
					if eb.CorrelationId == nil || *eb.CorrelationId != cid {
						t.Fatalf("correlation_id %v, want %s", eb.CorrelationId, cid)
					}
				case "timeout":
					eb := errBody(t, code, body, http.StatusGatewayTimeout, contracts.ReasonKeySimulatorTimeout)
					if eb.CorrelationId == nil || *eb.CorrelationId != cid {
						t.Fatalf("correlation_id %v, want %s", eb.CorrelationId, cid)
					}
				case "broker":
					errBody(t, code, body, http.StatusServiceUnavailable, contracts.ReasonKeyBrokerUnavailable)
				}
			})
		}
	}
}

func TestTrainDelayPastServiceEndReject(t *testing.T) {
	ctrl := &fakeController{result: func(contracts.Command) fakeResult {
		return fakeResult{err: &control.RejectError{Reject: contracts.CommandReject{
			Status: contracts.Reject, Command: contracts.CommandNameInjectIncident, Reason: contracts.ReasonKeyDelayPastServiceEnd,
		}}}
	}}
	h := newRouter(t, env{store: storeWith(t, 3), ctrl: ctrl})
	code, body := do(t, h, "POST", "/api/v1/control/incidents", `{"type":"train_delay","delay_minutes":60}`)
	eb := errBody(t, code, body, http.StatusUnprocessableEntity, "delay_past_service_end")
	calls := ctrl.calls()
	if len(calls) != 1 {
		t.Fatalf("controller called %d times", len(calls))
	}
	if cid := correlationID(t, calls[0]); eb.CorrelationId == nil || *eb.CorrelationId != cid {
		t.Fatalf("correlation_id %v, want %s", eb.CorrelationId, cid)
	}
}

func TestControlAckWithoutSeqSkipsRebuild(t *testing.T) {
	store := storeWith(t, 3)
	ctrl := &fakeController{result: func(cmd contracts.Command) fakeResult {
		return fakeResult{ack: contracts.CommandAck{Status: contracts.CommandAckStatusAck, Command: contracts.CommandNameJump}}
	}}
	h := newRouter(t, env{store: store, ctrl: ctrl})
	code, body := do(t, h, "POST", "/api/v1/control/jump", `{"time":"07:25:00"}`)
	okBody(t, code, body, http.StatusOK, "ControlResult", nil)
	if out := store.Apply(equalSnapshot(t, store, 2)); out != state.Replaced {
		t.Fatalf("outcome %v, want replaced", out)
	}
}

func TestControlReplayMode(t *testing.T) {
	cases := append(endpoints(), endpoint{name: "invalid body", method: "POST", path: "/api/v1/control/speed", body: `{"multiplier":0}`},
		endpoint{name: "non-JSON", method: "POST", path: "/api/v1/control/jump", body: `nope`},
		endpoint{name: "unknown incident", method: "DELETE", path: "/api/v1/control/incidents/inc-9999"})
	for _, ep := range cases {
		t.Run(ep.name, func(t *testing.T) {
			h := newRouter(t, env{store: storeWith(t, 3), ctrl: control.Replay{}})
			code, body := do(t, h, ep.method, ep.path, ep.body)
			errBody(t, code, body, http.StatusConflict, contracts.ReasonKeyReplayMode)
		})
	}
}

func TestClearIncidentUnknown(t *testing.T) {
	tests := []struct {
		name   string
		lines  int
		id     string
		code   int
		reason contracts.ReasonKey
	}{
		{"unknown id", 3, "inc-9999", http.StatusNotFound, contracts.ReasonKeyNotFound},
		{"cleared id", 5, "inc-0001", http.StatusNotFound, contracts.ReasonKeyNotFound},
		{"no state", 0, "inc-0001", http.StatusServiceUnavailable, contracts.ReasonKeyStateUnavailable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := &fakeController{}
			h := newRouter(t, env{store: storeWith(t, tc.lines), ctrl: ctrl})
			code, body := do(t, h, http.MethodDelete, "/api/v1/control/incidents/"+tc.id, "")
			errBody(t, code, body, tc.code, tc.reason)
			if n := len(ctrl.calls()); n != 0 {
				t.Fatalf("controller called %d times", n)
			}
		})
	}
}

func TestCORS(t *testing.T) {
	h := newRouter(t, env{})
	tests := []struct {
		name      string
		origin    string
		code      int
		allowOrig string
	}{
		{"listed origin", "http://localhost:5173", http.StatusNoContent, "http://localhost:5173"},
		// A preflight does not tell cookie from bearer token, so the call itself is refused, with a reason the page can read.
		{"origin that may only read", "http://localhost:4321", http.StatusNoContent, "http://localhost:4321"},
		{"unlisted origin", "http://evil.example", http.StatusForbidden, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodOptions, "http://api.test/api/v1/control/speed", nil)
			req.Header.Set("Origin", tc.origin)
			req.Header.Set("Access-Control-Request-Method", "POST")
			req.Header.Set("Access-Control-Request-Headers", "Authorization, Content-Type")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != tc.code {
				t.Fatalf("status %d, want %d", w.Code, tc.code)
			}
			if got := w.Header().Get("Access-Control-Allow-Origin"); got != tc.allowOrig {
				t.Fatalf("Access-Control-Allow-Origin %q, want %q", got, tc.allowOrig)
			}
			if tc.allowOrig == "" {
				errBody(t, w.Code, w.Body.Bytes(), http.StatusForbidden, contracts.ReasonKeyOrigin)
				return
			}
			if w.Header().Get("Access-Control-Allow-Credentials") != "true" ||
				w.Header().Get("Access-Control-Allow-Headers") != "Authorization,Content-Type" ||
				!slices.Contains(w.Header().Values("Vary"), "Origin") {
				t.Fatalf("headers %v", w.Header())
			}
		})
	}
	t.Run("simple request from listed origin", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "http://api.test/healthz", nil)
		req.Header.Set("Origin", "http://localhost:4321")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusOK || w.Header().Get("Access-Control-Allow-Origin") != "http://localhost:4321" ||
			w.Header().Get("Access-Control-Allow-Credentials") != "true" || w.Header().Get("Vary") != "Origin" {
			t.Fatalf("status %d allow-origin %q", w.Code, w.Header().Get("Access-Control-Allow-Origin"))
		}
	})
}

func TestRouterHardening(t *testing.T) {
	h := newRouter(t, env{store: storeWith(t, 3)})
	big := `{"multiplier":5` + strings.Repeat(" ", 70*1024) + `}`
	tests := []struct {
		name   string
		method string
		path   string
		body   string
		code   int
		reason contracts.ReasonKey
	}{
		{"oversize body", "POST", "/api/v1/control/speed", big, http.StatusBadRequest, contracts.ReasonKeyInvalidRequest},
		{"trailing slash", "GET", "/api/v1/stations/", "", http.StatusNotFound, contracts.ReasonKeyNotFound},
		{"fixed path case", "GET", "/API/v1/stations", "", http.StatusNotFound, contracts.ReasonKeyNotFound},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code, body := do(t, h, tc.method, tc.path, tc.body)
			eb := errBody(t, code, body, tc.code, tc.reason)
			if tc.reason == contracts.ReasonKeyInvalidRequest && (eb.Details == nil || (*eb.Details)[0].Reason != "maxBytes") {
				t.Fatalf("details %s", body)
			}
		})
	}
	t.Run("oversize chunked body", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "http://api.test/api/v1/control/speed", strings.NewReader(big))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+signer.Sign(1, "sim.control"))
		req.ContentLength = -1
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		eb := errBody(t, w.Code, w.Body.Bytes(), http.StatusBadRequest, contracts.ReasonKeyInvalidRequest)
		if eb.Details == nil || (*eb.Details)[0].Reason != "maxBytes" {
			t.Fatalf("details %s", w.Body.Bytes())
		}
	})
}

func TestNewRouterRejectsWildcardOrigin(t *testing.T) {
	tests := []struct {
		name    string
		origins []string
		wantErr bool
	}{
		{"wildcard", []string{"*"}, true},
		{"wildcard among listed", []string{"http://localhost:5173", "*"}, true},
		{"listed", []string{"http://localhost:5173"}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := httpapi.NewRouter(httpapi.Deps{
				Store: state.NewStore(), Repo: memRepo(t), Control: &fakeController{}, AllowedOrigins: tc.origins,
			})
			if (err != nil) != tc.wantErr {
				t.Fatalf("err %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

type logCounter struct{ errors atomic.Int64 }

func (h *logCounter) Enabled(context.Context, slog.Level) bool { return true }
func (h *logCounter) Handle(_ context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError {
		h.errors.Add(1)
	}
	return nil
}
func (h *logCounter) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *logCounter) WithGroup(string) slog.Handler      { return h }

func TestControlContextErrors(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantStatus int
		wantReason contracts.ReasonKey
	}{
		{"deadline", context.DeadlineExceeded, http.StatusGatewayTimeout, contracts.ReasonKeySimulatorTimeout},
		{"wrapped deadline", fmt.Errorf("send: %w", context.DeadlineExceeded), http.StatusGatewayTimeout, contracts.ReasonKeySimulatorTimeout},
		{"canceled", context.Canceled, 499, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lc := &logCounter{}
			ctrl := &fakeController{result: func(contracts.Command) fakeResult { return fakeResult{err: tc.err} }}
			r, err := httpapi.NewRouter(httpapi.Deps{
				Store: storeWith(t, 3), Repo: memRepo(t), Control: ctrl, Auth: signer.Verifier(),
				AllowedOrigins: testOrigins, Log: slog.New(lc),
			})
			if err != nil {
				t.Fatal(err)
			}
			code, body := do(t, r, "POST", "/api/v1/control/pause", "")
			if tc.wantReason != "" {
				errBody(t, code, body, tc.wantStatus, tc.wantReason)
			} else if code != tc.wantStatus || len(body) != 0 {
				t.Fatalf("status %d body %q, want %d empty", code, body, tc.wantStatus)
			}
			if n := lc.errors.Load(); n != 0 {
				t.Fatalf("%d error logs, want 0", n)
			}
		})
	}
}
