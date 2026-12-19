package amqpio

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/contracttest"
	"github.com/mrt3d-sim/api/internal/control"
	"github.com/mrt3d-sim/api/internal/events"
	"github.com/mrt3d-sim/api/internal/httpapi"
	"github.com/mrt3d-sim/api/internal/logging"
	"github.com/mrt3d-sim/api/internal/refdata"
	"github.com/mrt3d-sim/api/internal/state"
)

const testTimeout = 2 * time.Second

func uniqueQueue(t *testing.T) string {
	t.Helper()
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	return "mrt3d.commands.test." + hex.EncodeToString(b[:])
}

// countingHandler counts log records whose message contains match.
type countingHandler struct {
	match string
	n     atomic.Int64
}

func (h *countingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *countingHandler) Handle(_ context.Context, r slog.Record) error {
	if strings.Contains(r.Message, h.match) {
		h.n.Add(1)
	}
	return nil
}
func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *countingHandler) WithGroup(string) slog.Handler      { return h }

// startRPC dials the broker and returns an RPC whose reply consumer is ready.
func startRPC(t *testing.T, url, queue string, log *slog.Logger) *RPC {
	t.Helper()
	c := Dial(context.Background(), url, log)
	r := NewRPC(c, queue, testTimeout, log)
	t.Cleanup(func() {
		r.Close()
		_ = c.Close()
	})
	deadline := time.Now().Add(10 * time.Second)
	for !r.ready() {
		if time.Now().After(deadline) {
			t.Fatal("rpc reply consumer not ready")
		}
		time.Sleep(20 * time.Millisecond)
	}
	return r
}

type commandCase struct {
	name   contracts.CommandName
	build  func(id uuid.UUID) (contracts.Command, error)
	reason contracts.ReasonKey
}

func commandCases() []commandCase {
	return []commandCase{
		{contracts.CommandNameSetSpeed, func(id uuid.UUID) (contracts.Command, error) {
			var c contracts.Command
			err := c.FromSetSpeedCommand(contracts.SetSpeedCommand{Command: contracts.SetSpeedCommandCommandSetSpeed, CorrelationId: id, Multiplier: 10})
			return c, err
		}, contracts.ReasonKeySpeedOutOfRange},
		{contracts.CommandNamePause, func(id uuid.UUID) (contracts.Command, error) {
			var c contracts.Command
			err := c.FromPauseCommand(contracts.PauseCommand{Command: contracts.PauseCommandCommandPause, CorrelationId: id})
			return c, err
		}, contracts.ReasonKeyInternalError},
		{contracts.CommandNameResume, func(id uuid.UUID) (contracts.Command, error) {
			var c contracts.Command
			err := c.FromResumeCommand(contracts.ResumeCommand{Command: contracts.ResumeCommandCommandResume, CorrelationId: id})
			return c, err
		}, contracts.ReasonKeyInternalError},
		{contracts.CommandNameReturnToRealtime, func(id uuid.UUID) (contracts.Command, error) {
			var c contracts.Command
			err := c.FromReturnToRealtimeCommand(contracts.ReturnToRealtimeCommand{Command: contracts.ReturnToRealtimeCommandCommandReturnToRealtime, CorrelationId: id})
			return c, err
		}, contracts.ReasonKeyInternalError},
		{contracts.CommandNameJump, func(id uuid.UUID) (contracts.Command, error) {
			var c contracts.Command
			err := c.FromJumpCommand(contracts.JumpCommand{Command: contracts.JumpCommandCommandJump, CorrelationId: id, Time: "07:25:00"})
			return c, err
		}, contracts.ReasonKeyTimeOutOfRange},
		{contracts.CommandNameSetDayType, func(id uuid.UUID) (contracts.Command, error) {
			var c contracts.Command
			err := c.FromSetDayTypeCommand(contracts.SetDayTypeCommand{Command: contracts.SetDayTypeCommandCommandSetDayType, CorrelationId: id, DayType: contracts.WeekendHoliday})
			return c, err
		}, contracts.ReasonKeyInternalError},
		{contracts.CommandNameInjectIncident, func(id uuid.UUID) (contracts.Command, error) {
			var spec contracts.IncidentSpec
			if err := spec.FromFacilityOutageSpec(contracts.FacilityOutageSpec{FacilityId: "ESC-P2", Type: contracts.FacilityOutageSpecTypeFacilityOutOfService}); err != nil {
				return contracts.Command{}, err
			}
			var c contracts.Command
			err := c.FromInjectIncidentCommand(contracts.InjectIncidentCommand{Command: contracts.InjectIncidentCommandCommandInjectIncident, CorrelationId: id, Incident: spec})
			return c, err
		}, contracts.ReasonKeyUnknownFacility},
		{contracts.CommandNameClearIncident, func(id uuid.UUID) (contracts.Command, error) {
			var c contracts.Command
			err := c.FromClearIncidentCommand(contracts.ClearIncidentCommand{Command: contracts.ClearIncidentCommandCommandClearIncident, CorrelationId: id, IncidentId: "inc-0001"})
			return c, err
		}, contracts.ReasonKeyUnknownIncident},
		{contracts.CommandNameReset, func(id uuid.UUID) (contracts.Command, error) {
			var c contracts.Command
			err := c.FromResetCommand(contracts.ResetCommand{Command: contracts.ResetCommandCommandReset, CorrelationId: id, Seed: 42, DayType: contracts.Weekday, Time: "06:55:00", Multiplier: 1})
			return c, err
		}, contracts.ReasonKeyInternalError},
	}
}

func mustBuild(t *testing.T, cc commandCase) (contracts.Command, uuid.UUID) {
	t.Helper()
	id := uuid.New()
	cmd, err := cc.build(id)
	if err != nil {
		t.Fatal(err)
	}
	return cmd, id
}

func commandOf(t testing.TB, cmd contracts.Command) contracts.CommandName {
	t.Helper()
	d, err := cmd.Discriminator()
	if err != nil {
		t.Fatal(err)
	}
	return contracts.CommandName(d)
}

const testIncidentID = "inc-0042"

// replyByMode acks, rejects with the case's reason, or stays silent.
func replyByMode(mode string) respondFunc {
	reasons := map[contracts.CommandName]contracts.ReasonKey{}
	for _, cc := range commandCases() {
		reasons[cc.name] = cc.reason
	}
	return func(cmd contracts.Command) (*contracts.CommandAck, *contracts.CommandReject, time.Duration) {
		d, _ := cmd.Discriminator()
		name := contracts.CommandName(d)
		switch mode {
		case "ack":
			ack := &contracts.CommandAck{}
			if name == contracts.CommandNameInjectIncident {
				id := testIncidentID
				ack.IncidentId = &id
			}
			return ack, nil, 0
		case "reject":
			return nil, &contracts.CommandReject{Reason: reasons[name]}, 0
		}
		return nil, nil, 0
	}
}

func TestRPCAck(t *testing.T) {
	url := testURL(t)
	queue := uniqueQueue(t)
	fakeSimulator(t, url, queue, replyByMode("ack"))
	r := startRPC(t, url, queue, nil)
	for _, cc := range commandCases() {
		t.Run(string(cc.name), func(t *testing.T) {
			cmd, id := mustBuild(t, cc)
			ack, err := r.Send(context.Background(), cmd)
			if err != nil {
				t.Fatalf("Send: %v", err)
			}
			if ack.Status != contracts.CommandAckStatusAck || ack.Command != cc.name || ack.CorrelationId != id {
				t.Fatalf("ack %+v, want %s %s", ack, cc.name, id)
			}
			wantIncident := cc.name == contracts.CommandNameInjectIncident
			if got := ack.IncidentId != nil && *ack.IncidentId == testIncidentID; got != wantIncident {
				t.Fatalf("incident_id %v, want passthrough %v", ack.IncidentId, wantIncident)
			}
		})
	}
}

func TestRPCReject(t *testing.T) {
	url := testURL(t)
	queue := uniqueQueue(t)
	fakeSimulator(t, url, queue, replyByMode("reject"))
	r := startRPC(t, url, queue, nil)
	for _, cc := range commandCases() {
		t.Run(string(cc.name), func(t *testing.T) {
			cmd, id := mustBuild(t, cc)
			_, err := r.Send(context.Background(), cmd)
			var rej *control.RejectError
			if !errors.As(err, &rej) {
				t.Fatalf("want *control.RejectError, got %v", err)
			}
			if rej.Reject.Reason != cc.reason || rej.Reject.Command != cc.name || rej.Reject.CorrelationId != id {
				t.Fatalf("reject %+v, want reason %s", rej.Reject, cc.reason)
			}
		})
	}
}

func TestRPCRejectDelayPastServiceEnd(t *testing.T) {
	url := testURL(t)
	queue := uniqueQueue(t)
	fakeSimulator(t, url, queue, func(contracts.Command) (*contracts.CommandAck, *contracts.CommandReject, time.Duration) {
		return nil, &contracts.CommandReject{Reason: contracts.ReasonKeyDelayPastServiceEnd}, 0
	})
	r := startRPC(t, url, queue, nil)

	var spec contracts.IncidentSpec
	if err := spec.FromTrainDelaySpec(contracts.TrainDelaySpec{Type: contracts.TrainDelaySpecTypeTrainDelay, DelayMinutes: 60}); err != nil {
		t.Fatal(err)
	}
	var cmd contracts.Command
	if err := cmd.FromInjectIncidentCommand(contracts.InjectIncidentCommand{Command: contracts.InjectIncidentCommandCommandInjectIncident, CorrelationId: uuid.New(), Incident: spec}); err != nil {
		t.Fatal(err)
	}
	_, err := r.Send(context.Background(), cmd)
	var rej *control.RejectError
	if !errors.As(err, &rej) || rej.Reject.Reason != "delay_past_service_end" {
		t.Fatalf("want reject delay_past_service_end, got %v", err)
	}
}

func TestRPCTimeout(t *testing.T) {
	url := testURL(t)
	queue := uniqueQueue(t)
	fakeSimulator(t, url, queue, replyByMode("silent"))
	r := startRPC(t, url, queue, nil)
	t.Run("all", func(t *testing.T) {
		for _, cc := range commandCases() {
			t.Run(string(cc.name), func(t *testing.T) {
				t.Parallel()
				cmd, _ := mustBuild(t, cc)
				start := time.Now()
				_, err := r.Send(context.Background(), cmd)
				elapsed := time.Since(start)
				if !errors.Is(err, control.ErrTimeout) {
					t.Fatalf("want ErrTimeout, got %v", err)
				}
				if elapsed < testTimeout || elapsed >= testTimeout+500*time.Millisecond {
					t.Fatalf("timed out after %v, want [2s, 2.5s)", elapsed)
				}
			})
		}
	})
	if n := r.pendingCount(); n != 0 {
		t.Fatalf("%d pending entries left after timeouts", n)
	}
}

// TestRPCLateReplyDropped: a reply arriving after its 504 must be dropped, never matched to a
// newer command that is still pending (Review Focus 2).
func TestRPCLateReplyDropped(t *testing.T) {
	url := testURL(t)
	queue := uniqueQueue(t)
	cases := commandCases()
	pause, resume := cases[1], cases[2]
	fakeSimulator(t, url, queue, func(cmd contracts.Command) (*contracts.CommandAck, *contracts.CommandReject, time.Duration) {
		if commandOf(t, cmd) == pause.name {
			return &contracts.CommandAck{}, nil, 2200 * time.Millisecond
		}
		return &contracts.CommandAck{}, nil, 400 * time.Millisecond
	})
	logs := &countingHandler{match: "reply dropped"}
	r := startRPC(t, url, queue, slog.New(logs))

	cmd1, _ := mustBuild(t, pause)
	cmd2, id2 := mustBuild(t, resume)
	first := make(chan error, 1)
	go func() {
		_, err := r.Send(context.Background(), cmd1)
		first <- err
	}()
	time.Sleep(2100 * time.Millisecond)
	ack, err := r.Send(context.Background(), cmd2)
	if err != nil {
		t.Fatalf("command 2: %v", err)
	}
	if ack.CorrelationId != id2 || ack.Command != resume.name {
		t.Fatalf("command 2 got %+v, want its own ack %s", ack, id2)
	}
	if err := <-first; !errors.Is(err, control.ErrTimeout) {
		t.Fatalf("command 1: want ErrTimeout, got %v", err)
	}
	if logs.n.Load() != 1 {
		t.Fatalf("late reply drops logged %d, want 1", logs.n.Load())
	}
	if n := r.pendingCount(); n != 0 {
		t.Fatalf("%d pending entries left", n)
	}
}

func TestRPCBrokerDown(t *testing.T) {
	c := Dial(context.Background(), "amqp://127.0.0.1:1/", nil)
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	r := NewRPC(c, "mrt3d.commands", testTimeout, nil)
	defer r.Close()
	for _, cc := range commandCases() {
		t.Run(string(cc.name), func(t *testing.T) {
			cmd, _ := mustBuild(t, cc)
			start := time.Now()
			_, err := r.Send(context.Background(), cmd)
			if !errors.Is(err, control.ErrBrokerUnavailable) {
				t.Fatalf("want ErrBrokerUnavailable, got %v", err)
			}
			if d := time.Since(start); d > 100*time.Millisecond {
				t.Fatalf("took %v, want immediate", d)
			}
		})
	}
}

func controlRouter(t *testing.T, ctrl control.Controller) http.Handler {
	t.Helper()
	gin.SetMode(gin.TestMode)
	store := state.NewStore()
	for _, l := range fixtureLines(t)[:3] {
		ev, err := events.Decode(l.raw)
		if err != nil {
			t.Fatal(err)
		}
		store.Apply(ev)
	}
	seed, err := refdata.LoadSeed()
	if err != nil {
		t.Fatal(err)
	}
	h, err := httpapi.NewRouter(httpapi.Deps{
		Store: store, Repo: refdata.NewMemory(seed), Control: ctrl,
		AllowedOrigins: []string{"http://localhost:4321"},
	})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// TestControlEndToEnd (API-07 acceptance): router + live RPC + fake simulator.
func TestControlEndToEnd(t *testing.T) {
	url := testURL(t)
	endpoints := []struct {
		name, method, path, body string
		command                  contracts.CommandName
		created                  bool
	}{
		{"speed", "POST", "/api/v1/control/speed", `{"multiplier":10}`, contracts.CommandNameSetSpeed, false},
		{"pause", "POST", "/api/v1/control/pause", ``, contracts.CommandNamePause, false},
		{"resume", "POST", "/api/v1/control/resume", ``, contracts.CommandNameResume, false},
		{"realtime", "POST", "/api/v1/control/realtime", ``, contracts.CommandNameReturnToRealtime, false},
		{"jump", "POST", "/api/v1/control/jump", `{"time":"07:25:00"}`, contracts.CommandNameJump, false},
		{"day-type", "POST", "/api/v1/control/day-type", `{"day_type":"weekend_holiday"}`, contracts.CommandNameSetDayType, false},
		{"inject", "POST", "/api/v1/control/incidents", `{"type":"facility_out_of_service","facility_id":"ESC-P9"}`, contracts.CommandNameInjectIncident, true},
		{"clear", "DELETE", "/api/v1/control/incidents/inc-0001", ``, contracts.CommandNameClearIncident, false},
		{"reset", "POST", "/api/v1/control/reset", `{"seed":42,"day_type":"weekday","time":"06:55:00","multiplier":1}`, contracts.CommandNameReset, false},
	}
	reasons := map[contracts.CommandName]contracts.ReasonKey{}
	for _, cc := range commandCases() {
		reasons[cc.name] = cc.reason
	}
	outcomes := []struct {
		mode   string
		status func(created bool) int
	}{
		{"ack", func(created bool) int {
			if created {
				return http.StatusCreated
			}
			return http.StatusOK
		}},
		{"reject", func(bool) int { return http.StatusUnprocessableEntity }},
		{"timeout", func(bool) int { return http.StatusGatewayTimeout }},
	}
	for _, oc := range outcomes {
		t.Run(oc.mode, func(t *testing.T) {
			t.Parallel()
			queue := uniqueQueue(t)
			sim := fakeSimulator(t, url, queue, replyByMode(oc.mode))
			h := controlRouter(t, startRPC(t, url, queue, nil))
			var mu sync.Mutex
			var seen []contracts.CommandName
			t.Run("endpoints", func(t *testing.T) {
				for _, ep := range endpoints {
					t.Run(ep.name, func(t *testing.T) {
						t.Parallel()
						var body io.Reader
						if ep.body != "" {
							body = strings.NewReader(ep.body)
						}
						req := httptest.NewRequest(ep.method, "http://api.test"+ep.path, body)
						if ep.body != "" {
							req.Header.Set("Content-Type", "application/json")
						}
						w := httptest.NewRecorder()
						start := time.Now()
						h.ServeHTTP(w, req)
						elapsed := time.Since(start)
						want := oc.status(ep.created)
						if w.Code != want {
							t.Fatalf("status %d, want %d; body %s", w.Code, want, w.Body.Bytes())
						}
						switch oc.mode {
						case "ack":
							contracttest.Validate(t, "ControlResult", w.Body.Bytes())
							var res contracts.ControlResult
							if err := json.Unmarshal(w.Body.Bytes(), &res); err != nil {
								t.Fatal(err)
							}
							if res.Command != ep.command || res.Status != contracts.ControlResultStatusAck {
								t.Fatalf("result %+v", res)
							}
							if ep.created && (res.IncidentId == nil || *res.IncidentId != testIncidentID) {
								t.Fatalf("incident_id %v, want %s", res.IncidentId, testIncidentID)
							}
						default:
							contracttest.Validate(t, "ErrorBody", w.Body.Bytes())
							var eb contracts.ErrorBody
							if err := json.Unmarshal(w.Body.Bytes(), &eb); err != nil {
								t.Fatal(err)
							}
							wantReason := contracts.ReasonKeySimulatorTimeout
							if oc.mode == "reject" {
								wantReason = reasons[ep.command]
							}
							if eb.Reason != wantReason || eb.CorrelationId == nil {
								t.Fatalf("error body %+v, want reason %s with correlation id", eb, wantReason)
							}
							if oc.mode == "timeout" && (elapsed < testTimeout || elapsed >= testTimeout+500*time.Millisecond) {
								t.Fatalf("504 after %v, want [2s, 2.5s)", elapsed)
							}
						}
						mu.Lock()
						seen = append(seen, ep.command)
						mu.Unlock()
					})
				}
			})
			got := make([]contracts.CommandName, 0, len(endpoints))
			for _, c := range sim.commands() {
				got = append(got, commandOf(t, c))
			}
			slices.Sort(got)
			slices.Sort(seen)
			if !slices.Equal(got, seen) {
				t.Fatalf("simulator received %v, want %v", got, seen)
			}
		})
	}
}

// TestRPCLatencyP95 (NFR-08, api side): control reply within 1 s at p95.
func TestRPCLatencyP95(t *testing.T) {
	url := testURL(t)
	queue := uniqueQueue(t)
	fakeSimulator(t, url, queue, replyByMode("ack"))
	r := startRPC(t, url, queue, nil)
	cases := commandCases()
	const n = 100
	lat := make([]time.Duration, 0, n)
	for i := range n {
		cmd, _ := mustBuild(t, cases[i%len(cases)])
		start := time.Now()
		if _, err := r.Send(context.Background(), cmd); err != nil {
			t.Fatalf("command %d: %v", i, err)
		}
		lat = append(lat, time.Since(start))
	}
	slices.Sort(lat)
	pct := func(p int) time.Duration { return lat[(len(lat)*p+99)/100-1] }
	t.Logf("NFR-08 api round trip over %d commands: p50=%v p95=%v p99=%v max=%v", n, pct(50), pct(95), pct(99), lat[n-1])
	if pct(95) > time.Second {
		t.Fatalf("p95 %v > 1s", pct(95))
	}
}

// TestRPCCommandExpiresInQueue: a command nobody consumed within the reply timeout must not be
// delivered to a simulator that comes up later.
func TestRPCCommandExpiresInQueue(t *testing.T) {
	url := testURL(t)
	queue := uniqueQueue(t)
	r := startRPC(t, url, queue, nil)
	cmd, _ := mustBuild(t, commandCases()[0])
	if _, err := r.Send(context.Background(), cmd); !errors.Is(err, control.ErrTimeout) {
		t.Fatalf("want ErrTimeout, got %v", err)
	}

	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = ch.QueueDelete(queue, false, false, false) })
	deliveries, err := ch.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-deliveries:
		t.Fatalf("stale command delivered after timeout: %s", d.Body)
	case <-time.After(time.Second):
	}
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// TestRequestIDReachesBroker (decision 195): the id of the REST call is the AMQP header of the
// command and on the api's log lines about it; a command sent without an id has no header.
func TestRequestIDReachesBroker(t *testing.T) {
	url := testURL(t)
	queue := uniqueQueue(t)
	sim := fakeSimulator(t, url, queue, func(cmd contracts.Command) (*contracts.CommandAck, *contracts.CommandReject, time.Duration) {
		if commandOf(t, cmd) == contracts.CommandNamePause {
			return nil, nil, 0
		}
		return &contracts.CommandAck{}, nil, 0
	})
	logs := &syncBuf{}
	r := startRPC(t, url, queue, logging.New(logs))

	req := httptest.NewRequest(http.MethodPost, "http://api.test/api/v1/control/pause", nil)
	req.Header.Set("X-Request-ID", "req-timeout-1")
	w := httptest.NewRecorder()
	controlRouter(t, r).ServeHTTP(w, req)
	if w.Code != http.StatusGatewayTimeout {
		t.Fatalf("status %d, want 504", w.Code)
	}
	found := false
	for line := range strings.Lines(logs.String()) {
		if strings.Contains(line, `"msg":"command timed out"`) {
			found = strings.Contains(line, `"request_id":"req-timeout-1"`)
		}
	}
	if !found {
		t.Fatalf("no timeout line with the request id: %s", logs.String())
	}

	cmd, _ := mustBuild(t, commandCases()[2])
	if _, err := r.Send(context.Background(), cmd); err != nil {
		t.Fatal(err)
	}
	sim.mu.Lock()
	defer sim.mu.Unlock()
	if len(sim.headers) != 2 || sim.headers[0]["X-Request-ID"] != "req-timeout-1" || len(sim.headers[1]) != 0 {
		t.Fatalf("command headers %v, want the id on the first only", sim.headers)
	}
}
