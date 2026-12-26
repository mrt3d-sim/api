package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/control"
)

const (
	defaultAlertLimit = 50
	readyTimeout      = 2 * time.Second
)

type server struct {
	d           Deps
	originHosts []string
}

var _ contracts.ServerInterface = (*server)(nil)

func (s *server) internal(c *gin.Context, what string, err error) {
	s.d.Log.ErrorContext(c.Request.Context(), what, "path", c.FullPath(), "err", err)
	writeError(c, http.StatusInternalServerError, contracts.ReasonKeyInternalError, "internal error")
}

func (s *server) GetHealth(c *gin.Context) {
	c.JSON(http.StatusOK, contracts.Health{Status: contracts.HealthStatusOk})
}

func (s *server) GetReadiness(c *gin.Context) {
	ctx, cancel := context.WithTimeout(c.Request.Context(), readyTimeout)
	defer cancel()
	r := s.d.Ready(ctx)
	status := http.StatusOK
	if r.Status != contracts.Ready {
		status = http.StatusServiceUnavailable
	}
	c.JSON(status, r)
}

func (s *server) GetState(c *gin.Context, params contracts.GetStateParams) {
	current := s.d.Store.Current
	if params.History != nil && *params.History {
		current = s.d.Store.CurrentWithHistory
	}
	snap, ok := current()
	if !ok {
		writeError(c, http.StatusServiceUnavailable, contracts.ReasonKeyStateUnavailable,
			"no snapshot received from the simulator yet")
		return
	}
	c.JSON(http.StatusOK, snap)
}

func (s *server) ListStations(c *gin.Context) {
	st, err := s.d.Repo.Stations(c.Request.Context())
	if err != nil {
		s.internal(c, "list stations", err)
		return
	}
	if st == nil {
		st = []contracts.Station{}
	}
	c.JSON(http.StatusOK, contracts.StationList{Stations: st})
}

func (s *server) ListFacilities(c *gin.Context, stationID contracts.StationIdPath) {
	fs, ok, err := s.d.Repo.Facilities(c.Request.Context(), stationID)
	if err != nil {
		s.internal(c, "list facilities", err)
		return
	}
	if !ok {
		writeError(c, http.StatusNotFound, contracts.ReasonKeyNotFound, fmt.Sprintf("station %s not found", stationID))
		return
	}
	if fs == nil {
		fs = []contracts.Facility{}
	}
	c.JSON(http.StatusOK, contracts.FacilityList{StationId: stationID, Facilities: fs})
}

func (s *server) GetTimetable(c *gin.Context, stationID contracts.StationIdPath, params contracts.GetTimetableParams) {
	tt, ok, err := s.d.Repo.Timetable(c.Request.Context(), stationID, params.DayType)
	if err != nil {
		s.internal(c, "get timetable", err)
		return
	}
	if !ok {
		writeError(c, http.StatusNotFound, contracts.ReasonKeyNotFound, fmt.Sprintf("station %s not found", stationID))
		return
	}
	c.JSON(http.StatusOK, tt)
}

func (s *server) ListAlertHistory(c *gin.Context, params contracts.ListAlertHistoryParams) {
	limit := defaultAlertLimit
	if params.Limit != nil {
		limit = *params.Limit
	}
	evs, err := s.d.Repo.AlertHistory(c.Request.Context(), limit)
	if err != nil {
		s.internal(c, "alert history", err)
		return
	}
	if evs == nil {
		evs = []contracts.AlertEvent{}
	}
	c.JSON(http.StatusOK, contracts.AlertHistory{Events: evs})
}

func (s *server) SetSpeed(c *gin.Context) {
	var req contracts.SetSpeedRequest
	if !decodeBody(c, &req) {
		return
	}
	s.send(c, contracts.CommandNameSetSpeed, nil, func(cmd *contracts.Command, id uuid.UUID) error {
		return cmd.FromSetSpeedCommand(contracts.SetSpeedCommand{
			Command: contracts.SetSpeedCommandCommandSetSpeed, CorrelationId: id, Multiplier: req.Multiplier,
		})
	})
}

func (s *server) PauseSimulation(c *gin.Context) {
	s.send(c, contracts.CommandNamePause, nil, func(cmd *contracts.Command, id uuid.UUID) error {
		return cmd.FromPauseCommand(contracts.PauseCommand{Command: contracts.PauseCommandCommandPause, CorrelationId: id})
	})
}

func (s *server) ResumeSimulation(c *gin.Context) {
	s.send(c, contracts.CommandNameResume, nil, func(cmd *contracts.Command, id uuid.UUID) error {
		return cmd.FromResumeCommand(contracts.ResumeCommand{Command: contracts.ResumeCommandCommandResume, CorrelationId: id})
	})
}

func (s *server) ReturnToRealtime(c *gin.Context) {
	s.send(c, contracts.CommandNameReturnToRealtime, nil, func(cmd *contracts.Command, id uuid.UUID) error {
		return cmd.FromReturnToRealtimeCommand(contracts.ReturnToRealtimeCommand{
			Command: contracts.ReturnToRealtimeCommandCommandReturnToRealtime, CorrelationId: id,
		})
	})
}

func (s *server) JumpTime(c *gin.Context) {
	var req contracts.JumpRequest
	if !decodeBody(c, &req) {
		return
	}
	s.send(c, contracts.CommandNameJump, nil, func(cmd *contracts.Command, id uuid.UUID) error {
		return cmd.FromJumpCommand(contracts.JumpCommand{
			Command: contracts.JumpCommandCommandJump, CorrelationId: id, Time: req.Time,
		})
	})
}

func (s *server) SetDayType(c *gin.Context) {
	var req contracts.SetDayTypeRequest
	if !decodeBody(c, &req) {
		return
	}
	s.send(c, contracts.CommandNameSetDayType, nil, func(cmd *contracts.Command, id uuid.UUID) error {
		return cmd.FromSetDayTypeCommand(contracts.SetDayTypeCommand{
			Command: contracts.SetDayTypeCommandCommandSetDayType, CorrelationId: id, DayType: req.DayType,
		})
	})
}

func (s *server) InjectIncident(c *gin.Context) {
	var spec contracts.IncidentSpec
	if !decodeBody(c, &spec) {
		return
	}
	s.send(c, contracts.CommandNameInjectIncident, nil, func(cmd *contracts.Command, id uuid.UUID) error {
		return cmd.FromInjectIncidentCommand(contracts.InjectIncidentCommand{
			Command: contracts.InjectIncidentCommandCommandInjectIncident, CorrelationId: id, Incident: spec,
		})
	})
}

func (s *server) ClearIncident(c *gin.Context, incidentID contracts.IncidentIdPath) {
	snap, ok := s.d.Store.Current()
	if !ok {
		writeError(c, http.StatusServiceUnavailable, contracts.ReasonKeyStateUnavailable,
			"no snapshot received from the simulator yet")
		return
	}
	active := false
	for _, inc := range snap.Incidents {
		if inc.Id == incidentID && inc.ClearedAt == nil {
			active = true
			break
		}
	}
	if !active {
		writeError(c, http.StatusNotFound, contracts.ReasonKeyNotFound,
			fmt.Sprintf("incident %s is not active", incidentID))
		return
	}
	s.send(c, contracts.CommandNameClearIncident, &incidentID, func(cmd *contracts.Command, id uuid.UUID) error {
		return cmd.FromClearIncidentCommand(contracts.ClearIncidentCommand{
			Command: contracts.ClearIncidentCommandCommandClearIncident, CorrelationId: id, IncidentId: incidentID,
		})
	})
}

func (s *server) ResetSimulation(c *gin.Context) {
	var req contracts.ResetRequest
	if !decodeBody(c, &req) {
		return
	}
	s.send(c, contracts.CommandNameReset, nil, func(cmd *contracts.Command, id uuid.UUID) error {
		return cmd.FromResetCommand(contracts.ResetCommand{
			Command: contracts.ResetCommandCommandReset, CorrelationId: id,
			Seed: req.Seed, DayType: req.DayType, Time: req.Time, Multiplier: req.Multiplier,
		})
	})
}

// decodeBody decodes the already validated JSON body.
func decodeBody(c *gin.Context, v any) bool {
	if err := json.NewDecoder(c.Request.Body).Decode(v); err != nil {
		writeInvalid(c, []contracts.ErrorDetail{{Path: "", Reason: "parse"}})
		return false
	}
	return true
}

// statusClientClosed is logged when the client went away mid-wait; nobody reads the response.
const statusClientClosed = 499

// rebuildCommands produce a rebuild delta whose snapshot is always forwarded (decision 3a).
var rebuildCommands = map[contracts.CommandName]bool{
	contracts.CommandNameJump:             true,
	contracts.CommandNameReset:            true,
	contracts.CommandNameReturnToRealtime: true,
	contracts.CommandNameSetDayType:       true,
}

// send builds the command with a new correlation id, forwards it and maps the reply.
func (s *server) send(c *gin.Context, name contracts.CommandName, incidentID *string,
	build func(cmd *contracts.Command, id uuid.UUID) error) {
	id := uuid.New()
	var cmd contracts.Command
	if err := build(&cmd, id); err != nil {
		s.internal(c, "build command", err)
		return
	}
	ack, err := s.d.Control.Send(c.Request.Context(), cmd)
	var rej *control.RejectError
	switch {
	case err == nil:
	case errors.As(err, &rej):
		writeCorrelatedError(c, http.StatusUnprocessableEntity, rej.Reject.Reason,
			fmt.Sprintf("simulator rejected %s: %s", name, rej.Reject.Reason), id)
		return
	case errors.Is(err, control.ErrReplayMode):
		writeError(c, http.StatusConflict, contracts.ReasonKeyReplayMode,
			"control is disabled while replaying a recorded fixture")
		return
	case errors.Is(err, control.ErrBrokerUnavailable):
		writeError(c, http.StatusServiceUnavailable, contracts.ReasonKeyBrokerUnavailable, "rabbitmq connection is down")
		return
	case errors.Is(err, context.Canceled):
		c.Set(resultKey, "client_closed")
		c.AbortWithStatus(statusClientClosed)
		return
	case errors.Is(err, control.ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		writeCorrelatedError(c, http.StatusGatewayTimeout, contracts.ReasonKeySimulatorTimeout,
			"no simulator reply within 2s", id)
		return
	default:
		s.internal(c, "send command", err)
		return
	}

	if rebuildCommands[name] && ack.Seq != nil {
		s.d.Store.MarkRebuild(*ack.Seq)
	}
	res := contracts.ControlResult{Status: contracts.ControlResultStatusAck, Command: name, CorrelationId: id}
	status := http.StatusOK
	switch {
	case name == contracts.CommandNameInjectIncident:
		res.IncidentId = ack.IncidentId
		status = http.StatusCreated
	case incidentID != nil:
		res.IncidentId = incidentID
	}
	c.Set(resultKey, string(res.Status))
	c.JSON(status, res)
}
