package httpapi

import (
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/mrt3d-sim/api/internal/contracts"
)

// resultKey holds the outcome of a request in the gin context: "ack" or the reason key sent.
const resultKey = "result"

const controlPrefix = "/api/v1/control/"

var controlCommands = map[string]contracts.CommandName{
	controlPrefix + "speed":                  contracts.CommandNameSetSpeed,
	controlPrefix + "pause":                  contracts.CommandNamePause,
	controlPrefix + "resume":                 contracts.CommandNameResume,
	controlPrefix + "jump":                   contracts.CommandNameJump,
	controlPrefix + "realtime":               contracts.CommandNameReturnToRealtime,
	controlPrefix + "day-type":               contracts.CommandNameSetDayType,
	controlPrefix + "incidents":              contracts.CommandNameInjectIncident,
	controlPrefix + "incidents/:incident_id": contracts.CommandNameClearIncident,
	controlPrefix + "reset":                  contracts.CommandNameReset,
}

// logControl writes one line per control call, whatever the outcome (decision 201); never the
// body, a parameter or the access token; user is empty without a verified one. It runs outside recovery and CORS, so it also sees what they answer.
func logControl(log *slog.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !strings.HasPrefix(c.FullPath(), controlPrefix) {
			return
		}
		start := time.Now()
		c.Next()
		result := c.GetString(resultKey)
		if result == "" {
			// Answered without a reason key.
			result = "http_" + strconv.Itoa(c.Writer.Status())
		}
		log.InfoContext(c.Request.Context(), "control call", "command", string(controlCommands[c.FullPath()]),
			"result", result, "user", c.GetString(userKey), "duration_ms", time.Since(start).Milliseconds())
	}
}
