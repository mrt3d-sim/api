// Package httpapi serves the REST API, request validation, CORS and the WebSocket stream.
package httpapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/gin-contrib/cors"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	ginmw "github.com/oapi-codegen/gin-middleware"

	"github.com/mrt3d-sim/api/internal/auth"
	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/control"
	"github.com/mrt3d-sim/api/internal/logging"
	"github.com/mrt3d-sim/api/internal/refdata"
	"github.com/mrt3d-sim/api/internal/state"
)

// DefaultStreamHoldTimeout is how long a WebSocket client waits for a first snapshot
// (2 × snapshot cadence).
const DefaultStreamHoldTimeout = 10 * time.Second

// Deps are the collaborators of the router.
type Deps struct {
	Store   *state.Store
	Repo    refdata.Repository
	Control control.Controller
	// Auth checks access tokens; nil means auth is not configured and every control answers 503.
	Auth *auth.Verifier
	// Ready reports readiness; nil means only the snapshot check, others skipped.
	Ready          func(ctx context.Context) contracts.Readiness
	AllowedOrigins []string
	// ControlOrigins are the AllowedOrigins that may send controls with the cookie.
	ControlOrigins []string
	// StreamHoldTimeout closes a held WebSocket client with 1013 when no snapshot arrives in time.
	StreamHoldTimeout time.Duration
	Log               *slog.Logger
}

// NewRouter builds the gin engine with request ids, CORS, OpenAPI request validation and all routes.
func NewRouter(d Deps) (*gin.Engine, error) {
	if d.Store == nil || d.Repo == nil || d.Control == nil {
		return nil, errors.New("httpapi: Store, Repo and Control are required")
	}
	if d.StreamHoldTimeout <= 0 {
		d.StreamHoldTimeout = DefaultStreamHoldTimeout
	}
	if d.Log == nil {
		d.Log = slog.New(slog.DiscardHandler)
	}
	if d.Ready == nil {
		d.Ready = Readiness(map[string]func(context.Context) contracts.ReadinessCheck{
			"snapshot": SnapshotCheck(d.Store),
		})
	}

	if slices.Contains(d.AllowedOrigins, "*") {
		return nil, errors.New(`httpapi: wildcard origin "*" not allowed; list local origins (API-13)`)
	}
	corsCfg := cors.Config{
		AllowOrigins: d.AllowedOrigins,
		AllowMethods: []string{http.MethodGet, http.MethodPost, http.MethodDelete, http.MethodOptions},
		AllowHeaders: []string{"Authorization", "Content-Type"},
		// The access token travels in a cookie.
		AllowCredentials: true,
		MaxAge:           12 * time.Hour,
		// Asked only about an origin that is not listed: never allows it, gives the 403 its body.
		AllowOriginWithContextFunc: func(c *gin.Context, _ string) bool {
			writeError(c, http.StatusForbidden, contracts.ReasonKeyOrigin, "this origin is not allowed")
			return false
		},
	}
	if err := corsCfg.Validate(); err != nil {
		return nil, fmt.Errorf("httpapi: cors: %w", err)
	}

	spec, err := contracts.GetSpec()
	if err != nil {
		return nil, fmt.Errorf("httpapi: load openapi spec: %w", err)
	}
	spec.Servers = nil
	validator := ginmw.OapiRequestValidatorWithOptions(spec, &ginmw.Options{
		Options: openapi3filter.Options{
			MultiError:         true,
			AuthenticationFunc: authenticated,
		},
		ErrorHandler:      validatorErrorHandler,
		MultiErrorHandler: multiErrorHandler,
	})

	s := &server{d: d, originHosts: originHosts(d.AllowedOrigins)}
	r := gin.New()
	r.RedirectTrailingSlash = false
	r.RedirectFixedPath = false
	r.Use(requestID, logControl(d.Log))
	// A nil writer turns off gin's own plain-text panic log.
	r.Use(gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, rec any) {
		d.Log.ErrorContext(c.Request.Context(), "panic in handler",
			"path", c.FullPath(), "panic", rec, "stack", string(debug.Stack()))
		writeError(c, http.StatusInternalServerError, contracts.ReasonKeyInternalError, "internal error")
	}))
	r.Use(cors.New(corsCfg))
	r.NoRoute(func(c *gin.Context) {
		writeError(c, http.StatusNotFound, contracts.ReasonKeyNotFound, "route not found")
	})

	api := r.Group("", replayGuard(d.Control), limitBody(maxBodyBytes),
		authenticate(spec, d.Auth, d.ControlOrigins), validator)
	contracts.RegisterHandlersWithOptions(api, s, contracts.GinServerOptions{ErrorHandler: bindErrorHandler})
	r.GET("/api/v1/stream", s.stream)
	return r, nil
}

// requestID puts the caller's X-Request-ID, or a new one when it is missing or invalid, on the
// response and in the request context.
func requestID(c *gin.Context) {
	id := c.GetHeader(logging.RequestIDHeader)
	if !logging.ValidRequestID(id) {
		id = uuid.NewString()
	}
	c.Header(logging.RequestIDHeader, id)
	c.Request = c.Request.WithContext(logging.WithRequestID(c.Request.Context(), id))
}

// replayGuard answers every control route with 409 in replay mode, before body validation
// (owner decision 6).
func replayGuard(ctrl control.Controller) gin.HandlerFunc {
	replay := false
	switch ctrl.(type) {
	case control.Replay, *control.Replay:
		replay = true
	}
	return func(c *gin.Context) {
		if replay && strings.HasPrefix(c.FullPath(), controlPrefix) {
			writeError(c, http.StatusConflict, contracts.ReasonKeyReplayMode,
				"control is disabled while replaying a recorded fixture")
		}
	}
}

// maxBodyBytes caps request bodies; control bodies are a few dozen bytes.
const maxBodyBytes = 64 << 10

// limitBody rejects bodies over max bytes with 400 invalid_request; chunked bodies are cut by
// http.MaxBytesReader and fail during validation.
func limitBody(max int64) gin.HandlerFunc {
	return func(c *gin.Context) {
		if c.Request.ContentLength > max {
			writeInvalid(c, []contracts.ErrorDetail{{Path: "", Reason: "maxBytes"}})
			return
		}
		if c.Request.Body != nil {
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, max)
		}
	}
}

// Readiness combines named checks (postgres, rabbitmq, snapshot) into a readiness report;
// a missing check counts as skipped. Ready iff every check is ok or skipped.
func Readiness(checks map[string]func(ctx context.Context) contracts.ReadinessCheck) func(ctx context.Context) contracts.Readiness {
	return func(ctx context.Context) contracts.Readiness {
		r := contracts.Readiness{Status: contracts.Ready}
		run := func(name string) contracts.ReadinessCheck {
			fn, ok := checks[name]
			if !ok {
				return contracts.ReadinessCheckSkipped
			}
			v := fn(ctx)
			if v != contracts.ReadinessCheckOk && v != contracts.ReadinessCheckSkipped {
				r.Status = contracts.NotReady
			}
			return v
		}
		r.Checks.Postgres = run("postgres")
		r.Checks.Rabbitmq = run("rabbitmq")
		r.Checks.Snapshot = run("snapshot")
		return r
	}
}

// SnapshotCheck reports ok while the store has a cached snapshot.
func SnapshotCheck(s *state.Store) func(context.Context) contracts.ReadinessCheck {
	return func(context.Context) contracts.ReadinessCheck {
		if s.Available() {
			return contracts.ReadinessCheckOk
		}
		return contracts.ReadinessCheckFail
	}
}
