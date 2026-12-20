// Package config loads the api configuration from flags and environment variables.
package config

import (
	"flag"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
)

const (
	DefaultPort           = 8080
	DefaultAMQPURL        = "amqp://localhost:5672/"
	DefaultPostgresDSN    = "postgres://mrt3d@localhost:5432/mrt3d?sslmode=disable"
	DefaultEventsExchange = "mrt3d.events"
	DefaultCommandQueue   = "mrt3d.commands"
	DefaultOrigins        = "http://localhost:4321,http://localhost:4322,http://localhost:5173,http://localhost:5174"
	DefaultControlOrigins = "http://localhost:5173,http://localhost:5174"
	// MinReplaySpeed keeps paced gaps inside time.Duration; 0 disables pacing.
	MinReplaySpeed = 0.01
)

// Config is the api runtime configuration. ReplayFixture non-empty selects replay mode.
type Config struct {
	Port int
	// PostgresDSN falls back to DefaultPostgresDSN; PostgresDSNSet reports an explicit POSTGRES_DSN.
	PostgresDSN    string
	PostgresDSNSet bool
	AMQPURL        string
	EventsExchange string
	CommandQueue   string
	// AllowedOrigins may read and open the stream; ControlOrigins among them may send controls with the cookie.
	AllowedOrigins []string
	ControlOrigins []string
	// AuthIssuer and AuthJWKSURL have no default; with one empty the controls answer 503.
	AuthIssuer    string
	AuthJWKSURL   string
	ReplayFixture string
	ReplaySpeed   float64
}

func envOr(getenv func(string) string, key, def string) string {
	if v := getenv(key); v != "" {
		return v
	}
	return def
}

// Load parses args (--replay, --replay-speed, --port) over the environment read by getenv.
func Load(args []string, getenv func(string) string) (Config, error) {
	fs := flag.NewFlagSet("api", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	replay := fs.String("replay", getenv("REPLAY_FIXTURE"), "NDJSON fixture to replay instead of RabbitMQ (env REPLAY_FIXTURE)")
	speedS := fs.String("replay-speed", envOr(getenv, "REPLAY_SPEED", "1"), "replay speed multiplier; 0 = no pacing (env REPLAY_SPEED)")
	portS := fs.String("port", envOr(getenv, "API_PORT", strconv.Itoa(DefaultPort)), "HTTP port (env API_PORT)")
	if err := fs.Parse(args); err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("config: unexpected argument %q", fs.Arg(0))
	}
	explicit := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	name := func(flagName, envName string) string {
		if explicit[flagName] {
			return "--" + flagName
		}
		return envName
	}

	c := Config{
		AMQPURL:        envOr(getenv, "AMQP_URL", DefaultAMQPURL),
		EventsExchange: envOr(getenv, "EVENTS_EXCHANGE", DefaultEventsExchange),
		CommandQueue:   envOr(getenv, "COMMAND_QUEUE", DefaultCommandQueue),
		AuthIssuer:     getenv("AUTH_ISSUER"),
		AuthJWKSURL:    getenv("AUTH_JWKS_URL"),
		ReplayFixture:  *replay,
	}
	if dsn := getenv("POSTGRES_DSN"); dsn != "" {
		c.PostgresDSN, c.PostgresDSNSet = dsn, true
	} else {
		c.PostgresDSN = DefaultPostgresDSN
	}

	port, err := strconv.Atoi(*portS)
	if err != nil || port < 1 || port > 65535 {
		return Config{}, fmt.Errorf("config: invalid %s %q: want an integer 1-65535", name("port", "API_PORT"), *portS)
	}
	c.Port = port

	speed, err := strconv.ParseFloat(*speedS, 64)
	if err != nil || math.IsNaN(speed) || math.IsInf(speed, 0) || speed < 0 || (speed > 0 && speed < MinReplaySpeed) {
		return Config{}, fmt.Errorf("config: invalid %s %q: want 0 (no pacing) or a number >= %g",
			name("replay-speed", "REPLAY_SPEED"), *speedS, MinReplaySpeed)
	}
	c.ReplaySpeed = speed

	if c.AllowedOrigins, err = origins(getenv, "CORS_ALLOWED_ORIGINS", DefaultOrigins); err != nil {
		return Config{}, err
	}
	if c.ControlOrigins, err = origins(getenv, "CONTROL_ALLOWED_ORIGINS", DefaultControlOrigins); err != nil {
		return Config{}, err
	}
	return c, nil
}

func origins(getenv func(string) string, key, def string) ([]string, error) {
	var list []string
	for _, o := range strings.Split(envOr(getenv, key, def), ",") {
		if o = strings.TrimSpace(o); o == "" {
			continue
		}
		if o == "*" {
			return nil, fmt.Errorf(`config: %s must list origins; "*" is not allowed`, key)
		}
		list = append(list, o)
	}
	return list, nil
}
