// Package config loads the api configuration from flags and environment variables.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
)

const (
	DefaultPort           = 8080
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
	// PostgresDSN and AMQPURL have no default, because both need a key; live mode refuses to start without them.
	PostgresDSN    string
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
// For --help it prints the flags and returns flag.ErrHelp.
func Load(args []string, getenv func(string) string) (Config, error) {
	fs := flag.NewFlagSet("api", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	replay := fs.String("replay", getenv("REPLAY_FIXTURE"), "NDJSON fixture to replay instead of RabbitMQ (env REPLAY_FIXTURE)")
	speedS := fs.String("replay-speed", envOr(getenv, "REPLAY_SPEED", "1"), "replay speed multiplier; 0 = no pacing (env REPLAY_SPEED)")
	portS := fs.String("port", envOr(getenv, "API_PORT", strconv.Itoa(DefaultPort)), "HTTP port (env API_PORT)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fs.SetOutput(os.Stdout)
			fs.Usage()
		}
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
		PostgresDSN:    getenv("POSTGRES_DSN"),
		AMQPURL:        getenv("AMQP_URL"),
		EventsExchange: envOr(getenv, "EVENTS_EXCHANGE", DefaultEventsExchange),
		CommandQueue:   envOr(getenv, "COMMAND_QUEUE", DefaultCommandQueue),
		AuthIssuer:     getenv("AUTH_ISSUER"),
		AuthJWKSURL:    getenv("AUTH_JWKS_URL"),
		ReplayFixture:  *replay,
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

	if c.AuthJWKSURL != "" && !safeKeyAddress(c.AuthJWKSURL) {
		return Config{}, errors.New("config: invalid AUTH_JWKS_URL: want https, or http to a private host (localhost, a private address or a name without a dot)")
	}

	if c.AllowedOrigins, err = origins(getenv, "CORS_ALLOWED_ORIGINS", DefaultOrigins); err != nil {
		return Config{}, err
	}
	if c.ControlOrigins, err = origins(getenv, "CONTROL_ALLOWED_ORIGINS", DefaultControlOrigins); err != nil {
		return Config{}, err
	}
	if c.ReplayFixture == "" && (c.PostgresDSN == "" || c.AMQPURL == "") {
		return Config{}, errors.New("config: live mode needs POSTGRES_DSN and AMQP_URL; without them use --replay")
	}
	return c, nil
}

// originForm also keeps out the wildcards that the WebSocket handshake would follow.
var originForm = regexp.MustCompile(`^https?://[a-z0-9.-]+(:[0-9]{1,5})?$`)

func origins(getenv func(string) string, key, def string) ([]string, error) {
	var list []string
	for _, o := range strings.Split(envOr(getenv, key, def), ",") {
		if o = strings.TrimSpace(o); o == "" {
			continue
		}
		if !originForm.MatchString(o) {
			return nil, fmt.Errorf("config: invalid %s entry %q: want scheme://host[:port] in lower case, no path, no wildcard", key, o)
		}
		list = append(list, o)
	}
	return list, nil
}

// singleLabel starts with a letter: some resolvers read a bare number as an IPv4 address.
var singleLabel = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_-]*$`)

// safeKeyAddress reports whether nobody between here and raw can answer with keys of their own.
func safeKeyAddress(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return false
	}
	if u.Scheme == "https" {
		return true
	}
	ip, err := netip.ParseAddr(u.Hostname())
	private := err == nil && (ip.Unmap().IsLoopback() || ip.Unmap().IsPrivate())
	return u.Scheme == "http" && (private || singleLabel.MatchString(u.Hostname()))
}
