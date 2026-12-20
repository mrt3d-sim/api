package config

import (
	"errors"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func env(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadOrigins(t *testing.T) {
	for _, key := range []string{"CORS_ALLOWED_ORIGINS", "CONTROL_ALLOWED_ORIGINS"} {
		for origin, ok := range map[string]bool{
			"http://localhost:5173": true, "https://sim.example.org": true, "http://127.0.0.1:80": true, "http://a": true,
			"*": false, "http://*": false, "http://*.example.org": false, "http://[a-z]": false, "null": false,
			"localhost:5173": false, "http://": false, "ftp://a": false, "HTTP://a": false, "http://A.example": false,
			"http://a/": false, "http://a/x": false, "http://a?x": false, "http://u@a": false, "http://a:": false,
			"http://a:x": false, "http://a:123456": false, "http://a b": false, "http://a\nb": false,
		} {
			_, err := Load([]string{"--replay", "f.ndjson"}, env(map[string]string{key: "http://b:1," + origin}))
			if (err == nil) != ok || err != nil && !strings.Contains(err.Error(), key) {
				t.Errorf("%s=%q: %v, want ok=%v", key, origin, err, ok)
			}
		}
	}
}

func TestLoadKeyAddress(t *testing.T) {
	for address, ok := range map[string]bool{
		"": true, "https://auth.example.org/jwks.json": true, "http://auth:8083/jwks.json": true,
		"http://localhost:8083/jwks.json": true, "http://127.0.0.1:8083/": true, "http://[::1]:8083/": true,
		"http://[fd00::1]/":                 true,
		"http://auth.example.org/jwks.json": false, "http://8.8.8.8/": false, "http://[2001:db8::1]/": false,
		"http://172.32.0.1/": false, "http://134744072/": false, "http://0x08080808/": false, "http://localhost.example.org/": false,
		"http:///jwks.json": false, "https:///jwks.json": false, "auth:8083/jwks.json": false, "/jwks.json": false,
		"file:///jwks.json": false, "ftp://auth/": false, "http://auth:8083:1/": false,
	} {
		_, err := Load([]string{"--replay", "f.ndjson"}, env(map[string]string{"AUTH_JWKS_URL": address}))
		if (err == nil) != ok || err != nil && !strings.Contains(err.Error(), "AUTH_JWKS_URL") {
			t.Errorf("%q: %v, want ok=%v", address, err, ok)
		}
	}
}

func TestLoadConfig(t *testing.T) {
	defaultOrigins := []string{
		"http://localhost:4321", "http://localhost:4322", "http://localhost:5173", "http://localhost:5174",
	}
	tests := []struct {
		name    string
		args    []string
		env     map[string]string
		wantErr string
		check   func(t *testing.T, c Config)
	}{
		{
			name: "defaults",
			args: []string{"--replay", "f.ndjson"},
			check: func(t *testing.T, c Config) {
				if c.Port != 8080 || c.EventsExchange != "mrt3d.events" || c.CommandQueue != "mrt3d.commands" {
					t.Errorf("port/exchange/queue = %d/%q/%q", c.Port, c.EventsExchange, c.CommandQueue)
				}
				if !slices.Equal(c.AllowedOrigins, defaultOrigins) {
					t.Errorf("origins = %v", c.AllowedOrigins)
				}
				if !slices.Equal(c.ControlOrigins, []string{"http://localhost:5173", "http://localhost:5174"}) {
					t.Errorf("control origins = %v", c.ControlOrigins)
				}
				if c.AMQPURL != "" || c.PostgresDSN != "" {
					t.Errorf("amqp %q dsn %q", c.AMQPURL, c.PostgresDSN)
				}
				if c.AuthIssuer != "" || c.AuthJWKSURL != "" {
					t.Errorf("auth = %q %q", c.AuthIssuer, c.AuthJWKSURL)
				}
				if c.ReplayFixture != "f.ndjson" || c.ReplaySpeed != 1 {
					t.Errorf("replay = %q speed %v", c.ReplayFixture, c.ReplaySpeed)
				}
			},
		},
		{
			name: "env values",
			env: map[string]string{
				"API_PORT": "9090", "EVENTS_EXCHANGE": "x.events", "COMMAND_QUEUE": "x.cmd",
				"CORS_ALLOWED_ORIGINS": " http://a:1 , http://b:2,", "AMQP_URL": "amqp://broker:5672/",
				"CONTROL_ALLOWED_ORIGINS": "http://b:2",
				"POSTGRES_DSN":            "postgres://u@db:5432/x", "REPLAY_FIXTURE": "/f.ndjson", "REPLAY_SPEED": "2.5",
				"AUTH_ISSUER": "http://a:3", "AUTH_JWKS_URL": "http://a:3/jwks",
			},
			check: func(t *testing.T, c Config) {
				if c.Port != 9090 || c.EventsExchange != "x.events" || c.CommandQueue != "x.cmd" {
					t.Errorf("port/exchange/queue = %d/%q/%q", c.Port, c.EventsExchange, c.CommandQueue)
				}
				if !slices.Equal(c.AllowedOrigins, []string{"http://a:1", "http://b:2"}) {
					t.Errorf("origins = %v", c.AllowedOrigins)
				}
				if !slices.Equal(c.ControlOrigins, []string{"http://b:2"}) {
					t.Errorf("control origins = %v", c.ControlOrigins)
				}
				if c.AMQPURL != "amqp://broker:5672/" || c.PostgresDSN != "postgres://u@db:5432/x" {
					t.Errorf("amqp %q dsn %q", c.AMQPURL, c.PostgresDSN)
				}
				if c.AuthIssuer != "http://a:3" || c.AuthJWKSURL != "http://a:3/jwks" {
					t.Errorf("auth = %q %q", c.AuthIssuer, c.AuthJWKSURL)
				}
				if c.ReplayFixture != "/f.ndjson" || c.ReplaySpeed != 2.5 {
					t.Errorf("replay = %q speed %v", c.ReplayFixture, c.ReplaySpeed)
				}
			},
		},
		{
			name: "flags override env",
			args: []string{"--replay", "flag.ndjson", "--replay-speed", "0", "--port", "18080"},
			env:  map[string]string{"REPLAY_FIXTURE": "env.ndjson", "REPLAY_SPEED": "3", "API_PORT": "9090"},
			check: func(t *testing.T, c Config) {
				if c.ReplayFixture != "flag.ndjson" || c.ReplaySpeed != 0 || c.Port != 18080 {
					t.Errorf("replay %q speed %v port %d", c.ReplayFixture, c.ReplaySpeed, c.Port)
				}
			},
		},
		{name: "live", env: map[string]string{"POSTGRES_DSN": "postgres://db/x", "AMQP_URL": "amqp://mq/"}, check: func(*testing.T, Config) {}},
		{name: "live without a database", env: map[string]string{"AMQP_URL": "amqp://mq/"}, wantErr: "POSTGRES_DSN"},
		{name: "live without a broker", env: map[string]string{"POSTGRES_DSN": "postgres://db/x"}, wantErr: "AMQP_URL"},
		{name: "speed not a number", env: map[string]string{"REPLAY_SPEED": "abc"}, wantErr: "REPLAY_SPEED"},
		{name: "speed negative", args: []string{"--replay-speed", "-1"}, wantErr: "--replay-speed"},
		{name: "speed NaN", args: []string{"--replay-speed", "NaN"}, wantErr: "--replay-speed"},
		{name: "speed Inf", args: []string{"--replay-speed", "+Inf"}, wantErr: "--replay-speed"},
		{name: "speed too small", args: []string{"--replay-speed", "0.001"}, wantErr: "--replay-speed"},
		{name: "speed min", args: []string{"--replay", "f.ndjson", "--replay-speed", "0.01"}, check: func(t *testing.T, c Config) {
			if c.ReplaySpeed != 0.01 {
				t.Errorf("speed %v", c.ReplaySpeed)
			}
		}},
		{name: "port invalid", env: map[string]string{"API_PORT": "70000"}, wantErr: "API_PORT"},
		{name: "port not a number", args: []string{"--port", "x"}, wantErr: "--port"},
		{name: "wildcard origin", env: map[string]string{"CORS_ALLOWED_ORIGINS": "*"}, wantErr: "CORS_ALLOWED_ORIGINS"},
		{name: "wildcard control origin", env: map[string]string{"CONTROL_ALLOWED_ORIGINS": "*"}, wantErr: "CONTROL_ALLOWED_ORIGINS"},
		{name: "unexpected argument", args: []string{"extra"}, wantErr: "unexpected argument"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := Load(tt.args, env(tt.env))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			tt.check(t, c)
		})
	}
}

// TestHelp: --help prints the flags and is told apart from a wrong flag.
func TestHelp(t *testing.T) {
	out, err := os.Create(filepath.Join(t.TempDir(), "stdout"))
	if err != nil {
		t.Fatal(err)
	}
	defer func(old *os.File) { os.Stdout = old; _ = out.Close() }(os.Stdout)
	os.Stdout = out
	if _, err := Load([]string{"--help"}, env(nil)); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("err = %v, want flag.ErrHelp", err)
	}
	if b, err := os.ReadFile(out.Name()); err != nil || !strings.Contains(string(b), "-replay-speed") {
		t.Errorf("stdout = %q, %v", b, err)
	}
}
