package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func miniLines(t *testing.T) [][]byte {
	t.Helper()
	b, err := os.ReadFile("../../testdata/mini.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Split(bytes.TrimSpace(b), []byte("\n"))
}

// server sends msgs to each client, then keeps the connection open until the client leaves.
func server(t *testing.T, msgs [][]byte) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Origin") != "http://localhost:5173" {
			http.Error(w, "origin", http.StatusForbidden)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		ctx := conn.CloseRead(r.Context())
		for _, m := range msgs {
			if err := conn.Write(ctx, websocket.MessageText, m); err != nil {
				return
			}
		}
		<-ctx.Done()
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func TestProbe(t *testing.T) {
	lines := miniLines(t) // snapshot 0, deltas 1-5, rebuild snapshot 5, delta 6, snapshot 6
	tests := []struct {
		name    string
		msgs    [][]byte
		n       int
		wantErr string
		want    []string
	}{
		{
			name: "snapshot then increasing deltas, rebuild snapshot allowed",
			msgs: lines, n: len(lines),
			want: []string{
				"1 type=snapshot seq=0 sim_time=07:00:00",
				"2 type=delta seq=1 sim_time=07:00:01",
				"7 type=snapshot seq=5 sim_time=07:00:05",
			},
		},
		{name: "stops after n", msgs: lines, n: 2, want: []string{"2 type=delta seq=1"}},
		{name: "first message is a delta", msgs: lines[1:], n: 3, wantErr: "message 1 is delta, want snapshot"},
		{name: "delta seq not increasing", msgs: [][]byte{lines[0], lines[1], lines[1]}, n: 3, wantErr: "seq 1 not after 1"},
		{name: "undecodable message", msgs: [][]byte{lines[0], []byte(`{"x":1}`)}, n: 2, wantErr: "message 2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var out bytes.Buffer
			err := probe(ctx, options{url: server(t, tt.msgs), n: tt.n, origin: "http://localhost:5173"}, &out)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("err = %v, want %q\noutput:\n%s", err, tt.wantErr, out.String())
				}
				return
			}
			if err != nil {
				t.Fatalf("probe: %v\noutput:\n%s", err, out.String())
			}
			got := strings.Split(strings.TrimSpace(out.String()), "\n")
			if len(got) != tt.n {
				t.Fatalf("%d lines, want %d:\n%s", len(got), tt.n, out.String())
			}
			for _, w := range tt.want {
				if !strings.Contains(out.String(), w+"\n") && !strings.Contains(out.String(), w+" ") {
					t.Errorf("output missing %q:\n%s", w, out.String())
				}
			}
		})
	}
}

func TestParseOptions(t *testing.T) {
	o, err := parseOptions([]string{"--url", "ws://x/api/v1/stream"})
	if err != nil || o.n != 10 || o.origin != "http://localhost:5173" {
		t.Fatalf("defaults: %+v %v", o, err)
	}
	for _, args := range [][]string{{}, {"--url", "ws://x", "--n", "0"}, {"--url", "ws://x", "extra"}} {
		if _, err := parseOptions(args); err == nil {
			t.Errorf("parseOptions(%q) = nil error", args)
		}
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
	if _, err := parseOptions([]string{"--help"}); !errors.Is(err, flag.ErrHelp) {
		t.Errorf("err = %v, want flag.ErrHelp", err)
	}
	if b, err := os.ReadFile(out.Name()); err != nil || !strings.Contains(string(b), "-timeout") {
		t.Errorf("stdout = %q, %v", b, err)
	}
}
