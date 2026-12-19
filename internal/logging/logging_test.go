package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestLineShape(t *testing.T) {
	for _, id := range []string{"", "req-1"} {
		var buf bytes.Buffer
		ctx := context.Background()
		if id != "" {
			ctx = WithRequestID(ctx, id)
		}
		New(&buf).With("a", 1).WarnContext(ctx, "something failed", "err", errors.New("boom"))

		if strings.Count(buf.String(), "\n") != 1 {
			t.Fatalf("want one line, got %q", buf.String())
		}
		var m map[string]any
		if err := json.Unmarshal(buf.Bytes(), &m); err != nil {
			t.Fatal(err)
		}
		ts, _ := m["ts"].(string)
		if _, err := time.Parse(time.RFC3339, ts); err != nil || !strings.HasSuffix(ts, "Z") {
			t.Errorf("ts %q, want RFC 3339 in UTC", ts)
		}
		delete(m, "ts")
		want := map[string]any{"level": "WARN", "service": "api", "msg": "something failed", "a": 1.0, "err": "boom"}
		if id != "" {
			want["request_id"] = id
		}
		if len(m) != len(want) {
			t.Errorf("fields %v, want %v", m, want)
		}
		for k, v := range want {
			if m[k] != v {
				t.Errorf("%s = %v, want %v", k, m[k], v)
			}
		}
	}
}

func TestValidRequestID(t *testing.T) {
	for id, want := range map[string]bool{
		"a": true, "A-z_0.9": true, strings.Repeat("x", 64): true,
		"": false, strings.Repeat("x", 65): false, "a b": false, "a\n": false, "é": false, `a"b`: false,
	} {
		if got := ValidRequestID(id); got != want {
			t.Errorf("ValidRequestID(%q) = %v, want %v", id, got, want)
		}
	}
}
