// Package contracttest validates JSON against schemas of the platform OpenAPI contract in tests.
package contracttest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"
)

const openAPIURL = "file:///contracts/openapi.yaml"

var (
	mu       sync.Mutex
	compiler *jsonschema.Compiler
	schemas  = map[string]*jsonschema.Schema{}
)

// ContractsDir returns the absolute path of ../platform/contracts. When the directory is absent the
// test is skipped, unless API_REQUIRE_PLATFORM=1, in which case it fails.
func ContractsDir(t testing.TB) string {
	t.Helper()
	_, file, _, _ := runtime.Caller(0)
	dir := filepath.Join(filepath.Dir(file), "..", "..", "..", "platform", "contracts")
	dir, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "openapi.yaml")); err != nil {
		if os.Getenv("API_REQUIRE_PLATFORM") == "1" {
			t.Fatalf("platform contracts missing at %s: %v", dir, err)
		}
		t.Skipf("platform contracts not found at %s", dir)
	}
	return dir
}

// Validate fails the test when body does not validate against openapi.yaml#/components/schemas/<schema>.
func Validate(t testing.TB, schema string, body []byte) {
	t.Helper()
	if err := Check(t, schema, body); err != nil {
		t.Fatalf("%v\nbody: %s", err, body)
	}
}

// Check returns the validation error instead of failing the test.
func Check(t testing.TB, schema string, body []byte) error {
	t.Helper()
	s, err := load(t, schema)
	if err != nil {
		t.Fatal(err)
	}
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	if err := s.Validate(inst); err != nil {
		return fmt.Errorf("%s: %v", schema, err)
	}
	return nil
}

// JSON encodes a decoded YAML value as JSON.
func JSON(t testing.TB, v any) []byte {
	t.Helper()
	b, err := json.Marshal(normalize(v))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func load(t testing.TB, name string) (*jsonschema.Schema, error) {
	dir := ContractsDir(t)
	mu.Lock()
	defer mu.Unlock()
	if compiler == nil {
		raw, err := os.ReadFile(filepath.Join(dir, "openapi.yaml"))
		if err != nil {
			return nil, err
		}
		var doc any
		if err := yaml.Unmarshal(raw, &doc); err != nil {
			return nil, fmt.Errorf("parse openapi.yaml: %w", err)
		}
		js, err := json.Marshal(normalize(doc))
		if err != nil {
			return nil, fmt.Errorf("encode openapi.yaml: %w", err)
		}
		inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(js))
		if err != nil {
			return nil, err
		}
		c := jsonschema.NewCompiler()
		c.DefaultDraft(jsonschema.Draft2020)
		c.AssertFormat()
		if err := c.AddResource(openAPIURL, inst); err != nil {
			return nil, err
		}
		compiler = c
	}
	if s, ok := schemas[name]; ok {
		return s, nil
	}
	s, err := compiler.Compile(openAPIURL + "#/components/schemas/" + name)
	if err != nil {
		return nil, fmt.Errorf("compile %s: %w", name, err)
	}
	schemas[name] = s
	return s, nil
}

func normalize(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			x[k] = normalize(e)
		}
		return x
	case map[any]any:
		m := make(map[string]any, len(x))
		for k, e := range x {
			m[fmt.Sprint(k)] = normalize(e)
		}
		return m
	case []any:
		for i, e := range x {
			x[i] = normalize(e)
		}
		return x
	case time.Time:
		return x.UTC().Format(time.RFC3339Nano)
	}
	return v
}
