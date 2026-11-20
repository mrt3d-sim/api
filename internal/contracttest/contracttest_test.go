package contracttest_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"github.com/mrt3d-sim/api/internal/contracttest"
)

func firstFixtureLine(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(contracttest.ContractsDir(t), "fixtures", "bhi-weekday-am-peak.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	line, _, _ := strings.Cut(string(b), "\n")
	return []byte(line)
}

func snapshotExample(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(contracttest.ContractsDir(t), "openapi.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Components struct {
			Examples map[string]struct {
				Value any `yaml:"value"`
			} `yaml:"examples"`
		} `yaml:"components"`
	}
	if err := yaml.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	return contracttest.JSON(t, doc.Components.Examples["SnapshotBhi"].Value)
}

func TestContractExamplesValidate(t *testing.T) {
	tests := []struct {
		name   string
		schema string
		body   func(*testing.T) []byte
		valid  bool
	}{
		{"SnapshotBhi example", "Snapshot", snapshotExample, true},
		{"fixture first line", "Snapshot", firstFixtureLine, true},
		{"error body missing message", "ErrorBody", func(*testing.T) []byte { return []byte(`{"reason":"invalid_request"}`) }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := contracttest.Check(t, tc.schema, tc.body(t))
			if tc.valid && err != nil {
				t.Fatalf("want valid, got %v", err)
			}
			if !tc.valid && err == nil {
				t.Fatal("want invalid, got nil")
			}
			if tc.valid {
				contracttest.Validate(t, tc.schema, tc.body(t))
			}
		})
	}
}
