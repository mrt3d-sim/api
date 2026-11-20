package contracts_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrt3d-sim/api/internal/contracts"
	"github.com/mrt3d-sim/api/internal/contracttest"
)

func TestGeneratedTypesRoundTrip(t *testing.T) {
	b, err := os.ReadFile(filepath.Join(contracttest.ContractsDir(t), "fixtures", "bhi-weekday-am-peak.ndjson"))
	if err != nil {
		t.Fatal(err)
	}
	line, _, _ := strings.Cut(string(b), "\n")

	var snap contracts.Snapshot
	if err := json.Unmarshal([]byte(line), &snap); err != nil {
		t.Fatal(err)
	}
	out, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	contracttest.Validate(t, "Snapshot", out)

	if contracts.ReasonKeyReplayMode != "replay_mode" {
		t.Fatalf("ReasonKeyReplayMode = %q", contracts.ReasonKeyReplayMode)
	}
	sw, err := contracts.GetSwagger()
	if err != nil {
		t.Fatal(err)
	}
	if sw.Paths.Find("/api/v1/control/reset") == nil {
		t.Fatal("swagger has no /api/v1/control/reset")
	}
}
