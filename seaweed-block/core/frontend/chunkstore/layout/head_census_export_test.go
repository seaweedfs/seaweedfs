package layout

import (
	"encoding/json"
	"os"
	"testing"
)

type exportedHeadCensus struct {
	SchemaVersion int               `json:"schema_version"`
	FieldGroups   map[string]string `json:"field_groups"`
	Rows          []struct {
		Cause     HeadWriteCause `json:"cause"`
		Kind      string         `json:"kind"`
		MayChange []string       `json:"may_change"`
	} `json:"rows"`
}

func TestMachineReadableHeadCensusNamesExactlyTheTypedCauses(t *testing.T) {
	raw, err := os.ReadFile("head-write-census.json")
	if err != nil {
		t.Fatal(err)
	}
	var census exportedHeadCensus
	decoderErr := json.Unmarshal(raw, &census)
	if decoderErr != nil {
		t.Fatal(decoderErr)
	}
	if census.SchemaVersion != 1 {
		t.Fatalf("schema=%d", census.SchemaVersion)
	}
	seen := map[HeadWriteCause]bool{}
	for _, row := range census.Rows {
		if !row.Cause.Known() || seen[row.Cause] {
			t.Fatalf("unknown/duplicate cause %q", row.Cause)
		}
		seen[row.Cause] = true
		if row.Kind != "create" && row.Kind != "update" {
			t.Fatalf("unknown kind %q", row.Kind)
		}
		if len(row.MayChange) == 0 {
			t.Fatalf("cause %s has no field mask", row.Cause)
		}
		fields := map[string]bool{}
		for _, field := range row.MayChange {
			if census.FieldGroups[field] == "" || fields[field] {
				t.Fatalf("cause %s unknown/duplicate field %s", row.Cause, field)
			}
			fields[field] = true
		}
	}
	for _, cause := range HeadWriteCauses {
		if !seen[cause] {
			t.Fatalf("missing cause %s", cause)
		}
	}
	if len(seen) != len(HeadWriteCauses) {
		t.Fatal("extra row")
	}
}
